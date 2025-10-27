use crate::config::RetryPolicy;
use crate::model::{CrawlDepth, CrawlRequest};
use crate::repository::InMemoryURLRepository;
use async_trait::async_trait;
use crossbeam_utils::CachePadded;
use dashmap::{DashMap, DashSet};
use once_cell::sync::Lazy;
use reqwest::header::{HeaderMap, HeaderValue, FROM, USER_AGENT};
use reqwest::{Client, ClientBuilder, StatusCode};
use rusqlite::{params, Connection, Row};
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{debug, error, info};
use url::{form_urlencoded, Url};

#[derive(Debug, Error)]
pub enum CrawlerError {
    #[error("invalid start URL: {0}")]
    InvalidStartUrl(String),
    #[error("runtime error: {0}")]
    Runtime(String),
}

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("request for {url} failed after {attempts} attempts: {details}")]
    RetriesExhausted {
        url: String,
        attempts: usize,
        details: String,
    },

    #[error("parse error while fetching {url}: {details}")]
    ParseFailed {
        url: String,
        attempts: usize,
        details: String,
    },
}

impl FetchError {
    pub const fn attempts(&self) -> usize {
        match self {
            Self::RetriesExhausted { attempts, .. } => *attempts,
            Self::ParseFailed { attempts, .. } => *attempts,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchOutput {
    pub links: HashSet<String>,
    pub attempts: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchTextOutput {
    pub body: String,
    pub attempts: usize,
}

pub trait TimeSource: Send + Sync {
    fn now_nanos(&self) -> u64;
    fn park_nanos(&self, nanos: u64);
}

#[derive(Clone)]
pub struct MonotonicClock {
    started_at: Instant,
}

impl MonotonicClock {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
        }
    }
}

impl Default for MonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeSource for MonotonicClock {
    fn now_nanos(&self) -> u64 {
        self.started_at.elapsed().as_nanos() as u64
    }

    fn park_nanos(&self, nanos: u64) {
        if nanos > 0 {
            std::thread::sleep(Duration::from_nanos(nanos));
        }
    }
}

#[async_trait]
pub trait LinkFetcher: Send + Sync {
    async fn fetch_and_parse_links(&self, url: &str) -> Result<FetchOutput, FetchError>;

    async fn fetch_text(&self, url: &str) -> Result<FetchTextOutput, FetchError> {
        Err(FetchError::ParseFailed {
            url: url.to_string(),
            attempts: 1,
            details: String::from("fetch_text is not implemented"),
        })
    }
}

static ANCHOR_SELECTOR: Lazy<Selector> =
    Lazy::new(|| Selector::parse("a").expect("anchor selector must be valid"));
static NOFOLLOW_TOKEN: Lazy<Vec<&'static str>> = Lazy::new(|| vec!["nofollow"]);

#[derive(Debug, Clone, Serialize)]
struct HostLatency {
    requests: u64,
    sum_nanos: u64,
    min_nanos: u64,
    max_nanos: u64,
    avg_nanos: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct HostLatencySnapshot {
    pub host: String,
    pub requests: u64,
    pub min_nanos: u64,
    pub max_nanos: u64,
    pub avg_nanos: u64,
}

#[derive(Debug)]
struct HostLatencyCell {
    values: CachePadded<AtomicU64>,
    sum: CachePadded<AtomicU64>,
    min: CachePadded<AtomicU64>,
    max: CachePadded<AtomicU64>,
}

impl HostLatencyCell {
    fn new() -> Self {
        Self {
            values: CachePadded::new(AtomicU64::new(0)),
            sum: CachePadded::new(AtomicU64::new(0)),
            min: CachePadded::new(AtomicU64::new(u64::MAX)),
            max: CachePadded::new(AtomicU64::new(0)),
        }
    }

    fn record(&self, nanos: u64) {
        self.values.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(nanos, Ordering::Relaxed);

        let mut previous = self.min.load(Ordering::Acquire);
        while nanos < previous
            && self
                .min
                .compare_exchange(previous, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            previous = self.min.load(Ordering::Acquire);
        }

        let mut previous_max = self.max.load(Ordering::Acquire);
        while nanos > previous_max
            && self
                .max
                .compare_exchange(previous_max, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            previous_max = self.max.load(Ordering::Acquire);
        }
    }

    fn snapshot(&self) -> HostLatency {
        let requests = self.values.load(Ordering::Acquire);
        let sum_nanos = self.sum.load(Ordering::Acquire);
        let min_nanos = self.min.load(Ordering::Acquire);
        let max_nanos = self.max.load(Ordering::Acquire);
        let avg_nanos = if requests == 0 {
            0
        } else {
            sum_nanos / requests
        };
        HostLatency {
            requests,
            sum_nanos,
            min_nanos: if min_nanos == u64::MAX { 0 } else { min_nanos },
            max_nanos,
            avg_nanos,
        }
    }
}

#[derive(Debug, Default)]
struct CrawlStats {
    enqueued: CachePadded<AtomicU64>,
    visited: CachePadded<AtomicU64>,
    dispatched: CachePadded<AtomicU64>,
    skipped_visited: CachePadded<AtomicU64>,
    skipped_depth_limit: CachePadded<AtomicU64>,
    skipped_host_filter: CachePadded<AtomicU64>,
    duplicate_links: CachePadded<AtomicU64>,
    discovered_links: CachePadded<AtomicU64>,
    fetch_attempts: CachePadded<AtomicU64>,
    fetch_failures: CachePadded<AtomicU64>,
    fetch_retries: CachePadded<AtomicU64>,
    fetch_duration_samples: CachePadded<AtomicU64>,
    fetch_duration_sum_nanos: CachePadded<AtomicU64>,
    fetch_duration_min_nanos: CachePadded<AtomicU64>,
    fetch_duration_max_nanos: CachePadded<AtomicU64>,
    queue_depth: CachePadded<AtomicU64>,
    in_flight_requests: CachePadded<AtomicU64>,
    dns_lookups: CachePadded<AtomicU64>,
    tcp_connection_attempts: CachePadded<AtomicU64>,
    host_latency: DashMap<String, HostLatencyCell>,
}

impl CrawlStats {
    fn new() -> Self {
        Self {
            enqueued: CachePadded::new(AtomicU64::new(0)),
            visited: CachePadded::new(AtomicU64::new(0)),
            dispatched: CachePadded::new(AtomicU64::new(0)),
            skipped_visited: CachePadded::new(AtomicU64::new(0)),
            skipped_depth_limit: CachePadded::new(AtomicU64::new(0)),
            skipped_host_filter: CachePadded::new(AtomicU64::new(0)),
            duplicate_links: CachePadded::new(AtomicU64::new(0)),
            discovered_links: CachePadded::new(AtomicU64::new(0)),
            fetch_attempts: CachePadded::new(AtomicU64::new(0)),
            fetch_failures: CachePadded::new(AtomicU64::new(0)),
            fetch_retries: CachePadded::new(AtomicU64::new(0)),
            fetch_duration_samples: CachePadded::new(AtomicU64::new(0)),
            fetch_duration_sum_nanos: CachePadded::new(AtomicU64::new(0)),
            fetch_duration_min_nanos: CachePadded::new(AtomicU64::new(u64::MAX)),
            fetch_duration_max_nanos: CachePadded::new(AtomicU64::new(0)),
            queue_depth: CachePadded::new(AtomicU64::new(0)),
            in_flight_requests: CachePadded::new(AtomicU64::new(0)),
            dns_lookups: CachePadded::new(AtomicU64::new(0)),
            tcp_connection_attempts: CachePadded::new(AtomicU64::new(0)),
            host_latency: DashMap::new(),
        }
    }

    fn snapshot(&self, started_at_nanos: u64, now_nanos: u64) -> CrawlStatsSnapshot {
        let samples = self.fetch_duration_samples.load(Ordering::Acquire);
        let total_nanos = self.fetch_duration_sum_nanos.load(Ordering::Acquire);
        let min_nanos = self.fetch_duration_min_nanos.load(Ordering::Acquire);
        let max_nanos = self.fetch_duration_max_nanos.load(Ordering::Acquire);

        let attempts = self.fetch_attempts.load(Ordering::Acquire);
        let failures = self.fetch_failures.load(Ordering::Acquire);
        let discovered = self.discovered_links.load(Ordering::Acquire);
        let duplicates = self.duplicate_links.load(Ordering::Acquire);

        let avg_nanos = if samples == 0 {
            0
        } else {
            total_nanos / samples
        };
        let dedupe_ratio = if discovered == 0 {
            0.0
        } else {
            1.0 - (duplicates as f64 / discovered as f64)
        };
        let error_rate = if attempts == 0 {
            0.0
        } else {
            failures as f64 / attempts as f64
        };

        let elapsed_ms = now_nanos.saturating_sub(started_at_nanos) / 1_000_000;
        let throughput_per_second = if elapsed_ms == 0 {
            0.0
        } else {
            attempts as f64 * 1000.0 / elapsed_ms as f64
        };

        let host_latency = self
            .host_latency
            .iter()
            .map(|entry| {
                let host = entry.key().clone();
                let snapshot = entry.value().snapshot();
                HostLatencySnapshot {
                    host,
                    requests: snapshot.requests,
                    min_nanos: snapshot.min_nanos,
                    max_nanos: snapshot.max_nanos,
                    avg_nanos: snapshot.avg_nanos,
                }
            })
            .collect();

        CrawlStatsSnapshot {
            enqueued: self.enqueued.load(Ordering::Acquire),
            visited: self.visited.load(Ordering::Acquire),
            dispatched: self.dispatched.load(Ordering::Acquire),
            skipped_visited: self.skipped_visited.load(Ordering::Acquire),
            skipped_depth_limit: self.skipped_depth_limit.load(Ordering::Acquire),
            skipped_host_filter: self.skipped_host_filter.load(Ordering::Acquire),
            duplicate_links: duplicates,
            discovered_links: discovered,
            fetch_attempts: attempts,
            fetch_failures: failures,
            fetch_retries: self.fetch_retries.load(Ordering::Acquire),
            fetch_duration_samples: samples,
            fetch_duration_sum_nanos: total_nanos,
            fetch_duration_min_nanos: if min_nanos == u64::MAX { 0 } else { min_nanos },
            fetch_duration_max_nanos: max_nanos,
            fetch_duration_avg_nanos: avg_nanos,
            queue_depth: self.queue_depth.load(Ordering::Acquire),
            in_flight_requests: self.in_flight_requests.load(Ordering::Acquire),
            dns_lookups: self.dns_lookups.load(Ordering::Acquire),
            tcp_connection_attempts: self.tcp_connection_attempts.load(Ordering::Acquire),
            throughput_per_second,
            dedupe_ratio,
            error_rate,
            host_latency,
        }
    }

    fn record_fetch_duration(&self, nanos: u64) {
        self.fetch_duration_samples.fetch_add(1, Ordering::Relaxed);
        self.fetch_duration_sum_nanos
            .fetch_add(nanos, Ordering::Relaxed);

        let mut previous_min = self.fetch_duration_min_nanos.load(Ordering::Acquire);
        while nanos < previous_min
            && self
                .fetch_duration_min_nanos
                .compare_exchange(previous_min, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            previous_min = self.fetch_duration_min_nanos.load(Ordering::Acquire);
        }

        let mut previous_max = self.fetch_duration_max_nanos.load(Ordering::Acquire);
        while nanos > previous_max
            && self
                .fetch_duration_max_nanos
                .compare_exchange(previous_max, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            previous_max = self.fetch_duration_max_nanos.load(Ordering::Acquire);
        }
    }

    fn record_host_latency(&self, host: &str, nanos: u64) {
        let entry = self
            .host_latency
            .entry(host.to_string())
            .or_insert_with(HostLatencyCell::new);
        entry.record(nanos);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CrawlStatsSnapshot {
    pub enqueued: u64,
    pub visited: u64,
    pub dispatched: u64,
    pub skipped_visited: u64,
    pub skipped_depth_limit: u64,
    pub skipped_host_filter: u64,
    pub duplicate_links: u64,
    pub discovered_links: u64,
    pub fetch_attempts: u64,
    pub fetch_failures: u64,
    pub fetch_retries: u64,
    pub fetch_duration_samples: u64,
    pub fetch_duration_sum_nanos: u64,
    pub fetch_duration_min_nanos: u64,
    pub fetch_duration_max_nanos: u64,
    pub fetch_duration_avg_nanos: u64,
    pub queue_depth: u64,
    pub in_flight_requests: u64,
    pub dns_lookups: u64,
    pub tcp_connection_attempts: u64,
    pub throughput_per_second: f64,
    pub dedupe_ratio: f64,
    pub error_rate: f64,
    pub host_latency: Vec<HostLatencySnapshot>,
}

#[derive(Clone)]
pub struct HttpFetcher {
    client: Client,
    retry_policy: RetryPolicy,
    user_agent: String,
    from_header: Option<String>,
}

impl Default for HttpFetcher {
    fn default() -> Self {
        Self::with_retry_policy_and_identity(
            RetryPolicy::default(),
            String::from("bfs-webcrawler-rs/0.1 (+https://github.com)"),
            None,
        )
    }
}

impl HttpFetcher {
    pub fn with_retry_policy_and_identity(
        retry_policy: RetryPolicy,
        user_agent: String,
        from_header: Option<String>,
    ) -> Self {
        Self {
            client: ClientBuilder::new()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|_| Client::new()),
            retry_policy,
            user_agent,
            from_header,
        }
    }

    pub fn with_retry_policy(retry_policy: RetryPolicy) -> Self {
        Self::with_retry_policy_and_identity(
            retry_policy,
            String::from("bfs-webcrawler-rs/0.1 (+https://github.com)"),
            None,
        )
    }

    fn build_headers(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Ok(value) = HeaderValue::from_str(&self.user_agent) {
            headers.append(USER_AGENT, value);
        }
        if let Some(from_header) = &self.from_header {
            if let Ok(value) = HeaderValue::from_str(from_header) {
                headers.append(FROM, value);
            }
        }
        headers
    }

    pub fn compute_retry_backoff_millis(&self, attempt: usize, _url: &str) -> u64 {
        let clamped_attempt = attempt.min(12);
        let base = self
            .retry_policy
            .base_delay_ms()
            .saturating_mul(1_u64 << clamped_attempt);
        let delay = base.min(self.retry_policy.max_delay_ms());
        if self.retry_policy.jitter_percent() == 0 {
            return delay;
        }

        let jitter_span = delay.saturating_mul(self.retry_policy.jitter_percent()) / 100;
        if jitter_span == 0 {
            return delay;
        }
        let salt = self.retry_policy.jitter_percent() + 17 * clamped_attempt as u64;
        let jitter = salt % (jitter_span + 1);
        delay
            .saturating_sub(jitter_span / 2)
            .saturating_add(jitter)
            .max(1)
    }

    fn body_from_response_bytes(bytes: &[u8]) -> String {
        String::from_utf8_lossy(bytes).into_owned()
    }

    async fn fetch_text_once(&self, url: &str) -> Result<String, FetchError> {
        let response = self
            .client
            .get(url)
            .headers(self.build_headers())
            .send()
            .await
            .map_err(|err| FetchError::ParseFailed {
                url: url.to_string(),
                attempts: 1,
                details: err.to_string(),
            })?;

        if response.status() != StatusCode::OK {
            return Err(FetchError::RetriesExhausted {
                url: url.to_string(),
                attempts: 1,
                details: format!("HTTP {}", response.status()),
            });
        }

        let bytes = response
            .bytes()
            .await
            .map_err(|err| FetchError::ParseFailed {
                url: url.to_string(),
                attempts: 1,
                details: err.to_string(),
            })?;
        Ok(Self::body_from_response_bytes(&bytes))
    }

    async fn fetch_text_with_retry(&self, url: &str) -> Result<FetchTextOutput, FetchError> {
        for attempt in 0..self.retry_policy.max_attempts() {
            let attempt_n = attempt + 1;
            let result = self.fetch_text_once(url).await;
            match result {
                Ok(body) => {
                    return Ok(FetchTextOutput {
                        body,
                        attempts: attempt_n,
                    });
                }
                Err(mut err) => {
                    match &mut err {
                        FetchError::RetriesExhausted { attempts, .. }
                        | FetchError::ParseFailed { attempts, .. } => *attempts = attempt_n,
                    }
                    if attempt_n >= self.retry_policy.max_attempts() {
                        return Err(err);
                    }
                    let delay_ms = self.compute_retry_backoff_millis(attempt, url);
                    if delay_ms > 0 {
                        sleep(Duration::from_millis(delay_ms)).await;
                    }
                }
            }
        }
        unreachable!("retry loop must always return")
    }
}

#[async_trait]
impl LinkFetcher for HttpFetcher {
    async fn fetch_and_parse_links(&self, url: &str) -> Result<FetchOutput, FetchError> {
        let output = self.fetch_text_with_retry(url).await?;
        Ok(FetchOutput {
            links: extract_links(url, &output.body),
            attempts: output.attempts,
        })
    }

    async fn fetch_text(&self, url: &str) -> Result<FetchTextOutput, FetchError> {
        self.fetch_text_with_retry(url).await
    }
}

#[derive(Debug, Clone, Default)]
struct RobotsPolicy {
    disallow: Vec<String>,
    allow: Vec<String>,
    crawl_delay_ms: Option<u64>,
    sitemap_urls: Vec<String>,
}

impl RobotsPolicy {
    fn is_allowed_path(&self, path: &str) -> bool {
        let mut best_match_len: Option<(usize, bool)> = None;
        for rule in &self.disallow {
            if Self::matches_path(rule, path) {
                let this_len = rule.len();
                if best_match_len.is_none_or(|(prev_len, prev_allow)| {
                    this_len > prev_len || (this_len == prev_len && prev_allow)
                }) {
                    best_match_len = Some((this_len, false));
                }
            }
        }
        for rule in &self.allow {
            if Self::matches_path(rule, path) {
                let this_len = rule.len();
                if best_match_len.is_none_or(|(prev_len, prev_allow)| {
                    this_len > prev_len || (this_len == prev_len && !prev_allow)
                }) {
                    best_match_len = Some((this_len, true));
                }
            }
        }
        best_match_len.is_none_or(|(_, allow)| allow)
    }

    fn matches_path(pattern: &str, path: &str) -> bool {
        if pattern.is_empty() {
            return false;
        }
        if pattern == "*" {
            return true;
        }
        if let Some(prefix) = pattern.strip_suffix('*') {
            path.starts_with(prefix)
        } else {
            path.starts_with(pattern)
        }
    }
}

fn parse_robots_file(body: &str, requested_user_agent: &str) -> RobotsPolicy {
    let mut policy = HashMap::<String, RobotsPolicy>::new();
    let mut global = RobotsPolicy::default();
    let mut active: Vec<String> = Vec::new();

    for raw_line in body.lines() {
        let line = raw_line.split('#').next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }

        let mut split = line.splitn(2, ':');
        let directive = split.next().unwrap_or_default().trim().to_ascii_lowercase();
        let value = split.next().unwrap_or_default().trim();
        if value.is_empty() {
            continue;
        }

        match directive.as_str() {
            "user-agent" => {
                active.clear();
                active.push(value.to_ascii_lowercase());
            }
            "disallow" => {
                if let Some(rule) = canonicalize_path_rule(value) {
                    for agent in &active {
                        policy
                            .entry(agent.to_string())
                            .or_default()
                            .disallow
                            .push(rule.clone());
                    }
                }
            }
            "allow" => {
                if let Some(rule) = canonicalize_path_rule(value) {
                    for agent in &active {
                        policy
                            .entry(agent.to_string())
                            .or_default()
                            .allow
                            .push(rule.clone());
                    }
                }
            }
            "crawl-delay" => {
                if let Ok(seconds) = value.parse::<f64>() {
                    let millis = (seconds * 1000.0) as u64;
                    for agent in &active {
                        policy.entry(agent.to_string()).or_default().crawl_delay_ms = Some(millis);
                    }
                }
            }
            "sitemap" => global.sitemap_urls.push(value.to_string()),
            _ => {}
        }
    }

    let requested = requested_user_agent.to_ascii_lowercase();
    if let Some(matching) = policy.get(&requested).cloned() {
        global.disallow.extend_from_slice(&matching.disallow);
        global.allow.extend_from_slice(&matching.allow);
        if global.crawl_delay_ms.is_none() {
            global.crawl_delay_ms = matching.crawl_delay_ms;
        }
    }
    if let Some(wildcard) = policy.get("*").cloned() {
        global.disallow.extend_from_slice(&wildcard.disallow);
        global.allow.extend_from_slice(&wildcard.allow);
        if global.crawl_delay_ms.is_none() {
            global.crawl_delay_ms = wildcard.crawl_delay_ms;
        }
    }
    global
}

fn canonicalize_path_rule(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.to_string())
}

pub fn extract_links(base_url: &str, body: &str) -> HashSet<String> {
    let root = match Url::parse(base_url) {
        Ok(root) => root,
        Err(_) => return HashSet::new(),
    };

    let document = Html::parse_document(body);
    let mut links = HashSet::new();
    let mut anchors = 0usize;
    for element in document.select(&ANCHOR_SELECTOR) {
        anchors += 1;
        let rel = element
            .value()
            .attr("rel")
            .unwrap_or_default()
            .to_ascii_lowercase();
        if rel.split_whitespace().any(|token| {
            NOFOLLOW_TOKEN
                .iter()
                .any(|needle| token.eq_ignore_ascii_case(needle))
        }) {
            continue;
        }

        if let Some(href) = element.value().attr("href") {
            let merged = match root.join(href) {
                Ok(merged) => merged,
                Err(_) => continue,
            };
            if let Some(normalized) = canonicalize_absolute_url(&merged) {
                links.insert(normalized);
            }
        }
    }

    debug!(base_url, anchors, extracted = links.len(), "extract_links");
    links
}

fn parse_sitemap_index(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cursor = 0usize;
    let lower = body.to_ascii_lowercase();
    let open = "<loc>";
    let close = "</loc>";

    while cursor < lower.len() {
        let start = match lower[cursor..].find(open) {
            Some(index) => cursor + index + open.len(),
            None => break,
        };
        let end = match lower[start..].find(close) {
            Some(index) => start + index,
            None => break,
        };
        let candidate = body[start..end].trim();
        if !candidate.is_empty() {
            out.push(candidate.to_string());
        }
        cursor = end + close.len();
    }
    out
}

pub fn canonicalize_absolute_url(candidate: &Url) -> Option<String> {
    let mut url = candidate.clone();
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }

    let host = url.host_str()?;
    url.set_host(Some(&host.to_ascii_lowercase())).ok()?;

    if let Some(port) = url.port() {
        let remove =
            (url.scheme() == "http" && port == 80) || (url.scheme() == "https" && port == 443);
        if remove {
            let _ = url.set_port(None);
        }
    }

    url.set_fragment(None);

    let mut path = url.path().to_string();
    while path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    if path.is_empty() {
        path.push('/');
    }
    url.set_path(&path);

    if url.query().is_some() {
        let mut pairs = Vec::<(String, String)>::new();
        for (key, value) in url.query_pairs() {
            pairs.push((key.into_owned(), value.into_owned()));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        if pairs.is_empty() {
            url.set_query(None);
        } else {
            let mut serializer = form_urlencoded::Serializer::new(String::new());
            for (key, value) in pairs {
                serializer.append_pair(&key, &value);
            }
            url.set_query(Some(&serializer.finish()));
        }
    } else {
        url.set_query(None);
    }

    Some(url.as_str().to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FrontierCheckpoint {
    version: u32,
    completed_depth: i32,
    frontier: Vec<CrawlRequest>,
    visited: Vec<String>,
    seen: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
enum RequestDecision {
    Process,
    SkipVisited,
    SkipDepthLimit,
    SkipHostFilter,
}

#[derive(Debug, Clone, Copy)]
enum FrontierBackend {
    Json,
    Sqlite,
}

impl FrontierBackend {
    fn from_path(path: &str) -> Self {
        if path.ends_with(".db") || path.ends_with(".sqlite") || path.ends_with(".sqlite3") {
            Self::Sqlite
        } else {
            Self::Json
        }
    }
}

use crate::config::CrawlerConfig;
#[derive(Clone)]
pub struct WebCrawler {
    config: CrawlerConfig,
    domain: String,
    repository: Arc<InMemoryURLRepository>,
    fetcher: Arc<dyn LinkFetcher>,
    time_source: Arc<dyn TimeSource>,
    last_request_time: Arc<DashMap<String, CachePadded<AtomicU64>>>,
    robots_cache: Arc<DashMap<String, Arc<RobotsPolicy>>>,
    sitemap_hosts: Arc<DashSet<String>>,
    cancelled: Arc<AtomicBool>,
    stats: Arc<CrawlStats>,
    started_at_nanos: Arc<AtomicU64>,
    fetch_semaphore: Arc<Semaphore>,
    connected_hosts: Arc<DashSet<String>>,
}

pub type WebCrawlerHandle = Arc<WebCrawler>;

pub type InMemoryWorkToken = crate::WorkToken;

impl WebCrawler {
    pub fn with_components(
        config: CrawlerConfig,
        repository: Arc<InMemoryURLRepository>,
        fetcher: Arc<dyn LinkFetcher>,
        time_source: Arc<dyn TimeSource>,
    ) -> Result<WebCrawlerHandle, CrawlerError> {
        let domain = Url::parse(config.start_url())
            .ok()
            .and_then(|url| url.host_str().map(ToString::to_string))
            .map(|host| host.to_ascii_lowercase())
            .ok_or_else(|| CrawlerError::InvalidStartUrl(config.start_url().to_string()))?;

        let worker_count = config.worker_count().max(1);
        Ok(Arc::new(Self {
            config,
            domain,
            repository,
            fetcher,
            time_source,
            last_request_time: Arc::new(DashMap::new()),
            robots_cache: Arc::new(DashMap::new()),
            sitemap_hosts: Arc::new(DashSet::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(CrawlStats::new()),
            started_at_nanos: Arc::new(AtomicU64::new(0)),
            fetch_semaphore: Arc::new(Semaphore::new(worker_count)),
            connected_hosts: Arc::new(DashSet::new()),
        }))
    }

    pub fn new(config: CrawlerConfig) -> Result<WebCrawlerHandle, CrawlerError> {
        let repository = Arc::new(InMemoryURLRepository::new());
        let fetcher: Arc<dyn LinkFetcher> = Arc::new(HttpFetcher::with_retry_policy_and_identity(
            config.retry_policy(),
            config.user_agent().to_string(),
            config.from_header().map(std::string::ToString::to_string),
        ));
        let time_source: Arc<dyn TimeSource> = Arc::new(MonotonicClock::new());
        Self::with_components(config, repository, fetcher, time_source)
    }

    pub fn start(self: &WebCrawlerHandle) -> Result<(), CrawlerError> {
        self.started_at_nanos
            .store(self.time_source.now_nanos(), Ordering::Relaxed);
        self.config_mutate_semaphore();

        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(self.config.worker_count().max(1))
            .enable_all()
            .build()
            .map_err(|err| CrawlerError::Runtime(err.to_string()))?;

        let crawler = self.clone();
        let control = crawler.clone();
        let metrics_task = crawler
            .config
            .metrics_listen()
            .map(|listen| runtime.spawn(crawler.clone().metrics_endpoint(listen.to_string())));

        let run_result = runtime.block_on(async move { crawler.run_crawl().await });
        control.cancelled.store(true, Ordering::Release);
        if let Some(task) = metrics_task {
            task.abort();
        }
        run_result
    }

    fn config_mutate_semaphore(&self) {
        let worker_count = self.config.worker_count().max(1);
        let current = self.fetch_semaphore.available_permits();
        if worker_count > current {
            self.fetch_semaphore.add_permits(worker_count - current);
        } else if worker_count < current {
            // Tokio semaphores only support increasing permit counts safely for
            // long-lived crawlers. Keep behavior stable and avoid closing active
            // permits.
        }
    }

    async fn run_crawl(self: Arc<Self>) -> Result<(), CrawlerError> {
        let mut frontier = self.load_frontier().await?;
        if frontier.is_empty() {
            let start =
                match canonicalize_absolute_url(&Url::parse(self.config.start_url()).map_err(
                    |_| CrawlerError::InvalidStartUrl(self.config.start_url().to_string()),
                )?) {
                    Some(url) => url,
                    None => {
                        return Err(CrawlerError::InvalidStartUrl(
                            self.config.start_url().to_string(),
                        ))
                    }
                };
            let request = CrawlRequest::new(start, CrawlDepth::Depth0)
                .map_err(|_| CrawlerError::InvalidStartUrl(self.config.start_url().to_string()))?;
            frontier.push_back(request);
            self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
        }

        self.stats
            .queue_depth
            .store(frontier.len() as u64, Ordering::Release);

        let mut completed_depth = -1;
        while !frontier.is_empty() && !self.cancelled.load(Ordering::Acquire) {
            let Some(front) = frontier.front() else {
                break;
            };
            let current_depth = front.depth_value();
            if !self.config.max_depth().is_unlimited()
                && current_depth > self.config.max_depth_value()
            {
                break;
            }

            let mut batch = Vec::new();
            while let Some(request) = frontier.pop_front() {
                if request.depth_value() == current_depth {
                    batch.push(request);
                } else {
                    frontier.push_front(request);
                    break;
                }
            }
            if batch.is_empty() {
                break;
            }

            let mut next_layer = Vec::<CrawlRequest>::new();
            let mut join_set = JoinSet::new();

            for request in batch {
                if self.cancelled.load(Ordering::Acquire) {
                    break;
                }

                match self.should_process(&request) {
                    RequestDecision::Process => {}
                    RequestDecision::SkipVisited => {
                        self.stats.skipped_visited.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    RequestDecision::SkipDepthLimit => {
                        self.stats
                            .skipped_depth_limit
                            .fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    RequestDecision::SkipHostFilter => {
                        self.stats
                            .skipped_host_filter
                            .fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }

                self.stats.dispatched.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .in_flight_requests
                    .fetch_add(1, Ordering::Relaxed);
                let crawler = self.clone();
                let semaphore = Arc::clone(&self.fetch_semaphore);
                join_set.spawn(async move {
                    let permit = semaphore.clone().acquire_owned().await.map_err(|_| {
                        FetchError::ParseFailed {
                            url: request.url.clone(),
                            attempts: 1,
                            details: String::from("task cancelled"),
                        }
                    })?;
                    let output = crawler.process_request(request).await;
                    drop(permit);
                    output
                });
            }

            while let Some(joined) = join_set.join_next().await {
                self.stats
                    .in_flight_requests
                    .fetch_sub(1, Ordering::Relaxed);
                match joined {
                    Ok(Ok(result)) => {
                        next_layer.extend(result);
                    }
                    Ok(Err(err)) => {
                        error!(error = %err, "fetch failed");
                    }
                    Err(task_err) => {
                        self.stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
                        self.stats.fetch_retries.fetch_add(1, Ordering::Relaxed);
                        error!(error = %task_err, "task failed");
                    }
                }
            }

            for request in next_layer {
                if self.config.max_depth().is_unlimited()
                    || request.depth_value() <= self.config.max_depth_value()
                {
                    frontier.push_back(request);
                    self.stats.enqueued.fetch_add(1, Ordering::Relaxed);
                }
            }

            self.stats
                .queue_depth
                .store(frontier.len() as u64, Ordering::Release);
            self.record_checkpoint(current_depth, &frontier).await;
            completed_depth = current_depth;
        }

        let snapshot = self.stats.snapshot(
            self.started_at_nanos.load(Ordering::Acquire),
            self.time_source.now_nanos(),
        );
        info!(
            completed_depth = completed_depth,
            enqueued = snapshot.enqueued,
            visited = snapshot.visited,
            dispatched = snapshot.dispatched,
            queue_depth = snapshot.queue_depth,
            in_flight = snapshot.in_flight_requests,
            throughput_per_second = snapshot.throughput_per_second,
            "crawl complete"
        );

        if completed_depth >= 0 {
            self.repository
                .seen_urls_snapshot()
                .into_iter()
                .for_each(|_seen| ());
        }

        let _ = self
            .config
            .checkpoint_path()
            .map(|checkpoint_path| fs::remove_file(checkpoint_path).ok());

        Ok(())
    }

    async fn process_request(
        self: &Arc<Self>,
        request: CrawlRequest,
    ) -> Result<Vec<CrawlRequest>, FetchError> {
        if self.cancelled.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }

        let fetch_start = Instant::now();
        self.enforce_rate_limit(&request.url).await?;
        let host = self.extract_host(&request.url)?;
        self.track_connection_hint(&host);
        self.repository.mark_visited(&request.url);
        self.stats.visited.fetch_add(1, Ordering::Relaxed);

        let fetched = match self.fetcher.fetch_and_parse_links(&request.url).await {
            Ok(fetched) => fetched,
            Err(error) => {
                let attempts = error.attempts().max(1) as u64;
                self.stats
                    .fetch_attempts
                    .fetch_add(attempts, Ordering::Relaxed);
                self.stats
                    .fetch_retries
                    .fetch_add(attempts.saturating_sub(1), Ordering::Relaxed);
                self.stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };

        self.stats
            .fetch_attempts
            .fetch_add(fetched.attempts.max(1) as u64, Ordering::Relaxed);
        let extra_retries = fetched.attempts.saturating_sub(1) as u64;
        if extra_retries > 0 {
            self.stats
                .fetch_retries
                .fetch_add(extra_retries, Ordering::Relaxed);
        }

        let policy = if self.config.robots_enabled() {
            self.policy_for_url(&request.url).await
        } else {
            RobotsPolicy::default()
        };
        let next_depth = self.next_depth_for(&request.depth);
        let mut discovered = Vec::new();

        let path = self.path_for_url(&request.url);
        if !policy.is_allowed_path(&path) {
            return Ok(discovered);
        }

        for link in fetched.links {
            if !self.is_link_allowed(&link) {
                self.stats
                    .skipped_host_filter
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            }

            if !self.config.max_depth().is_unlimited()
                && next_depth.value() > self.config.max_depth_value()
            {
                continue;
            }

            let Ok(parsed) = Url::parse(&link) else {
                self.stats
                    .skipped_host_filter
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            };
            let Some(url) = canonicalize_absolute_url(&parsed) else {
                continue;
            };

            if !policy.is_allowed_path(parsed.path()) {
                self.stats
                    .skipped_host_filter
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            }

            match CrawlRequest::new(url, next_depth) {
                Ok(next_request) => {
                    if self.repository.add_to_queue(next_request.clone()) {
                        self.stats.discovered_links.fetch_add(1, Ordering::Relaxed);
                        discovered.push(next_request);
                    } else {
                        self.stats.duplicate_links.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(_) => {
                    self.stats
                        .skipped_host_filter
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        if self.config.robots_enabled() {
            for sitemap in self.sitemap_urls_for(&host).await {
                if let Ok(parsed) = Url::parse(&sitemap) {
                    if let Some(url) = canonicalize_absolute_url(&parsed) {
                        if self.is_link_allowed(&url) {
                            if let Ok(next_request) = CrawlRequest::new(url.clone(), next_depth) {
                                if self.repository.add_to_queue(next_request.clone()) {
                                    self.stats.discovered_links.fetch_add(1, Ordering::Relaxed);
                                    discovered.push(next_request);
                                } else {
                                    self.stats.duplicate_links.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                    }
                }
            }
        }

        let elapsed_nanos = fetch_start.elapsed().as_nanos() as u64;
        self.stats.record_fetch_duration(elapsed_nanos);
        self.stats.record_host_latency(&host, elapsed_nanos);
        Ok(discovered)
    }

    fn extract_host(&self, url: &str) -> Result<String, FetchError> {
        Url::parse(url)
            .ok()
            .and_then(|uri| uri.host_str().map(std::string::ToString::to_string))
            .ok_or_else(|| FetchError::ParseFailed {
                url: url.to_string(),
                attempts: 1,
                details: String::from("invalid host"),
            })
    }

    fn path_for_url(&self, url: &str) -> String {
        Url::parse(url)
            .ok()
            .map(|uri| uri.path().to_string())
            .unwrap_or_default()
    }

    fn should_process(&self, request: &CrawlRequest) -> RequestDecision {
        if self.repository.is_visited(&request.url) {
            return RequestDecision::SkipVisited;
        }

        if !self.config.max_depth().is_unlimited()
            && request.depth_value() > self.config.max_depth_value()
        {
            return RequestDecision::SkipDepthLimit;
        }

        if !self.is_link_allowed(&request.url) {
            return RequestDecision::SkipHostFilter;
        }
        RequestDecision::Process
    }

    fn is_link_allowed(&self, url: &str) -> bool {
        let parsed = match Url::parse(url) {
            Ok(uri) => uri,
            Err(_) => return false,
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            return false;
        }
        let host = match parsed.host_str() {
            Some(host) => host.to_ascii_lowercase(),
            None => return false,
        };

        if !self.domain_is_allowed(&host) {
            return false;
        }
        if self.host_matches_denylist(&host) {
            return false;
        }
        if parsed.as_str().len() > self.config.max_url_length() {
            return false;
        }
        let path_depth = parsed
            .path()
            .split('/')
            .filter(|part| !part.is_empty())
            .count();
        if path_depth > self.config.max_path_depth() {
            return false;
        }
        true
    }

    fn domain_is_allowed(&self, host: &str) -> bool {
        if !self.config.domain_allowlist().is_empty() && !self.host_matches_allowlist(host) {
            return false;
        }
        if self.config.domain_allowlist().is_empty() {
            host == self.domain
        } else {
            self.host_matches_allowlist(host)
        }
    }

    fn host_matches_allowlist(&self, host: &str) -> bool {
        self.config
            .domain_allowlist()
            .iter()
            .any(|entry| self.host_matches_pattern(entry, host))
    }

    fn host_matches_denylist(&self, host: &str) -> bool {
        self.config
            .domain_denylist()
            .iter()
            .any(|entry| self.host_matches_pattern(entry, host))
    }

    fn host_matches_pattern(&self, pattern: &str, host: &str) -> bool {
        let pattern = pattern.to_ascii_lowercase();
        if let Some(stripped) = pattern.strip_prefix("*.") {
            host == stripped || host.ends_with(pattern.as_str())
        } else {
            host == pattern
        }
    }

    fn next_depth_for(&self, depth: &CrawlDepth) -> CrawlDepth {
        let next = depth.value() + 1;
        CrawlDepth::next_depth(next)
    }

    fn track_connection_hint(&self, host: &str) {
        if self.connected_hosts.insert(host.to_string()) {
            self.stats
                .tcp_connection_attempts
                .fetch_add(1, Ordering::Relaxed);
        }
        self.stats.dns_lookups.fetch_add(1, Ordering::Relaxed);
    }

    fn should_rate_limit(&self) -> bool {
        !self.config.rate_limit().is_unlimited()
    }

    async fn enforce_rate_limit(&self, url: &str) -> Result<(), FetchError> {
        if !self.should_rate_limit() && !self.config.robots_enabled() {
            return Ok(());
        }

        let host = self
            .extract_host(url)
            .map_err(|_| FetchError::ParseFailed {
                url: url.to_string(),
                attempts: 1,
                details: String::from("cannot determine host for rate limit"),
            })?;

        let mut minimum_millis = self.config.delay_between_requests();
        if self.config.robots_enabled() {
            let robots_url = format!("https://{host}/");
            let policy = self.policy_for_url(&robots_url).await;
            if let Some(delay) = policy.crawl_delay_ms {
                let delay = i64::try_from(delay).unwrap_or(i64::MAX);
                if delay > minimum_millis {
                    minimum_millis = delay;
                }
            }
        }

        if minimum_millis <= 0 {
            return Ok(());
        }

        let minimum_nanos = (minimum_millis as u64).saturating_mul(1_000_000);
        let mut now = self.time_source.now_nanos();
        loop {
            let entry = self
                .last_request_time
                .entry(host.clone())
                .or_insert_with(|| CachePadded::new(AtomicU64::new(0)));
            let previous = entry.value().load(Ordering::Acquire);
            if previous == 0 {
                entry.store(now, Ordering::Release);
                return Ok(());
            }
            let elapsed = now.saturating_sub(previous);
            if elapsed >= minimum_nanos {
                entry.store(now, Ordering::Release);
                return Ok(());
            }
            let wait_nanos = minimum_nanos - elapsed;
            self.time_source.park_nanos(wait_nanos);
            now = self.time_source.now_nanos();
        }
    }

    async fn policy_for_url(&self, url: &str) -> RobotsPolicy {
        if !self.config.robots_enabled() {
            return RobotsPolicy::default();
        }
        let host = match Url::parse(url)
            .ok()
            .and_then(|uri| uri.host_str().map(str::to_string))
        {
            Some(host) => host.to_ascii_lowercase(),
            None => return RobotsPolicy::default(),
        };

        if let Some(existing) = self.robots_cache.get(&host) {
            return existing.value().as_ref().clone();
        }

        let robots_url = format!("https://{host}/robots.txt");
        let policy = match self.fetcher.fetch_text(&robots_url).await {
            Ok(body) => {
                self.stats
                    .tcp_connection_attempts
                    .fetch_add(1, Ordering::Relaxed);
                parse_robots_file(&body.body, self.config.user_agent())
            }
            Err(_) => RobotsPolicy::default(),
        };

        self.robots_cache
            .insert(host.to_string(), Arc::new(policy.clone()));
        policy
    }

    async fn sitemap_urls_for(&self, host: &str) -> Vec<String> {
        if self.sitemap_hosts.contains(host) {
            return Vec::new();
        }
        self.sitemap_hosts.insert(host.to_string());

        let policy = self.policy_for_url(&format!("https://{host}/")).await;
        let mut urls = Vec::new();
        for sitemap in policy.sitemap_urls {
            let Ok(body) = self.fetcher.fetch_text(&sitemap).await else {
                continue;
            };
            self.stats
                .tcp_connection_attempts
                .fetch_add(1, Ordering::Relaxed);
            urls.extend(parse_sitemap_index(&body.body).into_iter());
        }
        urls
    }

    pub fn is_valid_link(&self, url: &str) -> bool {
        let uri = match Url::parse(url) {
            Ok(uri) => uri,
            Err(_) => return false,
        };
        let host = match uri.host_str() {
            Some(host) => host.to_ascii_lowercase(),
            None => return false,
        };
        host == self.domain && self.is_link_allowed(url)
    }

    pub fn visited_urls(&self) -> Vec<String> {
        self.repository.visited_urls_snapshot()
    }

    pub fn stats_snapshot(&self) -> CrawlStatsSnapshot {
        self.stats.snapshot(
            self.started_at_nanos.load(Ordering::Acquire),
            self.time_source.now_nanos(),
        )
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    async fn load_frontier(&self) -> Result<VecDeque<CrawlRequest>, CrawlerError> {
        let checkpoint_path = match self.config.checkpoint_path() {
            Some(path) => path,
            None => return Ok(VecDeque::new()),
        };
        if !self.config.resume_from_checkpoint() || !Path::new(checkpoint_path).exists() {
            return Ok(VecDeque::new());
        }

        let path = Path::new(checkpoint_path);
        match FrontierBackend::from_path(checkpoint_path) {
            FrontierBackend::Json => {
                let payload = fs::read_to_string(path).map_err(|err| {
                    CrawlerError::Runtime(format!("failed to read checkpoint file: {err}"))
                })?;
                let checkpoint: FrontierCheckpoint =
                    serde_json::from_str(&payload).map_err(|err| {
                        CrawlerError::Runtime(format!("invalid checkpoint format: {err}"))
                    })?;

                self.repository.restore_visited(checkpoint.visited);
                self.repository.restore_seen(checkpoint.seen);
                Ok(VecDeque::from(checkpoint.frontier))
            }
            FrontierBackend::Sqlite => {
                let conn = Connection::open(path).map_err(|err| {
                    CrawlerError::Runtime(format!("failed to open sqlite checkpoint: {err}"))
                })?;
                self.initialize_sqlite_frontier_schema(&conn)?;
                let frontier = self.load_sqlite_frontier(&conn)?;
                let visited = self.load_sqlite_set(&conn, "visited")?;
                let seen = self.load_sqlite_set(&conn, "seen")?;
                self.repository.restore_visited(visited);
                self.repository.restore_seen(seen);
                Ok(frontier)
            }
        }
    }

    async fn record_checkpoint(&self, completed_depth: i32, frontier: &VecDeque<CrawlRequest>) {
        let Some(checkpoint_path) = self.config.checkpoint_path() else {
            return;
        };

        if self.config.checkpoint_every() == 0 || completed_depth < 0 {
            return;
        }
        if completed_depth % self.config.checkpoint_every() as i32 != 0 {
            return;
        }

        let checkpoint = FrontierCheckpoint {
            version: 1,
            completed_depth,
            frontier: frontier.iter().cloned().collect(),
            visited: self.repository.visited_urls_snapshot(),
            seen: self.repository.seen_urls_snapshot(),
        };

        let backend = FrontierBackend::from_path(checkpoint_path);
        match backend {
            FrontierBackend::Json => {
                let payload = match serde_json::to_vec_pretty(&checkpoint) {
                    Ok(payload) => payload,
                    Err(err) => {
                        error!(error = %err, "checkpoint JSON serialization failed");
                        return;
                    }
                };
                if let Err(err) = fs::write(checkpoint_path, payload) {
                    error!(
                        error = %err,
                        path = checkpoint_path,
                        "checkpoint write failed"
                    );
                }
            }
            FrontierBackend::Sqlite => {
                if let Err(err) = self.save_sqlite_checkpoint(checkpoint_path, &checkpoint) {
                    error!(error = %err, path = checkpoint_path, "sqlite checkpoint write failed");
                }
            }
        }
    }

    fn initialize_sqlite_frontier_schema(&self, conn: &Connection) -> Result<(), CrawlerError> {
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS meta(
                key TEXT PRIMARY KEY,
                value INTEGER
            );
            CREATE TABLE IF NOT EXISTS frontier(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                depth INTEGER NOT NULL,
                url TEXT NOT NULL UNIQUE
            );
            CREATE TABLE IF NOT EXISTS visited(
                url TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS seen(
                url TEXT PRIMARY KEY
            );
            ",
        )
        .map_err(|err| CrawlerError::Runtime(format!("failed to initialize sqlite schema: {err}")))
    }

    fn load_sqlite_frontier(
        &self,
        conn: &Connection,
    ) -> Result<VecDeque<CrawlRequest>, CrawlerError> {
        let mut stmt = conn
            .prepare("SELECT depth,url FROM frontier ORDER BY id ASC")
            .map_err(|err| CrawlerError::Runtime(format!("failed to query frontier: {err}")))?;
        let mut rows = stmt
            .query_map([], |row: &Row| {
                Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|err| CrawlerError::Runtime(format!("failed to iterate frontier: {err}")))?;
        let mut frontier = VecDeque::new();
        for row in rows.by_ref() {
            let (depth, url) =
                row.map_err(|err| CrawlerError::Runtime(format!("invalid frontier row: {err}")))?;
            let depth = CrawlDepth::from_value(depth)
                .map_err(|_| CrawlerError::Runtime(String::from("invalid depth in frontier")))?;
            frontier.push_back(CrawlRequest::new(url, depth).map_err(|err| {
                CrawlerError::Runtime(format!("invalid frontier URL in checkpoint: {err}"))
            })?);
        }
        Ok(frontier)
    }

    fn load_sqlite_set(&self, conn: &Connection, table: &str) -> Result<Vec<String>, CrawlerError> {
        let sql = format!("SELECT url FROM {table}");
        let mut stmt = conn
            .prepare(&sql)
            .map_err(|err| CrawlerError::Runtime(format!("failed to read {table}: {err}")))?;
        let rows = stmt
            .query_map([], |row: &Row| row.get::<_, String>(0))
            .map_err(|err| CrawlerError::Runtime(format!("failed to iterate {table}: {err}")))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(
                row.map_err(|err| CrawlerError::Runtime(format!("invalid {table} row: {err}")))?,
            );
        }
        Ok(out)
    }

    fn save_sqlite_checkpoint(
        &self,
        path: &str,
        checkpoint: &FrontierCheckpoint,
    ) -> Result<(), CrawlerError> {
        let mut conn = Connection::open(path).map_err(|err| {
            CrawlerError::Runtime(format!("failed to open sqlite checkpoint: {err}"))
        })?;
        self.initialize_sqlite_frontier_schema(&conn)?;

        let tx = conn
            .transaction()
            .map_err(|err| CrawlerError::Runtime(format!("failed to start sqlite tx: {err}")))?;

        tx.execute("DELETE FROM frontier", [])
            .map_err(|err| CrawlerError::Runtime(format!("failed to clear frontier: {err}")))?;
        tx.execute("DELETE FROM visited", [])
            .map_err(|err| CrawlerError::Runtime(format!("failed to clear visited: {err}")))?;
        tx.execute("DELETE FROM seen", [])
            .map_err(|err| CrawlerError::Runtime(format!("failed to clear seen: {err}")))?;
        tx.execute(
            "INSERT OR REPLACE INTO meta(key,value) VALUES('completed_depth', ?1)",
            params![checkpoint.completed_depth],
        )
        .map_err(|err| CrawlerError::Runtime(format!("failed to write meta: {err}")))?;

        {
            let mut frontier_insert = tx
                .prepare("INSERT INTO frontier(depth,url) VALUES (?1,?2)")
                .map_err(|err| {
                    CrawlerError::Runtime(format!("failed to prepare frontier insert: {err}"))
                })?;
            for request in &checkpoint.frontier {
                frontier_insert
                    .execute(params![request.depth_value(), &request.url])
                    .map_err(|err| {
                        CrawlerError::Runtime(format!("failed to insert frontier row: {err}"))
                    })?;
            }
        }

        {
            let mut visited_insert =
                tx.prepare("INSERT INTO visited(url) VALUES(?1)")
                    .map_err(|err| {
                        CrawlerError::Runtime(format!("failed to prepare visited insert: {err}"))
                    })?;
            for url in &checkpoint.visited {
                let _ = visited_insert.execute(params![url]);
            }
        }

        {
            let mut seen_insert =
                tx.prepare("INSERT INTO seen(url) VALUES(?1)")
                    .map_err(|err| {
                        CrawlerError::Runtime(format!("failed to prepare seen insert: {err}"))
                    })?;
            for url in &checkpoint.seen {
                let _ = seen_insert.execute(params![url]);
            }
        }

        tx.commit().map_err(|err| {
            CrawlerError::Runtime(format!("failed to commit sqlite checkpoint: {err}"))
        })?;
        Ok(())
    }

    async fn metrics_endpoint(self: Arc<Self>, listen: String) -> io::Result<()> {
        let listener = TcpListener::bind(&listen).await?;
        let crawler = self.clone();
        loop {
            if crawler.cancelled.load(Ordering::Acquire) {
                return Ok(());
            }
            let (mut socket, _) = listener.accept().await?;
            let mut request = [0u8; 256];
            let _ = socket.read(&mut request).await;
            let path = if request.starts_with(b"GET /metrics") {
                "/metrics"
            } else {
                "/"
            };

            let payload = if path == "/metrics" {
                crawler.metrics_text_payload(&crawler.stats_snapshot())
            } else {
                String::from("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            };
            if path == "/metrics" {
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                socket.write_all(response.as_bytes()).await?;
            } else {
                socket.write_all(payload.as_bytes()).await?;
            }
        }
    }

    fn metrics_text_payload(&self, snapshot: &CrawlStatsSnapshot) -> String {
        let mut lines = vec![
            format!("bfs_enqueued {}", snapshot.enqueued),
            format!("bfs_visited {}", snapshot.visited),
            format!("bfs_dispatched {}", snapshot.dispatched),
            format!("bfs_skipped_visited {}", snapshot.skipped_visited),
            format!("bfs_skipped_depth_limit {}", snapshot.skipped_depth_limit),
            format!("bfs_skipped_host_filter {}", snapshot.skipped_host_filter),
            format!("bfs_queue_depth {}", snapshot.queue_depth),
            format!("bfs_in_flight_requests {}", snapshot.in_flight_requests),
            format!("bfs_fetch_failures {}", snapshot.fetch_failures),
            format!("bfs_fetch_attempts {}", snapshot.fetch_attempts),
            format!("bfs_fetch_retries {}", snapshot.fetch_retries),
            format!("bfs_dedupe_ratio {}", snapshot.dedupe_ratio),
            format!("bfs_error_rate {}", snapshot.error_rate),
            format!("bfs_dns_lookups {}", snapshot.dns_lookups),
            format!(
                "bfs_tcp_connection_attempts {}",
                snapshot.tcp_connection_attempts
            ),
            format!(
                "bfs_fetch_duration_min_nanos {}",
                snapshot.fetch_duration_min_nanos
            ),
            format!(
                "bfs_fetch_duration_max_nanos {}",
                snapshot.fetch_duration_max_nanos
            ),
            format!(
                "bfs_fetch_duration_avg_nanos {}",
                snapshot.fetch_duration_avg_nanos
            ),
            format!(
                "bfs_throughput_per_second {}",
                snapshot.throughput_per_second
            ),
        ];

        for host in &snapshot.host_latency {
            lines.push(format!(
                "bfs_host_latency_nanos_sum{{host=\"{}\"}} {}",
                host.host, host.avg_nanos
            ));
        }
        lines.push(String::new());
        lines.join("\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    #[test]
    fn canonicalize_drop_default_ports_and_fragments() {
        let parsed = Url::parse("https://Example.COM:443/path/?a=b#frag").unwrap();
        let normalized = canonicalize_absolute_url(&parsed).expect("canonicalized");
        assert_eq!(normalized, "https://example.com/path?a=b");
    }

    #[test]
    fn extract_links_respects_nofollow() {
        let links = extract_links(
            "https://example.com",
            "<a rel=\"nofollow\" href=\"/skip\">skip</a><a href=\"/take\">take</a>",
        );
        assert!(!links.iter().any(|link| link.ends_with("/skip")));
        assert!(links.iter().any(|link| link.ends_with("/take")));
    }

    struct FakeClock {
        now: AtomicU64,
    }

    impl FakeClock {
        fn new() -> Self {
            Self {
                now: AtomicU64::new(0),
            }
        }
    }

    impl TimeSource for FakeClock {
        fn now_nanos(&self) -> u64 {
            self.now.fetch_add(1_000, Ordering::AcqRel)
        }

        fn park_nanos(&self, nanos: u64) {
            self.now.fetch_add(nanos, Ordering::AcqRel);
        }
    }

    #[derive(Clone)]
    struct EmptyGraphFetcher;

    #[async_trait]
    impl LinkFetcher for EmptyGraphFetcher {
        async fn fetch_and_parse_links(&self, _url: &str) -> Result<FetchOutput, FetchError> {
            Ok(FetchOutput {
                links: HashSet::new(),
                attempts: 1,
            })
        }
    }

    #[derive(Clone)]
    struct ResumeGraphFetcher {
        graph: HashMap<String, HashSet<String>>,
    }

    #[async_trait]
    impl LinkFetcher for ResumeGraphFetcher {
        async fn fetch_and_parse_links(&self, url: &str) -> Result<FetchOutput, FetchError> {
            Ok(FetchOutput {
                links: self.graph.get(url).cloned().unwrap_or_default(),
                attempts: 1,
            })
        }
    }

    #[test]
    fn canonicalize_path_matching_prefers_longest_allow() {
        let mut policy = RobotsPolicy::default();
        policy.disallow.push("/".to_string());
        policy.allow.push("/public/".to_string());
        assert!(policy.is_allowed_path("/public/index.html"));
        assert!(!policy.is_allowed_path("/private"));
    }

    #[test]
    fn metrics_snapshot_is_coherent() {
        let mut cache = HashMap::new();
        cache.insert("x", ());
        let stats = CrawlStats::new();
        stats.discovered_links.fetch_add(2, Ordering::Relaxed);
        stats.duplicate_links.fetch_add(1, Ordering::Relaxed);
        stats.fetch_attempts.fetch_add(5, Ordering::Relaxed);
        stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
        let snapshot = stats.snapshot(0, 1_000);
        assert!((snapshot.dedupe_ratio - 0.5).abs() < f64::EPSILON);
        assert!((snapshot.error_rate - 0.2).abs() < f64::EPSILON);
    }

    #[test]
    fn sqlite_frontier_checkpoint_round_trip() {
        let path = std::env::temp_dir().join(format!(
            "bfs-webcrawler-sqlite-round-trip-{}-{}.db",
            std::process::id(),
            rand_id()
        ));
        let _ = std::fs::remove_file(&path);

        let config = CrawlerConfig::builder()
            .start_url("https://example.com/")
            .checkpoint_path(path.to_string_lossy())
            .resume_from_checkpoint(true)
            .build()
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            std::sync::Arc::new(InMemoryURLRepository::new()),
            std::sync::Arc::new(EmptyGraphFetcher),
            std::sync::Arc::new(FakeClock::new()),
        )
        .unwrap();

        let request =
            CrawlRequest::new("https://example.com/roundtrip-root", CrawlDepth::Depth0).unwrap();
        let checkpoint = FrontierCheckpoint {
            version: 1,
            completed_depth: 0,
            frontier: vec![request.clone()],
            visited: vec![request.url.clone()],
            seen: vec![request.url.clone()],
        };

        crawler
            .save_sqlite_checkpoint(
                path.to_str().expect("checkpoint path must be valid"),
                &checkpoint,
            )
            .expect("sqlite checkpoint should persist");

        let loaded = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(async { crawler.load_frontier().await })
            .expect("checkpoint should load");

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].url, request.url);
        assert_eq!(
            crawler.repository.seen_urls_snapshot(),
            vec![request.url.clone()]
        );
        assert!(crawler
            .repository
            .visited_urls_snapshot()
            .contains(&request.url));
        assert!(path.exists());
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn crawler_resumes_sqlite_frontier_seeded_state() {
        let path = std::env::temp_dir().join(format!(
            "bfs-webcrawler-sqlite-resume-{}-{}.db",
            std::process::id(),
            rand_id()
        ));
        let _ = std::fs::remove_file(&path);

        let root = "https://example.com/resume-root".to_string();
        let child = "https://example.com/resume-child".to_string();
        let mut graph = HashMap::new();
        graph.insert(root.clone(), HashSet::from([child.clone()]));

        let config = CrawlerConfig::builder()
            .start_url(&root)
            .max_depth(CrawlDepth::Depth1)
            .checkpoint_path(path.to_string_lossy())
            .resume_from_checkpoint(true)
            .checkpoint_every(1)
            .worker_count(1)
            .build()
            .unwrap();

        let bootstrap = WebCrawler::with_components(
            config.clone(),
            std::sync::Arc::new(InMemoryURLRepository::new()),
            std::sync::Arc::new(ResumeGraphFetcher {
                graph: graph.clone(),
            }),
            std::sync::Arc::new(FakeClock::new()),
        )
        .unwrap();

        bootstrap
            .save_sqlite_checkpoint(
                path.to_str().expect("checkpoint path must be valid"),
                &FrontierCheckpoint {
                    version: 1,
                    completed_depth: -1,
                    frontier: vec![CrawlRequest::new(root.clone(), CrawlDepth::Depth0).unwrap()],
                    visited: Vec::new(),
                    seen: Vec::new(),
                },
            )
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            std::sync::Arc::new(InMemoryURLRepository::new()),
            std::sync::Arc::new(ResumeGraphFetcher { graph }),
            std::sync::Arc::new(FakeClock::new()),
        )
        .unwrap();

        crawler.start().unwrap();
        let visited = crawler.visited_urls();
        assert!(visited.iter().any(|url| url == &root));
        assert!(visited.iter().any(|url| url == &child));
        assert!(!path.exists());
    }

    fn rand_id() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |now| now.as_nanos() as u64)
    }
}
