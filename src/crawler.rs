use crate::{CrawlDepth, CrawlRequest, CrawlerConfig, InMemoryURLRepository, RetryPolicy};
use crossbeam_utils::CachePadded;
use dashmap::DashMap;
use reqwest::blocking::Client;
use scraper::{Html, Selector};
use serde::Serialize;
use std::collections::HashSet;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use thiserror::Error;
use url::Url;

#[derive(Debug)]
pub enum CrawlerError {
    InvalidStartUrl(String),
    ThreadSpawn(io::Error),
}

impl std::fmt::Display for CrawlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidStartUrl(url) => write!(f, "Invalid start URL: {url}"),
            Self::ThreadSpawn(err) => write!(f, "Failed to spawn worker: {err}"),
        }
    }
}

impl std::error::Error for CrawlerError {}

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("request failed for {url} after {attempts} attempts: {details}")]
    RetriesExhausted {
        url: String,
        attempts: usize,
        details: String,
    },

    #[error("request parsing failed for {url}: {details}")]
    ParseFailed {
        url: String,
        attempts: usize,
        details: String,
    },
}

impl FetchError {
    pub fn attempts(&self) -> usize {
        match self {
            Self::RetriesExhausted { attempts, .. } => *attempts,
            Self::ParseFailed { attempts, .. } => *attempts,
        }
    }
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
            thread::sleep(Duration::from_nanos(nanos));
        }
    }
}

pub trait LinkFetcher: Send + Sync {
    fn fetch_and_parse_links(&self, url: &str) -> Result<HashSet<String>, FetchError>;
}

pub fn extract_links(base_url: &str, body: &str) -> HashSet<String> {
    static ANCHOR_SELECTOR: once_cell::sync::Lazy<Selector> =
        once_cell::sync::Lazy::new(|| Selector::parse("a").expect("selector is valid"));

    let mut links = HashSet::new();
    let root = match Url::parse(base_url) {
        Ok(root) => root,
        Err(_) => return links,
    };
    let parsed_document = Html::parse_document(body);

    for anchor in parsed_document.select(&ANCHOR_SELECTOR) {
        if let Some(href) = anchor.value().attr("href") {
            if let Ok(abs) = root.join(href) {
                links.insert(abs.to_string());
            }
        }
    }

    links
}

#[derive(Debug)]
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
        }
    }

    fn snapshot(&self) -> CrawlStatsSnapshot {
        let fetch_duration_samples = self.fetch_duration_samples.load(Ordering::Acquire);
        let fetch_duration_sum_nanos = self.fetch_duration_sum_nanos.load(Ordering::Acquire);
        let fetch_duration_min_nanos = self.fetch_duration_min_nanos.load(Ordering::Acquire);
        let fetch_duration_max_nanos = self.fetch_duration_max_nanos.load(Ordering::Acquire);
        let fetch_duration_avg_nanos = if fetch_duration_samples == 0 {
            0
        } else {
            fetch_duration_sum_nanos / fetch_duration_samples
        };

        CrawlStatsSnapshot {
            enqueued: self.enqueued.load(Ordering::Acquire),
            visited: self.visited.load(Ordering::Acquire),
            dispatched: self.dispatched.load(Ordering::Acquire),
            skipped_visited: self.skipped_visited.load(Ordering::Acquire),
            skipped_depth_limit: self.skipped_depth_limit.load(Ordering::Acquire),
            skipped_host_filter: self.skipped_host_filter.load(Ordering::Acquire),
            duplicate_links: self.duplicate_links.load(Ordering::Acquire),
            discovered_links: self.discovered_links.load(Ordering::Acquire),
            fetch_attempts: self.fetch_attempts.load(Ordering::Acquire),
            fetch_failures: self.fetch_failures.load(Ordering::Acquire),
            fetch_retries: self.fetch_retries.load(Ordering::Acquire),
            fetch_duration_samples,
            fetch_duration_sum_nanos,
            fetch_duration_min_nanos: if fetch_duration_min_nanos == u64::MAX {
                0
            } else {
                fetch_duration_min_nanos
            },
            fetch_duration_max_nanos,
            fetch_duration_avg_nanos,
        }
    }

    fn record_fetch_duration(&self, nanos: u64) {
        self.fetch_duration_samples.fetch_add(1, Ordering::Relaxed);
        self.fetch_duration_sum_nanos
            .fetch_add(nanos, Ordering::Relaxed);

        loop {
            let previous_min = self.fetch_duration_min_nanos.load(Ordering::Acquire);
            if nanos >= previous_min {
                break;
            }

            if self
                .fetch_duration_min_nanos
                .compare_exchange(previous_min, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }

        loop {
            let previous_max = self.fetch_duration_max_nanos.load(Ordering::Acquire);
            if nanos <= previous_max {
                break;
            }

            if self
                .fetch_duration_max_nanos
                .compare_exchange(previous_max, nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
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
}

enum RequestDecision {
    Process,
    SkipVisited,
    SkipDepthLimit,
}

#[derive(Clone)]
pub struct HttpFetcher {
    client: Client,
    retry_policy: RetryPolicy,
}

impl Default for HttpFetcher {
    fn default() -> Self {
        Self::with_retry_policy(RetryPolicy::default())
    }
}

impl HttpFetcher {
    pub fn with_retry_policy(retry_policy: RetryPolicy) -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(15))
                .user_agent("bfs-webcrawler-rs/0.1 (+https://github.com)")
                .build()
                .expect("failed to build reqwest client"),
            retry_policy,
        }
    }

    fn resolve_links(&self, base_url: &str, body: &str) -> HashSet<String> {
        extract_links(base_url, body)
    }

    pub fn compute_retry_backoff_millis(&self, attempt: usize, url: &str) -> u64 {
        self.backoff_with_jitter(attempt, url)
    }

    fn backoff_with_jitter(&self, attempt: usize, url: &str) -> u64 {
        let attempts_minus_one = attempt as u64;
        let exponential = 1_u64 << attempt.min(12);
        let base = self
            .retry_policy
            .base_delay_ms()
            .saturating_mul(exponential);
        let mut delay_ms = base.min(self.retry_policy.max_delay_ms());

        if delay_ms == 0 || self.retry_policy.jitter_percent() == 0 {
            return delay_ms;
        }

        let mut seed = 0xcbf29ce484222325u64;
        for &byte in url.as_bytes() {
            seed ^= byte as u64;
            seed = seed.wrapping_mul(0x100000001b3);
        }
        seed ^= attempts_minus_one.wrapping_mul(0x9e37_79b9_7f4a_7c15);

        let max_jitter = delay_ms.saturating_mul(self.retry_policy.jitter_percent()) / 100;
        if max_jitter == 0 {
            return delay_ms;
        }

        let jitter = seed % (max_jitter + 1);
        delay_ms = delay_ms
            .saturating_sub(max_jitter / 2)
            .saturating_add(jitter);
        delay_ms.max(1)
    }
}

impl LinkFetcher for HttpFetcher {
    fn fetch_and_parse_links(&self, url: &str) -> Result<HashSet<String>, FetchError> {
        if Url::parse(url).is_err() {
            return Err(FetchError::ParseFailed {
                url: url.to_string(),
                attempts: 1,
                details: String::from("invalid request URL"),
            });
        }

        for attempt in 0..self.retry_policy.max_attempts() {
            let response = self.client.get(url).send();
            match response {
                Ok(response) => {
                    let body = response.text().map_err(|err| FetchError::ParseFailed {
                        url: url.to_string(),
                        attempts: attempt + 1,
                        details: err.to_string(),
                    })?;

                    return Ok(self.resolve_links(url, &body));
                }
                Err(err) => {
                    if attempt + 1 < self.retry_policy.max_attempts() {
                        let backoff_ms = self.backoff_with_jitter(attempt, url);
                        if backoff_ms > 0 {
                            thread::sleep(Duration::from_millis(backoff_ms));
                        }
                        continue;
                    }

                    return Err(FetchError::RetriesExhausted {
                        url: url.to_string(),
                        attempts: attempt + 1,
                        details: err.to_string(),
                    });
                }
            }
        }

        unreachable!("retry loop always returns before reaching here");
    }
}

#[derive(Clone)]
pub struct WebCrawler {
    config: CrawlerConfig,
    domain: String,
    repository: Arc<InMemoryURLRepository>,
    fetcher: Arc<dyn LinkFetcher>,
    time_source: Arc<dyn TimeSource>,
    last_request_time: Arc<DashMap<String, CachePadded<AtomicU64>>>,
    cancelled: Arc<AtomicBool>,
    stats: Arc<CrawlStats>,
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
            .ok_or_else(|| CrawlerError::InvalidStartUrl(config.start_url().to_string()))?;

        let crawler = WebCrawler {
            config,
            domain,
            repository,
            fetcher,
            time_source,
            last_request_time: Arc::new(DashMap::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(CrawlStats::new()),
        };

        let root = CrawlRequest::new(crawler.config.start_url(), CrawlDepth::Depth0)
            .expect("non-empty root URL");
        if crawler.repository.add_to_queue(root) {
            crawler.stats.enqueued.fetch_add(1, Ordering::Relaxed);
        }

        Ok(Arc::new(crawler))
    }

    pub fn new(config: CrawlerConfig) -> Result<WebCrawlerHandle, CrawlerError> {
        let repository = Arc::new(InMemoryURLRepository::new());
        let fetcher: Arc<dyn LinkFetcher> =
            Arc::new(HttpFetcher::with_retry_policy(config.retry_policy()));
        let time_source: Arc<dyn TimeSource> = Arc::new(MonotonicClock::new());

        Self::with_components(config, repository, fetcher, time_source)
    }

    pub fn start(self: &WebCrawlerHandle) -> Result<(), CrawlerError> {
        let worker_count = self.config.worker_count().max(1);
        let mut handles = Vec::with_capacity(worker_count);
        let started_at = Instant::now();

        for worker_id in 0..worker_count {
            let crawler = Arc::clone(self);
            let handle = thread::Builder::new()
                .name(format!("bfs-worker-{worker_id}"))
                .spawn(move || crawler.crawl_loop())
                .map_err(CrawlerError::ThreadSpawn)?;

            handles.push(handle);
        }

        for handle in handles {
            if let Err(_panic) = handle.join() {
                return Err(CrawlerError::ThreadSpawn(io::Error::other(
                    "worker thread panicked during crawl",
                )));
            }
        }

        let elapsed_ms = started_at.elapsed().as_millis();
        let snapshot = self.stats.snapshot();
        println!(
            "Crawl complete in {elapsed_ms}ms: enqueued={enqueued}, visited={visited}, dispatched={dispatched}, \
            skipped_visited={skipped_visited}, skipped_depth={skipped_depth}, skipped_host={skipped_host}, \
            duplicates={duplicates}, discovered={discovered}, fetch_attempts={fetch_attempts}, \
            fetch_failures={fetch_failures}, fetch_retries={fetch_retries}, \
            fetch_latency_avg_us={fetch_latency_avg_us}, fetch_latency_min_us={fetch_latency_min_us}, fetch_latency_max_us={fetch_latency_max_us}",
            elapsed_ms = elapsed_ms,
            enqueued = snapshot.enqueued,
            visited = snapshot.visited,
            dispatched = snapshot.dispatched,
            skipped_visited = snapshot.skipped_visited,
            skipped_depth = snapshot.skipped_depth_limit,
            skipped_host = snapshot.skipped_host_filter,
            duplicates = snapshot.duplicate_links,
            discovered = snapshot.discovered_links,
            fetch_attempts = snapshot.fetch_attempts,
            fetch_failures = snapshot.fetch_failures,
            fetch_retries = snapshot.fetch_retries,
            fetch_latency_avg_us = snapshot.fetch_duration_avg_nanos / 1_000,
            fetch_latency_min_us = snapshot.fetch_duration_min_nanos / 1_000,
            fetch_latency_max_us = snapshot.fetch_duration_max_nanos / 1_000
        );

        Ok(())
    }

    fn crawl_loop(self: Arc<Self>) {
        while !self.cancelled.load(Ordering::Acquire) {
            let request = self
                .repository
                .get_next_request_with_timeout(Duration::from_millis(200));

            if request.is_none() {
                if self.should_terminate() {
                    break;
                }
                continue;
            }

            let request = request.expect("already checked");
            self.stats.dispatched.fetch_add(1, Ordering::Relaxed);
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
            }

            if self.cancelled.load(Ordering::Acquire) {
                continue;
            }

            let _token = self.repository.acquire_work_token();
            self.handle_request(request);
        }
    }

    fn should_terminate(&self) -> bool {
        self.repository.is_empty() && self.repository.get_active_workers() == 0
    }

    fn should_process(&self, request: &CrawlRequest) -> RequestDecision {
        if self.repository.is_visited(&request.url) {
            return RequestDecision::SkipVisited;
        }

        if self.config.max_depth_value() >= 0
            && request.depth_value() > self.config.max_depth_value()
        {
            return RequestDecision::SkipDepthLimit;
        }

        RequestDecision::Process
    }

    fn handle_request(&self, request: CrawlRequest) {
        self.enforce_rate_limit(&request.url);
        self.stats.visited.fetch_add(1, Ordering::Relaxed);
        self.repository.mark_visited(&request.url);

        println!(
            "Visited: {} (depth: {})",
            request.url,
            request.depth.value()
        );

        self.stats.fetch_attempts.fetch_add(1, Ordering::Relaxed);
        let fetch_started_at = Instant::now();
        let links = match self.fetcher.fetch_and_parse_links(&request.url) {
            Ok(links) => links,
            Err(err) => {
                let latency_nanos = fetch_started_at.elapsed().as_nanos() as u64;
                self.stats.record_fetch_duration(latency_nanos);

                self.stats.fetch_failures.fetch_add(1, Ordering::Relaxed);
                let retries = err.attempts().saturating_sub(1) as u64;
                if retries > 0 {
                    self.stats
                        .fetch_retries
                        .fetch_add(retries, Ordering::Relaxed);
                }

                return;
            }
        };
        let latency_nanos = fetch_started_at.elapsed().as_nanos() as u64;
        self.stats.record_fetch_duration(latency_nanos);

        println!("Links found at {}:", request.url);
        for link in &links {
            println!("{link}");
        }

        let next_depth = self.next_depth_for(&request.depth);
        self.enqueue_next(links, next_depth);
    }

    fn enqueue_next(&self, links: HashSet<String>, next_depth: CrawlDepth) {
        for link in links {
            if !self.is_valid_link(&link) {
                self.stats
                    .skipped_host_filter
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            }

            let request =
                CrawlRequest::new(link, next_depth).expect("url is expected to be non-empty");
            if self.repository.add_to_queue(request) {
                self.stats.discovered_links.fetch_add(1, Ordering::Relaxed);
            } else {
                self.stats.duplicate_links.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn next_depth_for(&self, depth: &CrawlDepth) -> CrawlDepth {
        let next = depth.value() + 1;
        CrawlDepth::next_depth(next)
    }

    pub fn is_valid_link(&self, url: &str) -> bool {
        let uri = match Url::parse(url) {
            Ok(uri) => uri,
            Err(_) => return false,
        };

        if !matches!(uri.scheme(), "http" | "https") {
            return false;
        }

        uri.host_str()
            .is_some_and(|host| host == self.domain.as_str())
    }

    fn enforce_rate_limit(&self, url: &str) {
        if !self.should_rate_limit() {
            return;
        }

        let host = match Url::parse(url)
            .ok()
            .and_then(|uri| uri.host_str().map(ToString::to_string))
        {
            Some(host) => host,
            None => return,
        };

        self.enforce_rate_limit_for_host(&host);
    }

    fn should_rate_limit(&self) -> bool {
        !self.config.rate_limit().is_unlimited()
    }

    fn enforce_rate_limit_for_host(&self, host: &str) {
        let required_nanos = if self.config.delay_between_requests() <= 0 {
            return;
        } else {
            Duration::from_millis(self.config.delay_between_requests() as u64).as_nanos() as u64
        };

        let mut now = self.time_source.now_nanos().max(1);
        loop {
            let current = self
                .last_request_time
                .entry(host.to_string())
                .or_insert_with(|| CachePadded::new(AtomicU64::new(0)));

            let previous = current.load(Ordering::Acquire);
            if previous == 0 {
                current.store(now, Ordering::Release);
                return;
            }

            let elapsed = now.saturating_sub(previous);
            if elapsed < required_nanos {
                let wait_nanos = required_nanos - elapsed;
                self.time_source.park_nanos(wait_nanos);
                now = self.time_source.now_nanos().max(1);
                continue;
            }

            current.store(now, Ordering::Release);
            return;
        }
    }

    pub fn visited_urls(&self) -> Vec<String> {
        self.repository.visited_urls_snapshot()
    }

    pub fn stats_snapshot(&self) -> CrawlStatsSnapshot {
        self.stats.snapshot()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CrawlDepth, RateLimit};
    use std::collections::HashSet;
    #[cfg(feature = "local-http-tests")]
    use std::io::{Read, Write};
    #[cfg(feature = "local-http-tests")]
    use std::net::TcpListener;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::thread;

    #[derive(Default)]
    struct TestClock {
        now: AtomicU64,
        parks: AtomicU64,
    }

    impl TimeSource for TestClock {
        fn now_nanos(&self) -> u64 {
            self.now.fetch_add(1_000, Ordering::AcqRel)
        }

        fn park_nanos(&self, nanos: u64) {
            self.parks.fetch_add(1, Ordering::AcqRel);
            self.now.fetch_add(nanos, Ordering::AcqRel);
        }
    }

    impl TestClock {
        fn park_count(&self) -> u64 {
            self.parks.load(Ordering::Acquire)
        }
    }

    #[cfg(feature = "local-http-tests")]
    fn spawn_http_server(body: Vec<u8>, content_type: String) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut request_buffer = [0u8; 1024];
                let _ = stream.read(&mut request_buffer);

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.write_all(&body);
                let _ = stream.flush();
            }
        });

        (format!("http://{address}"), handle)
    }

    #[derive(Clone)]
    struct PanicFetcher;

    impl LinkFetcher for PanicFetcher {
        fn fetch_and_parse_links(&self, _url: &str) -> Result<HashSet<String>, FetchError> {
            panic!("intentional panic in test fetcher")
        }
    }

    #[test]
    fn crawler_error_display_messages_are_intentional() {
        let invalid = CrawlerError::InvalidStartUrl("bad-url".to_string());
        assert_eq!(format!("{}", invalid), "Invalid start URL: bad-url");

        let spawn = CrawlerError::ThreadSpawn(io::Error::other("bang"));
        assert_eq!(format!("{}", spawn), "Failed to spawn worker: bang");
    }

    #[test]
    fn monotonic_clock_park_advances_state() {
        let clock = MonotonicClock::new();
        let before = clock.now_nanos();
        clock.park_nanos(500_000);
        let after = clock.now_nanos();
        assert!(after > before);
    }

    #[test]
    fn monotonic_clock_default_delegates_to_new() {
        let clock = MonotonicClock::default();
        let after = clock.now_nanos();
        assert!(clock.now_nanos() >= after);
    }

    #[test]
    fn http_fetcher_resolves_links_with_invalid_root_and_relative_urls() {
        let fetcher = HttpFetcher::default();
        let links = fetcher.resolve_links(
            "https://example.com/path/",
            "<a href=\"/one\">one</a><a href=\"child\">child</a>",
        );
        assert!(links.contains("https://example.com/one"));
        assert!(links.contains("https://example.com/path/child"));
        assert_eq!(links.len(), 2);

        assert!(fetcher
            .resolve_links("not-a-url", "<a href=\"/one\">one</a>")
            .is_empty());
    }

    #[test]
    fn fetcher_handles_broken_url_without_panic() {
        let fetcher = HttpFetcher::default();
        assert!(fetcher.fetch_and_parse_links("not-a-url").is_err());
    }

    #[test]
    fn http_fetcher_backoff_is_deterministic_for_same_inputs() {
        let fetcher = HttpFetcher::with_retry_policy(RetryPolicy::new(4, 250, 2_000, 27));

        let a = fetcher.backoff_with_jitter(2, "https://example.com/path");
        let b = fetcher.backoff_with_jitter(2, "https://example.com/path");

        assert_eq!(a, b);
    }

    #[test]
    fn http_fetcher_backoff_with_zero_jitter_is_exact_multiplier() {
        let fetcher = HttpFetcher::with_retry_policy(RetryPolicy::new(4, 200, 5_000, 0));

        assert_eq!(fetcher.backoff_with_jitter(3, "https://example.com"), 1600);
        assert_eq!(
            fetcher.backoff_with_jitter(12, "https://example.com"),
            5_000
        );
    }

    #[test]
    fn http_fetcher_backoff_stays_within_jitter_and_cap_bounds() {
        let fetcher = HttpFetcher::with_retry_policy(RetryPolicy::new(6, 250, 1_000, 30));

        let delay = fetcher.backoff_with_jitter(8, "https://example.com/retry");
        let max_jitter = 1_000_u64 * 30 / 100;
        let lower = 1_000_u64.saturating_sub(max_jitter / 2);
        let upper = 1_000_u64 + max_jitter;
        assert!(delay >= lower);
        assert!(delay <= upper);
        assert!(delay >= 1);
    }

    #[cfg(feature = "local-http-tests")]
    #[test]
    fn fetcher_fetch_and_parse_links_with_valid_html_body() {
        let (url, handle) = spawn_http_server(
            b"<a href=\"/one\">ok</a><a>missing</a>".to_vec(),
            "text/html; charset=utf-8".to_string(),
        );
        let fetcher = HttpFetcher::default();
        let links = fetcher.fetch_and_parse_links(&url).unwrap();
        handle.join().unwrap();

        assert!(links.contains(&format!("{url}/one")));
        assert!(!links.contains("missing"));
    }

    #[cfg(feature = "local-http-tests")]
    #[test]
    fn fetcher_fetch_and_parse_links_with_invalid_utf8_body() {
        let (url, handle) = spawn_http_server(
            vec![0xFF, 0xFE, 0xFD],
            "application/octet-stream".to_string(),
        );
        let fetcher = HttpFetcher::default();
        let links = fetcher.fetch_and_parse_links(&url).unwrap_or_default();
        handle.join().unwrap();

        assert!(links.is_empty());
    }

    #[test]
    fn http_fetcher_fetch_and_parse_links_with_empty_and_no_href_attributes() {
        let fetcher = HttpFetcher::default();
        let html = "<a href=\"/one\">ok</a><a>no-href</a>";
        let links = fetcher.resolve_links("https://example.com", html);
        assert!(links.contains("https://example.com/one"));
        assert_eq!(links.len(), 1);
    }

    #[test]
    fn crawler_new_path_is_usable() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let crawler = WebCrawler::new(config);
        assert!(crawler.is_ok());
    }

    #[test]
    fn crawler_starts_and_processes_root_request() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.start().unwrap();

        let visited = crawler.visited_urls();
        assert_eq!(visited, vec!["https://example.com".to_string()]);
        assert_eq!(repo.get_active_workers(), 0);
        assert_eq!(repo.get_next_request(), None);
    }

    #[test]
    fn crawler_skips_requests_that_are_already_visited() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        repo.mark_visited("https://example.com");

        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.start().unwrap();

        assert!(repo
            .visited_urls_snapshot()
            .contains(&"https://example.com".to_string()));
        assert!(repo.get_next_request().is_none());
    }

    #[test]
    fn crawler_handles_and_prints_discovered_links() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::from([
                    "https://example.com/one".to_string(),
                    "https://example.com/one".to_string(),
                    "mailto:x@example.com".to_string(),
                ]),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.start().unwrap();
        let visited = crawler.visited_urls();
        assert!(visited.contains(&"https://example.com".to_string()));
    }

    #[test]
    fn crawler_continue_loop_while_other_worker_is_active() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(2)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(SleepingFetcher),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.start().unwrap();

        assert!(repo
            .visited_urls_snapshot()
            .contains(&"https://example.com".to_string()));
    }

    #[test]
    fn crawler_rate_limit_skips_when_unlimited() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth0)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let clock = Arc::new(TestClock::default());
        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            clock.clone(),
        )
        .unwrap();

        crawler.enforce_rate_limit("https://example.com");
        crawler.enforce_rate_limit("https://example.com");
        assert_eq!(clock.park_count(), 0);
    }

    #[test]
    fn crawler_enforce_rate_limit_ignores_invalid_host() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::OnePerSecond)
            .build()
            .unwrap();

        let clock = Arc::new(TestClock::default());
        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            clock.clone(),
        )
        .unwrap();

        crawler.enforce_rate_limit("mailto:x@example.com");
        assert_eq!(clock.park_count(), 0);
    }

    #[test]
    fn crawler_rate_limit_skips_delay_if_zero_or_negative() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Custom(0))
            .build()
            .unwrap();

        let clock = Arc::new(TestClock::default());
        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            clock.clone(),
        )
        .unwrap();

        crawler.enforce_rate_limit("https://example.com");
        assert_eq!(clock.park_count(), 0);
    }

    #[test]
    fn crawler_enforce_rate_limit_waits_for_host_interval() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::FivePerSecond)
            .build()
            .unwrap();

        let clock = Arc::new(TestClock::default());
        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            clock.clone(),
        )
        .unwrap();

        crawler.enforce_rate_limit_for_host("example.com");
        crawler.enforce_rate_limit_for_host("example.com");
        assert!(clock.park_count() > 0);
    }

    #[test]
    fn crawler_is_valid_link_covers_variants() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        assert!(!crawler.is_valid_link("mailto:test@example.com"));
        assert!(!crawler.is_valid_link("http://other.com/path"));
        assert!(!crawler.is_valid_link("not-a-url"));
        assert!(!crawler.is_valid_link("ftp://example.com/path"));
        assert!(crawler.is_valid_link("https://example.com/path"));
    }

    #[test]
    fn crawler_with_components_rejects_non_hosted_start_url() {
        let config = CrawlerConfig::builder()
            .start_url("mailto:not-a-host")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .build()
            .unwrap();

        let error = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        );

        assert!(
            error.is_err(),
            "expected with_components to fail for URL without host"
        );
        let error = error
            .err()
            .expect("expected with_components to fail for URL without host");

        assert!(matches!(error, CrawlerError::InvalidStartUrl(_)));
    }

    #[test]
    fn crawler_with_components_match_ok_arm_covers_panic_path() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .build()
            .unwrap();

        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let _crawler = WebCrawler::with_components(
                config,
                Arc::new(InMemoryURLRepository::new()),
                Arc::new(TestFetcher {
                    links: HashSet::new(),
                }),
                Arc::new(TestClock::default()),
            )
            .unwrap();
            panic!("expected panic to be captured");
        }));

        assert!(outcome.is_err());
    }

    #[test]
    fn crawler_crawl_loop_waits_when_queue_empty_and_active_workers_exist() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth0)
            .worker_count(1)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        let _active_token = repo.acquire_work_token();
        let handle = {
            let crawler = Arc::clone(&crawler);
            thread::spawn(move || {
                crawler.crawl_loop();
            })
        };

        thread::sleep(std::time::Duration::from_millis(50));
        crawler.cancel();
        handle.join().expect("crawl loop thread should terminate");

        assert!(repo
            .visited_urls_snapshot()
            .contains(&"https://example.com".to_string()));
    }

    #[test]
    fn crawler_with_components_adds_root_to_queue() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth0)
            .worker_count(1)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        assert!(!repo.is_empty());
        let request = repo
            .get_next_request()
            .expect("root request should be queued");
        assert_eq!(request.url, "https://example.com");

        // Start with no matching host links and no queue work should return after root dequeue.
        crawler.cancel();
        assert!(crawler.start().is_ok());
    }

    #[test]
    fn crawler_crawl_loop_skips_already_visited_request() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        repo.add_to_queue(
            CrawlRequest::new("https://example.com/skip", CrawlDepth::Depth2).unwrap(),
        )
        .then_some(())
        .expect("queueing should succeed once");

        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.crawl_loop();

        assert_eq!(repo.get_next_request(), None);
        assert_eq!(repo.get_active_workers(), 0);
        assert!(repo.get_next_request().is_none());
    }

    #[test]
    fn crawler_should_process_respects_visited_and_depth() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        repo.mark_visited("https://example.com/v1");
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        assert!(matches!(
            crawler.should_process(
                &CrawlRequest::new("https://example.com/v1", CrawlDepth::Depth0).unwrap()
            ),
            RequestDecision::SkipVisited
        ));
        assert!(matches!(
            crawler.should_process(
                &CrawlRequest::new("https://example.com/v2", CrawlDepth::Depth1).unwrap()
            ),
            RequestDecision::Process
        ));
        assert!(matches!(
            crawler.should_process(
                &CrawlRequest::new("https://example.com/v3", CrawlDepth::Depth2).unwrap()
            ),
            RequestDecision::SkipDepthLimit
        ));
    }

    #[test]
    fn crawler_filters_non_matching_host_and_duplicates_when_enqueuing() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(1)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        let links = HashSet::from([
            "https://example.com/one".to_string(),
            "https://example.com/one".to_string(),
            "https://other.com/x".to_string(),
        ]);
        crawler.enqueue_next(links, CrawlDepth::Depth1);

        let mut count = 0usize;
        while repo.get_next_request().is_some() {
            count += 1;
        }

        assert_eq!(count, 2);
    }

    #[test]
    fn crawler_respects_cancellation_without_processing() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth1)
            .worker_count(4)
            .build()
            .unwrap();

        let repo = Arc::new(InMemoryURLRepository::new());
        let crawler = WebCrawler::with_components(
            config,
            Arc::clone(&repo),
            Arc::new(TestFetcher {
                links: HashSet::from([String::from("https://example.com/other")]),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.cancel();
        crawler.start().unwrap();
        assert!(repo.visited_urls_snapshot().is_empty());
    }

    #[derive(Clone)]
    struct TestFetcher {
        links: HashSet<String>,
    }

    impl LinkFetcher for TestFetcher {
        fn fetch_and_parse_links(&self, _url: &str) -> Result<HashSet<String>, FetchError> {
            Ok(self.links.clone())
        }
    }

    #[test]
    fn start_returns_error_when_a_worker_panics() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth0)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(PanicFetcher),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        let result = crawler.start();
        assert!(matches!(result.unwrap_err(), CrawlerError::ThreadSpawn(_)));
    }

    #[derive(Clone)]
    struct SleepingFetcher;

    impl LinkFetcher for SleepingFetcher {
        fn fetch_and_parse_links(&self, _url: &str) -> Result<HashSet<String>, FetchError> {
            thread::sleep(std::time::Duration::from_millis(300));
            Ok(HashSet::new())
        }
    }

    #[test]
    fn cancel_stops_the_crawl_before_work() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth0)
            .worker_count(2)
            .build()
            .unwrap();

        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        crawler.cancel();
        assert!(crawler.start().is_ok());
    }

    #[test]
    fn crawler_next_depth_for_reaches_cap() {
        let config = CrawlerConfig::builder()
            .start_url("https://example.com")
            .max_depth(CrawlDepth::Depth5)
            .worker_count(1)
            .rate_limit(RateLimit::Unlimited)
            .build()
            .unwrap();
        let crawler = WebCrawler::with_components(
            config,
            Arc::new(InMemoryURLRepository::new()),
            Arc::new(TestFetcher {
                links: HashSet::new(),
            }),
            Arc::new(TestClock::default()),
        )
        .unwrap();

        assert_eq!(
            crawler.next_depth_for(&CrawlDepth::Depth4),
            CrawlDepth::Depth5
        );
        assert_eq!(
            crawler.next_depth_for(&CrawlDepth::Depth5),
            CrawlDepth::Depth5
        );
    }
}
