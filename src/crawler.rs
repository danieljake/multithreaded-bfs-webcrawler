use crate::{CrawlerConfig, CrawlDepth, CrawlRequest, InMemoryURLRepository};
use crossbeam_utils::CachePadded;
use dashmap::DashMap;
use reqwest::blocking::Client;
use scraper::{Html, Selector};
use std::collections::HashSet;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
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
    fn fetch_and_parse_links(&self, url: &str) -> HashSet<String>;
}

#[derive(Clone)]
pub struct HttpFetcher {
    client: Client,
}

impl Default for HttpFetcher {
    fn default() -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(15))
                .user_agent("bfs-webcrawler-rs/0.1 (+https://github.com)")
                .build()
                .expect("failed to build reqwest client"),
        }
    }
}

impl HttpFetcher {
    fn resolve_links(&self, base_url: &str, body: &str) -> HashSet<String> {
        static ANCHOR_SELECTOR: once_cell::sync::Lazy<Selector> = once_cell::sync::Lazy::new(|| {
            Selector::parse("a[href]").expect("selector is valid")
        });

        let mut links = HashSet::new();
        let root = match Url::parse(base_url) {
            Ok(root) => root,
            Err(_) => return links,
        };
        let parsed_document = Html::parse_document(body);

        for anchor in parsed_document.select(&ANCHOR_SELECTOR) {
            let href = match anchor.value().attr("href") {
                Some(link) => link,
                None => continue,
            };

            if let Ok(abs) = root.join(href) {
                links.insert(abs.to_string());
            }
        }

        links
    }
}

impl LinkFetcher for HttpFetcher {
    fn fetch_and_parse_links(&self, url: &str) -> HashSet<String> {
        let response = match self.client.get(url).send() {
            Ok(resp) => match resp.text() {
                Ok(body) => self.resolve_links(url, &body),
                Err(_) => HashSet::new(),
            },
            Err(_) => HashSet::new(),
        };

        response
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
        };

        let root = CrawlRequest::new(crawler.config.start_url(), CrawlDepth::Depth0)
            .expect("non-empty root URL");
        crawler.repository.add_to_queue(root);

        Ok(Arc::new(crawler))
    }

    pub fn new(config: CrawlerConfig) -> Result<WebCrawlerHandle, CrawlerError> {
        let repository = Arc::new(InMemoryURLRepository::new());
        let fetcher: Arc<dyn LinkFetcher> = Arc::new(HttpFetcher::default());
        let time_source: Arc<dyn TimeSource> = Arc::new(MonotonicClock::new());

        Self::with_components(config, repository, fetcher, time_source)
    }

    pub fn start(self: &WebCrawlerHandle) -> Result<(), CrawlerError> {
        let worker_count = self.config.worker_count().max(1);
        let mut handles = Vec::with_capacity(worker_count);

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
            if !self.should_process(&request) {
                continue;
            }

            let _token = self.repository.acquire_work_token();
            self.handle_request(request);
        }
    }

    fn should_terminate(&self) -> bool {
        self.repository.is_empty() && self.repository.get_active_workers() == 0
    }

    fn should_process(&self, request: &CrawlRequest) -> bool {
        if self.repository.is_visited(&request.url) {
            return false;
        }

        self.config.max_depth_value() < 0 || request.depth_value() <= self.config.max_depth_value()
    }

    fn handle_request(&self, request: CrawlRequest) {
        self.enforce_rate_limit(&request.url);
        self.repository.mark_visited(&request.url);

        println!("Visited: {} (depth: {})", request.url, request.depth.value());

        let links = self.fetcher.fetch_and_parse_links(&request.url);
        println!("Links found at {}:", request.url);
        for link in &links {
            println!("{link}");
        }

        let next_depth = self.next_depth_for(&request.depth);
        self.enqueue_next(links, next_depth);
    }

    fn enqueue_next(&self, links: HashSet<String>, next_depth: CrawlDepth) {
        links
            .into_iter()
            .filter(|link| self.is_valid_link(link))
            .for_each(|link| {
                let request = CrawlRequest::new(link, next_depth)
                    .expect("url is expected to be non-empty");
                self.repository.add_to_queue(request);
            });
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

        uri.host_str().is_some_and(|host| host == self.domain.as_str())
    }

    fn enforce_rate_limit(&self, url: &str) {
        if !self.should_rate_limit() {
            return;
        }

        let host = match Url::parse(url).ok().and_then(|uri| uri.host_str().map(ToString::to_string)) {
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
            Duration::from_millis(self.config.delay_between_requests() as u64)
                .as_nanos() as u64
        };

        loop {
            let current = self
                .last_request_time
                .entry(host.to_string())
                .or_insert_with(|| CachePadded::new(AtomicU64::new(0)));

            let previous = current.load(Ordering::Acquire);
            let now = self.time_source.now_nanos();

            if previous == 0 {
                if current.compare_exchange(previous, now.max(1), Ordering::AcqRel, Ordering::Acquire).is_ok() {
                    return;
                }
                continue;
            }

            let elapsed = now.saturating_sub(previous);
            if elapsed >= required_nanos {
                if current.compare_exchange(previous, now.max(1), Ordering::AcqRel, Ordering::Acquire).is_ok() {
                    return;
                }
                continue;
            }

            let wait_nanos = required_nanos - elapsed;
            self.time_source.park_nanos(wait_nanos);
        }
    }

    pub fn visited_urls(&self) -> Vec<String> {
        self.repository.visited_urls_snapshot()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }
}
