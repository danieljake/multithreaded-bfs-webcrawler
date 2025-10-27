use async_trait::async_trait;
use bfs_webcrawler::{
    CrawlDepth, CrawlerConfig, FetchError, FetchOutput, InMemoryURLRepository, LinkFetcher,
    RateLimit, TimeSource, WebCrawler, WebCrawlerHandle,
};
use std::collections::{HashMap, HashSet};
use std::panic;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

struct FakeClock {
    now: AtomicU64,
    parks: AtomicU64,
}

impl FakeClock {
    fn new() -> Self {
        Self {
            now: AtomicU64::new(0),
            parks: AtomicU64::new(0),
        }
    }

    fn park_count(&self) -> u64 {
        self.parks.load(Ordering::Acquire)
    }

    fn now_nanos_snapshot(&self) -> u64 {
        self.now.load(Ordering::Acquire)
    }
}

impl TimeSource for FakeClock {
    fn now_nanos(&self) -> u64 {
        self.now.fetch_add(1, Ordering::AcqRel)
    }

    fn park_nanos(&self, nanos: u64) {
        self.parks.fetch_add(1, Ordering::AcqRel);
        self.now.fetch_add(nanos, Ordering::AcqRel);
    }
}

#[derive(Clone)]
struct GraphFetcher {
    graph: HashMap<String, HashSet<String>>,
}

#[async_trait]
impl LinkFetcher for GraphFetcher {
    async fn fetch_and_parse_links(&self, url: &str) -> Result<FetchOutput, FetchError> {
        Ok(FetchOutput {
            links: self.graph.get(url).cloned().unwrap_or_default(),
            attempts: 1,
        })
    }
}

#[derive(Clone)]
struct FailingFetcher;

#[async_trait]
impl LinkFetcher for FailingFetcher {
    async fn fetch_and_parse_links(&self, _url: &str) -> Result<FetchOutput, FetchError> {
        Err(FetchError::RetriesExhausted {
            url: String::from("https://example.com"),
            attempts: 3,
            details: String::from("synthetic failure"),
        })
    }
}

#[derive(Clone)]
struct SleepingSuccessFetcher;

#[async_trait]
impl LinkFetcher for SleepingSuccessFetcher {
    async fn fetch_and_parse_links(&self, _url: &str) -> Result<FetchOutput, FetchError> {
        std::thread::sleep(Duration::from_millis(1));
        Ok(FetchOutput {
            links: HashSet::new(),
            attempts: 1,
        })
    }
}

#[test]
fn crawler_filters_links_to_exact_domain() {
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .max_depth(CrawlDepth::Depth1)
        .worker_count(1)
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    let crawler: WebCrawlerHandle = WebCrawler::with_components(
        config,
        Arc::new(InMemoryURLRepository::new()),
        Arc::new(GraphFetcher {
            graph: HashMap::new(),
        }),
        Arc::new(FakeClock::new()),
    )
    .unwrap();

    assert!(crawler.is_valid_link("https://example.com/path"));
    assert!(!crawler.is_valid_link("https://blog.example.com/path"));
    assert!(!crawler.is_valid_link("https://example.com.malicious"));
    assert!(!crawler.is_valid_link("invalid-url"));
}

#[test]
fn crawler_records_fetch_latency_metrics_for_successful_fetches(
) -> Result<(), Box<dyn std::error::Error>> {
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .max_depth(CrawlDepth::Depth0)
        .worker_count(1)
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    let crawler = WebCrawler::with_components(
        config,
        std::sync::Arc::new(InMemoryURLRepository::new()),
        std::sync::Arc::new(SleepingSuccessFetcher),
        std::sync::Arc::new(FakeClock::new()),
    )?;

    crawler.start()?;
    let stats = crawler.stats_snapshot();

    assert_eq!(stats.fetch_failures, 0);
    assert_eq!(stats.fetch_attempts, 1);
    assert_eq!(stats.fetch_duration_samples, 1);
    assert!(stats.fetch_duration_max_nanos >= stats.fetch_duration_min_nanos);
    assert_eq!(
        stats.fetch_duration_avg_nanos,
        stats.fetch_duration_sum_nanos / stats.fetch_duration_samples
    );

    Ok(())
}

#[test]
fn crawler_respects_depth_and_dedupes_concurrent_graph() -> Result<(), Box<dyn std::error::Error>> {
    let root = "https://example.test/root".to_string();
    let a = "https://example.test/a".to_string();
    let b = "https://example.test/b".to_string();

    let mut graph = HashMap::new();
    graph.insert(root.clone(), HashSet::from([a.clone(), b.clone()]));
    graph.insert(a.clone(), HashSet::from([b.clone()]));
    graph.insert(b.clone(), HashSet::from([a.clone()]));

    let config = CrawlerConfig::builder()
        .start_url(&root)
        .max_depth(CrawlDepth::Depth2)
        .worker_count(4)
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    let crawler = WebCrawler::with_components(
        config,
        Arc::new(InMemoryURLRepository::new()),
        Arc::new(GraphFetcher { graph }),
        Arc::new(FakeClock::new()),
    )
    .unwrap();

    crawler.start()?;

    let visited = crawler.visited_urls();
    assert_eq!(visited.iter().filter(|url| *url == &root).count(), 1);
    assert_eq!(visited.iter().filter(|url| *url == &a).count(), 1);
    assert_eq!(visited.iter().filter(|url| *url == &b).count(), 1);

    Ok(())
}

#[test]
fn crawler_rate_limit_with_fake_clock_uses_one_wait_per_host(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = "http://rate.test/root".to_string();
    let next = "http://rate.test/next".to_string();

    let mut graph = HashMap::new();
    graph.insert(root.clone(), HashSet::from([next.clone()]));

    let config = CrawlerConfig::builder()
        .start_url(&root)
        .max_depth(CrawlDepth::Depth1)
        .worker_count(1)
        .rate_limit(RateLimit::TwoPerSecond)
        .build()
        .unwrap();

    let clock = Arc::new(FakeClock::new());
    let crawler = WebCrawler::with_components(
        config,
        Arc::new(InMemoryURLRepository::new()),
        Arc::new(GraphFetcher { graph }),
        clock.clone(),
    )
    .unwrap();

    crawler.start()?;

    assert_eq!(
        clock.park_count(),
        1,
        "should park exactly once between two same-host requests"
    );
    let observed = clock.now_nanos_snapshot();
    let required = (RateLimit::TwoPerSecond.delay_millis() as u64) * 1_000_000;
    assert!(observed >= required);

    Ok(())
}

#[test]
fn crawler_records_fetch_failures_and_retries_in_metrics() -> Result<(), Box<dyn std::error::Error>>
{
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .max_depth(CrawlDepth::Depth0)
        .worker_count(1)
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    let crawler = WebCrawler::with_components(
        config,
        std::sync::Arc::new(InMemoryURLRepository::new()),
        std::sync::Arc::new(FailingFetcher),
        std::sync::Arc::new(FakeClock::new()),
    )?;

    crawler.start()?;
    let stats = crawler.stats_snapshot();

    assert_eq!(stats.visited, 1);
    assert_eq!(stats.fetch_failures, 1);
    assert_eq!(stats.fetch_retries, 2);
    assert_eq!(stats.fetch_attempts, 3);

    Ok(())
}

#[cfg(feature = "local-http-tests")]
#[test]
fn crawler_runs_end_to_end_with_local_http_server() -> Result<(), Box<dyn std::error::Error>> {
    use httpmock::Method::GET;
    use httpmock::MockServer;

    let server = match panic::catch_unwind(std::panic::AssertUnwindSafe(MockServer::start)) {
        Ok(server) => server,
        Err(_) => {
            println!(
                "skipping local http integration test: unable to bind a local test listener in this environment"
            );
            return Ok(());
        }
    };
    let root = server.url("/");
    let a = server.url("/a");
    let b = server.url("/b");
    let c = server.url("/c");

    let root_mock = server.mock(|when, then| {
        when.method(GET).path("/");
        then.status(200).body(
            "<html><body><a href=\"/a\">a</a><a href=\"/b\">b</a><a href=\"/c\">c</a><a href=\"https://sub.example.com/other\">x</a></body></html>",
        );
    });

    let a_mock = server.mock(|when, then| {
        when.method(GET).path("/a");
        then.status(200)
            .body("<html><body><a href=\"/c\">c</a></body></html>");
    });

    let b_mock = server.mock(|when, then| {
        when.method(GET).path("/b");
        then.status(200).body("<html><body></body></html>");
    });

    let c_mock = server.mock(|when, then| {
        when.method(GET).path("/c");
        then.status(200).body("<html><body></body></html>");
    });

    let config = CrawlerConfig::builder()
        .start_url(root.clone())
        .max_depth(CrawlDepth::Depth1)
        .worker_count(4)
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    let crawler = WebCrawler::new(config)?;
    crawler.start()?;

    let visited = crawler.visited_urls();
    assert!(visited.iter().any(|url| url == &root));
    assert!(visited.iter().any(|url| url == &a));
    assert!(visited.iter().any(|url| url == &b));
    assert!(
        visited.iter().any(|url| url == &c),
        "depth limit allows same-level child links"
    );
    assert!(visited
        .iter()
        .all(|url| url.starts_with(&server.base_url())));

    root_mock.assert();
    a_mock.assert();
    b_mock.assert();
    c_mock.assert();

    Ok(())
}
