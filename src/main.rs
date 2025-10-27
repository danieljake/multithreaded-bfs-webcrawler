use bfs_webcrawler::{
    CrawlDepth, CrawlerConfig, CrawlerError, RateLimit, RetryPolicy, WebCrawler, WebCrawlerHandle,
};
use clap::Parser;
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(name = "bfs-webcrawler")]
#[command(about = "Concurrent breadth-first webcrawler with per-host rate limiting")]
struct Cli {
    /// Seed URL to start crawling from.
    start_url: String,

    /// Maximum crawl depth. -1 means unlimited.
    #[arg(short = 'd', long, default_value = "-1")]
    depth: i32,

    /// Worker count for the crawl pool.
    #[arg(short = 'w', long, default_value_t = num_cpus::get())]
    worker_count: usize,

    /// Per-host delay between requests in milliseconds. <= 0 disables rate limiting.
    #[arg(short = 'l', long = "rate-delay-ms", default_value = "1000")]
    rate_delay_ms: i64,

    /// Number of retries after a failed request.
    #[arg(long, default_value = "2")]
    max_retries: usize,

    /// Initial retry backoff in milliseconds.
    #[arg(long = "retry-base-delay-ms", default_value = "250")]
    retry_base_delay_ms: u64,

    /// Maximum retry backoff in milliseconds.
    #[arg(long = "retry-max-delay-ms", default_value = "2000")]
    retry_max_delay_ms: u64,

    /// Retry jitter percentage (0..100).
    #[arg(long = "retry-jitter-percent", default_value = "20")]
    retry_jitter_percent: u64,

    /// Write final crawl metrics as JSON to this path ("-" prints to stdout).
    #[arg(long = "metrics-json")]
    metrics_json: Option<PathBuf>,
}

#[cfg(not(test))]
fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    std::process::exit(run_with_args(&args));
}

fn run_with_args(args: &[String]) -> i32 {
    run_with_args_and_factory(args, WebCrawler::new)
}

fn run_with_args_and_factory(
    args: &[String],
    make_crawler: impl FnOnce(CrawlerConfig) -> Result<WebCrawlerHandle, CrawlerError>,
) -> i32 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(err) => {
            eprintln!("{err}");
            return 2;
        }
    };

    let max_depth = match CrawlDepth::from_value(cli.depth) {
        Ok(depth) => depth,
        Err(error) => {
            eprintln!("Invalid depth {}: {}", cli.depth, error);
            return 2;
        }
    };

    let rate_limit = if cli.rate_delay_ms <= 0 {
        RateLimit::Unlimited
    } else {
        RateLimit::from_delay_millis(cli.rate_delay_ms)
    };

    let start_url = cli.start_url;
    let metrics_output = cli.metrics_json;
    let started_at = Instant::now();
    let config = match CrawlerConfig::builder()
        .start_url(start_url.as_str())
        .max_depth(max_depth)
        .worker_count(cli.worker_count)
        .rate_limit(rate_limit)
        .retry_policy(RetryPolicy::new(
            cli.max_retries,
            cli.retry_base_delay_ms,
            cli.retry_max_delay_ms,
            cli.retry_jitter_percent,
        ))
        .build()
    {
        Ok(config) => config,
        Err(err) => {
            eprintln!("Invalid configuration: {err}");
            return 2;
        }
    };

    let crawler = match make_crawler(config) {
        Ok(crawler) => crawler,
        Err(err) => {
            eprintln!("Crawler initialization failed: {err}");
            return 1;
        }
    };

    if let Err(err) = crawler.start() {
        eprintln!("Crawler failed: {err}");
        return 1;
    }

    if let Some(metrics_path) = metrics_output {
        let elapsed_ms = started_at.elapsed().as_millis() as u64;
        let snapshot = crawler.stats_snapshot();
        let payload = serde_json::json!({
            "status": "complete",
            "start_url": start_url,
            "elapsed_ms": elapsed_ms,
            "stats": serde_json::to_value(snapshot).unwrap_or_default(),
        });

        if metrics_path.as_os_str() == "-" {
            println!("{payload}");
            return 0;
        }

        if let Err(err) = File::create(&metrics_path)
            .and_then(|mut output| output.write_all(payload.to_string().as_bytes()))
        {
            eprintln!("Failed to write metrics JSON '{metrics_path:?}': {err}");
            return 1;
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bfs_webcrawler::{FetchOutput, InMemoryURLRepository, LinkFetcher, TimeSource};
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Clone)]
    struct FailingFetcher;

    #[derive(Clone)]
    struct EmptyFetcher;

    #[derive(Clone)]
    struct NoopClock;

    #[async_trait]
    #[async_trait]
    impl LinkFetcher for FailingFetcher {
        async fn fetch_and_parse_links(
            &self,
            _url: &str,
        ) -> Result<FetchOutput, bfs_webcrawler::FetchError> {
            Err(bfs_webcrawler::FetchError::RetriesExhausted {
                url: String::from("https://example.com"),
                attempts: 1,
                details: String::from("simulated failure"),
            })
        }
    }

    #[async_trait]
    impl LinkFetcher for EmptyFetcher {
        async fn fetch_and_parse_links(
            &self,
            _url: &str,
        ) -> Result<FetchOutput, bfs_webcrawler::FetchError> {
            Ok(FetchOutput {
                links: HashSet::new(),
                attempts: 1,
            })
        }
    }

    impl TimeSource for NoopClock {
        fn now_nanos(&self) -> u64 {
            0
        }

        fn park_nanos(&self, _nanos: u64) {}
    }

    #[test]
    fn noop_clock_exposes_trait_contract() {
        let clock = NoopClock;
        assert_eq!(clock.now_nanos(), 0);
        clock.park_nanos(7);
    }

    #[test]
    fn run_returns_depth_error_for_invalid_depth() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "9999".to_string(),
        ];
        assert_eq!(run_with_args(&args), 2);
    }

    #[test]
    fn run_returns_parse_error_for_invalid_cli_arg() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "not-an-integer".to_string(),
        ];
        assert_eq!(run_with_args(&args), 2);
    }

    #[test]
    fn run_returns_runtime_error_for_invalid_start_url() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "mailto:not-a-host".to_string(),
        ];
        assert_eq!(run_with_args(&args), 1);
    }

    #[test]
    fn run_returns_error_for_empty_start_url() {
        let args = vec!["bfs-webcrawler".to_string(), "".to_string()];
        assert_eq!(run_with_args(&args), 2);
    }

    #[test]
    fn run_returns_success_when_worker_fetch_fails() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "0".to_string(),
            "--rate-delay-ms".to_string(),
            "0".to_string(),
            "--worker-count".to_string(),
            "1".to_string(),
        ];

        let code = run_with_args_and_factory(&args, |config| {
            WebCrawler::with_components(
                config,
                Arc::new(InMemoryURLRepository::new()),
                Arc::new(FailingFetcher),
                Arc::new(NoopClock),
            )
        });

        assert_eq!(code, 0);
    }

    #[test]
    fn run_returns_success_for_simple_crawl() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "0".to_string(),
            "--rate-delay-ms".to_string(),
            "0".to_string(),
        ];
        assert_eq!(run_with_args(&args), 0);
    }

    #[test]
    fn run_writes_metrics_json_when_requested() {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |instant| instant.as_nanos());
        let metrics_path = std::env::temp_dir().join(format!(
            "bfs-webcrawler-metrics-{timestamp}-{}.json",
            std::process::id()
        ));

        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "0".to_string(),
            "--rate-delay-ms".to_string(),
            "0".to_string(),
            "--metrics-json".to_string(),
            metrics_path.to_string_lossy().to_string(),
        ];

        let code = run_with_args_and_factory(&args, |config| {
            WebCrawler::with_components(
                config,
                Arc::new(InMemoryURLRepository::new()),
                Arc::new(EmptyFetcher),
                Arc::new(NoopClock),
            )
        });

        assert_eq!(code, 0);
        let payload =
            std::fs::read_to_string(&metrics_path).expect("metrics JSON should be written");
        assert!(payload.contains("\"status\":\"complete\""));
        assert!(payload.contains("\"start_url\":\"https://example.com\""));
        assert!(payload.contains("\"stats\""));
        let _ = std::fs::remove_file(metrics_path);
    }

    #[test]
    fn run_returns_error_when_metrics_json_path_is_invalid() {
        let args = vec![
            "bfs-webcrawler".to_string(),
            "https://example.com".to_string(),
            "--depth".to_string(),
            "0".to_string(),
            "--rate-delay-ms".to_string(),
            "0".to_string(),
            "--metrics-json".to_string(),
            "/this/path/does/not/exist/bfs-webcrawler-metrics.json".to_string(),
        ];

        let code = run_with_args_and_factory(&args, |config| {
            WebCrawler::with_components(
                config,
                Arc::new(InMemoryURLRepository::new()),
                Arc::new(EmptyFetcher),
                Arc::new(NoopClock),
            )
        });

        assert_eq!(code, 1);
    }
}
