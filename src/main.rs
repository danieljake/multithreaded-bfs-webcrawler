use bfs_webcrawler::{
    CrawlDepth, CrawlerConfig, CrawlerError, RateLimit, WebCrawler, WebCrawlerHandle,
};
use clap::Parser;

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

    let config = match CrawlerConfig::builder()
        .start_url(cli.start_url)
        .max_depth(max_depth)
        .worker_count(cli.worker_count)
        .rate_limit(rate_limit)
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
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use bfs_webcrawler::{InMemoryURLRepository, LinkFetcher, TimeSource};
    use std::collections::HashSet;
    use std::sync::Arc;

    #[derive(Clone)]
    struct PanickingFetcher;

    #[derive(Clone)]
    struct NoopClock;

    impl LinkFetcher for PanickingFetcher {
        fn fetch_and_parse_links(&self, _url: &str) -> HashSet<String> {
            panic!("boom");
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
    fn run_returns_start_error_when_worker_panics() {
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
                Arc::new(PanickingFetcher),
                Arc::new(NoopClock),
            )
        });

        assert_eq!(code, 1);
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
}
