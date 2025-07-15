use bfs_webcrawler::{CrawlerConfig, CrawlDepth, RateLimit, WebCrawler};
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

fn main() {
    let args = Cli::parse();

    let max_depth = match CrawlDepth::from_value(args.depth) {
        Ok(depth) => depth,
        Err(error) => {
            eprintln!("Invalid depth {}: {}", args.depth, error);
            std::process::exit(2);
        }
    };

    let rate_limit = if args.rate_delay_ms <= 0 {
        RateLimit::Unlimited
    } else {
        RateLimit::from_delay_millis(args.rate_delay_ms)
    };

    let config = match CrawlerConfig::builder()
        .start_url(args.start_url)
        .max_depth(max_depth)
        .worker_count(args.worker_count)
        .rate_limit(rate_limit)
        .build()
    {
        Ok(config) => config,
        Err(err) => {
            eprintln!("Invalid configuration: {err}");
            std::process::exit(2);
        }
    };

    let crawler = match WebCrawler::new(config) {
        Ok(crawler) => crawler,
        Err(err) => {
            eprintln!("Crawler initialization failed: {err}");
            std::process::exit(1);
        }
    };

    if let Err(err) = crawler.start() {
        eprintln!("Crawler failed: {err}");
        std::process::exit(1);
    }
}
