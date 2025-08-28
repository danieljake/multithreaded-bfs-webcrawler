use bfs_webcrawler::{CrawlDepth, CrawlerConfig, RateLimit};

#[test]
fn config_build_defaults_are_correct() {
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .build()
        .unwrap();

    assert_eq!(config.start_url(), "https://example.com");
    assert_eq!(config.max_depth(), CrawlDepth::Depth3);
    assert_eq!(config.max_depth_value(), 3);
    assert!(config.worker_count() >= 1);
    assert_eq!(config.rate_limit(), RateLimit::OnePerSecond);
}

#[test]
fn config_rejects_missing_start_url() {
    let err = CrawlerConfig::builder().build();
    assert!(err.is_err());
}

#[test]
fn config_supports_unlimited_rate_limit() {
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .rate_limit(RateLimit::Unlimited)
        .build()
        .unwrap();

    assert!(config.rate_limit().is_unlimited());
    assert_eq!(config.delay_between_requests(), -1);
}
