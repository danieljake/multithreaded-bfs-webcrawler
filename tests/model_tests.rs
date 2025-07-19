use bfs_webcrawler::{CrawlDepth, CrawlRequest};

#[test]
fn crawl_depth_maps_values() {
    assert_eq!(CrawlDepth::Depth0.value(), 0);
    assert_eq!(CrawlDepth::Depth1.value(), 1);
    assert_eq!(CrawlDepth::Depth5.value(), 5);
    assert_eq!(CrawlDepth::Unlimited.value(), -1);
}

#[test]
fn crawl_depth_from_value_rejects_out_of_range() {
    assert_eq!(CrawlDepth::from_value(0), Ok(CrawlDepth::Depth0));
    assert_eq!(CrawlDepth::from_value(-1), Ok(CrawlDepth::Unlimited));
    assert!(CrawlDepth::from_value(6).is_err());
}

#[test]
fn crawl_request_validates_url() {
    assert!(CrawlRequest::new("", CrawlDepth::Depth0).is_err());
    assert!(CrawlRequest::new("https://example.com", CrawlDepth::Depth0).is_ok());
}
