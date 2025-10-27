use async_trait::async_trait;
use bfs_webcrawler::{
    extract_links, CrawlDepth, CrawlerConfig, FetchOutput, InMemoryURLRepository, LinkFetcher,
    TimeSource, WebCrawler, WebCrawlerHandle,
};
use proptest::prelude::*;
use std::collections::HashSet;
use std::sync::Arc;
use url::Url;

#[derive(Clone)]
struct EmptyFetcher;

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

#[derive(Clone)]
struct NoopClock;

impl TimeSource for NoopClock {
    fn now_nanos(&self) -> u64 {
        1
    }

    fn park_nanos(&self, _nanos: u64) {}
}

fn fresh_crawler() -> WebCrawlerHandle {
    let config = CrawlerConfig::builder()
        .start_url("https://example.com")
        .max_depth(CrawlDepth::Depth0)
        .worker_count(1)
        .build()
        .unwrap();

    WebCrawler::with_components(
        config,
        Arc::new(InMemoryURLRepository::new()),
        Arc::new(EmptyFetcher),
        Arc::new(NoopClock),
    )
    .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn is_valid_link_follows_url_parser_contract(input in "[\\x20-\\x7E]{0,128}") {
        let crawler = fresh_crawler();
        let expected = Url::parse(&input)
            .ok()
            .is_some_and(|uri| {
                matches!(uri.scheme(), "http" | "https")
                    && uri.host_str() == Some("example.com")
            });

        assert_eq!(crawler.is_valid_link(&input), expected);
    }

    #[test]
    fn extract_links_never_panics_and_stays_on_host(
        host in "[a-z]{3,8}",
        anchors in prop::collection::vec("[a-z0-9_-]{1,24}", 0..128),
        noise in "[a-zA-Z0-9 .,-]{0,64}",
    ) {
        let base = format!("https://{host}.example.com/base");
        let mut html = String::new();

        for anchor in &anchors {
            html.push_str("<a href=\"/");
            html.push_str(anchor);
            html.push_str("\">link</a>");
        }

        html.push_str("<a>");
        html.push_str(&noise);
        html.push_str("</a>");

        let links = extract_links(&base, &html);
        let expected_host = format!("{host}.example.com");

        for link in links {
            let parsed = Url::parse(&link).expect("extract_links emits valid absolute URLs");
            assert_eq!(parsed.host_str(), Some(expected_host.as_str()));
        }
    }
}
