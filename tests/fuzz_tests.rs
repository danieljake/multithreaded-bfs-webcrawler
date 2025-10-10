use bfs_webcrawler::{
    extract_links, CrawlDepth, CrawlerConfig, InMemoryURLRepository, LinkFetcher, TimeSource, WebCrawler,
    WebCrawlerHandle,
};
use proptest::prelude::*;
use std::collections::HashSet;
use std::sync::Arc;
use url::Url;

#[derive(Clone)]
struct EmptyFetcher;

impl LinkFetcher for EmptyFetcher {
    fn fetch_and_parse_links(
        &self,
        _url: &str,
    ) -> Result<HashSet<String>, bfs_webcrawler::FetchError> {
        Ok(HashSet::new())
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
        anchors in prop::collection::vec("[a-z0-9/_-]{1,24}", 0..128),
        noise in "[\\x20-\\x7E]{0,64}",
    ) {
        let base = format!("https://{host}.example.com/base");
        let mut html = String::new();

        for anchor in &anchors {
            html.push_str("<a href=\"/");
            html.push_str(anchor);
            html.push_str("\">link</a>");
        }

        html.push_str("<a href=\"mailto:test@");
        html.push_str(&host);
        html.push_str(".example.com\">mail</a><a>");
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
