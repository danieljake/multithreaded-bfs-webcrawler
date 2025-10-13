use std::collections::HashSet;
use std::iter;

use bfs_webcrawler::{extract_links, HttpFetcher, RetryPolicy};
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};

fn synthetic_html(size: usize) -> String {
    let mut body = String::with_capacity(size.saturating_mul(48));
    let anchors = iter::repeat_with(|| "<a href=\"/page/seed\">x</a>").take(size);
    body.extend(anchors);
    body
}

fn benchmark_backoff(c: &mut Criterion) {
    let fetcher = HttpFetcher::with_retry_policy(RetryPolicy::new(6, 100, 2_000, 25));

    c.bench_function("compute_retry_backoff_millis", |bench| {
        bench.iter(|| {
            for attempt in 0..16usize {
                black_box(
                    fetcher.compute_retry_backoff_millis(attempt, "https://example.com/path"),
                );
            }
        })
    });
}

fn benchmark_link_extraction(c: &mut Criterion) {
    let mut group = c.benchmark_group("extract_links");
    let body_small = synthetic_html(128);
    let body_large = synthetic_html(1_024);

    group.bench_with_input(
        BenchmarkId::new("anchors", 128),
        &body_small,
        |bench, body| {
            bench.iter(|| {
                let links: HashSet<String> =
                    extract_links(black_box("https://example.com/root"), black_box(body));
                black_box(links);
            })
        },
    );

    group.bench_with_input(
        BenchmarkId::new("anchors", 1_024),
        &body_large,
        |bench, body| {
            bench.iter(|| {
                let links: HashSet<String> =
                    extract_links(black_box("https://example.com/root"), black_box(body));
                black_box(links);
            })
        },
    );

    group.finish();
}

criterion_group!(
    crawler_benches,
    benchmark_backoff,
    benchmark_link_extraction
);
criterion_main!(crawler_benches);
