🕸️ Multithreaded BFS Web crawler: Ultra Low Latency Rust Web Crawler

[![CI](https://github.com/danieljake/bfs-webcrawer-multithreaded/actions/workflows/ci.yml/badge.svg)](https://github.com/danieljake/bfs-webcrawer-multithreaded/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-stable-%23DEA584.svg?logo=rust)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)
[![Clippy](https://img.shields.io/badge/clippy-clean-green.svg)](https://rust-lang.github.io/rust-clippy/master/index.html)

`bfs-webcrawer-multithreaded` is a standalone Rust re-implementation of a Java BFS web crawler, optimized for low-latency concurrent crawling with cacheline-aware synchronization.

## Highlights

- Deterministic, bounded-breadth traversal with deduped URLs
- Exact host-only crawling policy
- Host-level rate limiting with CAS loops and cache-aligned atomics
- Retry-resilient fetch pipeline with bounded exponential backoff and deterministic jitter
- Work-token based active worker accounting for clean termination
- Lock-minimized crawl statistics with cacheline-aligned counters
- End-to-end tests for unit behavior, concurrency, local HTTP behavior, and failure instrumentation

## Architecture

```mermaid
flowchart LR
    CLI[CLI startup] --> CFG[Parse and validate input flags]
    CFG --> CORE[Build CrawlerConfig]
    CORE --> ENQ[Queue seed URL]
    ENQ --> SPAWN[Spawn worker pool]

    SPAWN --> LOOP[Worker loop: pull request]
    LOOP --> VISITED{Already visited or depth exceeded?}
    VISITED -->|yes| SKIP[Increment skip metric]
    VISITED -->|no| LIMIT[Host throttling]
    LIMIT --> FETCH[HTTP fetch + HTML parse]
    FETCH --> RETRY{Transient failure?}

    RETRY -->|yes| JITTER[Deterministic backoff + jitter]
    JITTER --> FETCH
    RETRY -->|no| EXTRACT[Resolve and dedupe links]
    EXTRACT --> FILTER[Domain filter + enqueue]
    FILTER --> LOOP
    SKIP --> LOOP
    RETRY -->|exhausted| ERROR[Track fetch failure]
    ERROR --> LOOP
```

## Observability

The crawler exposes a lock-minimized `CrawlStatsSnapshot` to capture:

- `enqueued`, `visited`, and `dispatched` throughput
- skip reasons (`visited`, `depth_limit`, `host_filter`)
- dedupe behavior (`duplicate_links` vs `discovered_links`)
- fetch resilience (`fetch_attempts`, `fetch_failures`, `fetch_retries`)

In addition to the end summary line printed from `start()`, callers can sample
`crawler.stats_snapshot()` for structured metrics.

## Crate modules

- `src/model.rs`
  - `CrawlDepth`, `CrawlRequest`
- `src/config.rs`
  - `CrawlerConfig`, `CrawlerConfigBuilder`, `RateLimit`, `RetryPolicy`
- `src/repository.rs`
  - `InMemoryURLRepository`, `WorkToken`
- `src/crawler.rs`
  - worker orchestration, parsing, depth expansion, throttling, retry-aware fetch reporting, and metrics snapshots
- `src/main.rs`
  - CLI integration via `clap`
- `tests/*.rs`
  - unit + integration tests

## Why this implementation is fast

- `crossbeam-channel` for low-overhead work queue handoff
- `DashSet` for lock-minimized dedupe/visited checks
- `DashMap<String, CachePadded<AtomicU64>>` for hot per-host timestamp counters
- `CachePadded` counters for active worker tracking to reduce false sharing
- Strictly avoiding lock promotion in request hot paths

## Run locally

```bash
cargo run -- https://example.com -d 2 -w 8 -l 120
```

Options:

- `--depth` / `-d`: max crawl depth (`-1` for unlimited)
- `--worker-count` / `-w`: worker threads
- `--rate-delay-ms` / `-l`: milliseconds between requests per host (`<= 0` disables rate limit)
- `--max-retries`: retry attempts after transient failures (`2` default)
- `--retry-base-delay-ms`: first retry delay in milliseconds (`250` default)
- `--retry-max-delay-ms`: maximum retry delay in milliseconds (`2000` default)
- `--retry-jitter-percent`: backoff jitter percentage (`20` default)

## Testing

```bash
cargo test
cargo fmt -- --check
cargo clippy --all-targets --all-features -- -D warnings
```

## Benchmarking and fuzz checks

```bash
cargo bench --bench crawler_perf
cargo test fuzz_tests
```

Benchmarks cover:

- deterministic retry delay computation under jitter/backoff settings
- link extraction throughput across small and large synthetic HTML payloads

## Git hooks

Install local hooks (run once per clone):

```bash
./scripts/setup-git-hooks.sh
```

The hook blocks commits until format, clippy, and tests pass.

## CI

See `.github/workflows/ci.yml`. It runs:

- `cargo fmt -- --check`
- `cargo clippy --all-targets --all-features -- -D warnings`
- `cargo test`
- `cargo build --release`
