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
flowchart TD
    A[CLI startup] --> B[Parse and validate input flags]
    B --> C[Build CrawlerConfig]
    C --> D[Seed frontier with start URL]
    D --> E[Spawn worker pool]

    E --> F[crawl_loop]
    F --> G[Try dequeue request]
    G --> H{Already visited or depth exceeded?}
    H -->|yes| I[Track skip reason]
    I --> F

    H -->|no| J[Host-aware rate limiting]
    J --> K[fetch_and_parse_links]
    K --> L{Fetch succeeded?}

    L -->|no| M[Track failure + retries]
    M --> F

    L -->|yes| N[Extract absolute links]
    N --> O[Filter same-host links]
    O --> P{Link accepted?}
    P -->|no| Q[Track host filter skip]
    P -->|yes| R[Enqueue with dedupe]
    Q --> F
    R --> F

    F --> S[No queue + no active workers]
    S --> T[Emit CrawlStatsSnapshot]
```

## Observability

The crawler exposes a lock-minimized `CrawlStatsSnapshot` to capture:

- `enqueued`, `visited`, and `dispatched` throughput
- skip reasons (`visited`, `depth_limit`, `host_filter`)
- dedupe behavior (`duplicate_links` vs `discovered_links`)
- fetch resilience (`fetch_attempts`, `fetch_failures`, `fetch_retries`)
- fetch latency distribution in nanoseconds (`fetch_duration_min_nanos`, `fetch_duration_max_nanos`, `fetch_duration_avg_nanos`)

In addition to the end summary line printed from `start()`, callers can sample
`crawler.stats_snapshot()` for structured metrics.

Example `--metrics-json` output:

```json
{
  "status": "complete",
  "start_url": "https://example.com",
  "elapsed_ms": 184,
  "stats": {
    "enqueued": 1,
    "visited": 12,
    "dispatched": 12,
    "skipped_visited": 0,
    "skipped_depth_limit": 4,
    "skipped_host_filter": 3,
    "duplicate_links": 1,
    "discovered_links": 12,
    "fetch_attempts": 12,
    "fetch_failures": 0,
    "fetch_retries": 0,
    "fetch_duration_samples": 12,
    "fetch_duration_sum_nanos": 23100000,
    "fetch_duration_min_nanos": 1200000,
    "fetch_duration_max_nanos": 3100000,
    "fetch_duration_avg_nanos": 1925000
  }
}
```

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
- `--metrics-json`: write final structured crawl metrics JSON to a file (`-` prints to stdout)

## Testing

```bash
cargo test
cargo fmt -- --check
cargo clippy --all-targets --all-features -- -D warnings
```

Notes:
- `cargo test --all-features` includes the optional local HTTP integration test.
- `crawler_runs_end_to_end_with_local_http_server` is resilient to restricted hosts: it attempts to start a local mock listener and gracefully skips execution if the environment forbids binding loopback sockets (common in hardened CI sandboxes).

## Benchmarking and fuzz checks

```bash
cargo bench --bench crawler_perf
cargo test fuzz_tests
```

Benchmarks cover:

- deterministic retry delay computation under jitter/backoff settings
- link extraction throughput across small and large synthetic HTML payloads

## Recent Commit Snapshot

- `ffe80ea` — Expand crawler configuration and repository checkpoint APIs
- `5501128` — Fix crawler async flow and verify sqlite checkpointing
- `2666a31` — Harden metrics output and observability polish
- `35cac62` — Add fuzz-style URL properties and performance benchmarks
- `3d4fc75` — Resolve FetchError and stats cloning compile regressions
- `d425884` — Add deterministic retry backoff tests and observability docs
- `fba39a2` — Add retry-aware fetch and crawl telemetry
- `020eb13` — Harden entrypoint tests and architecture docs
- `bb6b2fe` — Add license, docs, and enforced pre-commit quality gate
- `c9702bb` — Add full cargo fmt/clippy/test pipeline

## Git hooks

Install local hooks (run once per clone):

```bash
./scripts/setup-git-hooks.sh
```

The hook blocks commits until format, clippy, and tests pass.

## CI

See `.github/workflows/ci.yml`. It runs:

- `./scripts/ci-check.sh`
- `cargo build --release`

### Local one-command CI parity

```bash
./scripts/ci-check.sh
```

This executes the same checks used by CI:

```bash
cargo fmt --manifest-path Cargo.toml --all -- --check
cargo clippy --manifest-path Cargo.toml --all-targets --all-features -- -D warnings
cargo check --manifest-path Cargo.toml --all-targets --all-features
cargo test --manifest-path Cargo.toml --all-targets --all-features
```

CI also runs the full workspace test suite with `--all-features`, including `local-http-tests`, so the integration test behaves as described above in a real network-capable environment.
