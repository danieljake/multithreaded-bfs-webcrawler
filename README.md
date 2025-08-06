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
- Work-token based active worker accounting for clean termination
- End-to-end tests for unit behavior, concurrency and local HTTP behavior

## Architecture

```mermaid
flowchart TD
  Start[CLI starts crawler]
  Start --> Cfg[Build CrawlerConfig]
  Cfg --> Seed[Seed request enqueued]
  Seed --> Spawn[Spawn worker threads]
  Spawn --> Poll[Worker loop: poll request queue]
  Poll -->|no request| Check{Queue empty?}
  Check -->|yes| Active{Any active workers?}
  Active -->|no| Stop[Terminate crawling]
  Active -->|yes| Poll
  Poll -->|request| DepthCheck[Check depth + dedupe + domain]
  DepthCheck -->|skip| Poll
  DepthCheck -->|process| Token[Acquire work token]
  Token --> Rate[Enforce per-host rate limit]
  Rate --> Fetch[Fetch page and parse links]
  Fetch --> Filter[Normalize + same-host filtering]
  Filter --> Enqueue[Enqueue depth+1 links]
  Enqueue --> Poll
```

## Crate modules

- `src/model.rs`
  - `CrawlDepth`, `CrawlRequest`
- `src/config.rs`
  - `CrawlerConfig`, `CrawlerConfigBuilder`, `RateLimit`
- `src/repository.rs`
  - `InMemoryURLRepository`, `WorkToken`
- `src/crawler.rs`
  - worker orchestration, parsing, depth expansion, per-host throttling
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

## Testing

```bash
cargo test
cargo fmt -- --check
cargo clippy --all-targets --all-features -- -D warnings
```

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
