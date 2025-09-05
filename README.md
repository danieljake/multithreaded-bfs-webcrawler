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
  subgraph Inbound[CLI and Runtime]
    S0([bfs-webcrawler CLI]) -->|parse + validate| CFG[Build CrawlerConfig]
  end

  subgraph Orchestrator[Crawler Core]
    CFG --> S1[Enqueue root URL]
    S1 --> S2[Spawn worker pool]
    S2 --> L0[Worker loop waits on queue]
  end

  subgraph Workers[Worker Loop]
    L0 -->|timeout / no work| W0{No queue item}
    W0 -->|yes| W1{Active workers still running?}
    W1 -->|yes| L0
    W1 -->|no| W2[Shutdown signal]

    W0 -->|no| W3[Filter request]
    W3 -->|already visited| L0
    W3 -->|depth + domain pass| W4[Acquire work token]
  end

  subgraph Fetch[IO and expansion]
    W4 --> W5[Optional per-host delay throttle]
    W5 --> W6[HTTP fetch + HTML parse]
    W6 --> W7[Resolve links + same-host filter]
    W7 --> W8[Enqueue depth+1 requests]
    W8 --> W0
  end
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
