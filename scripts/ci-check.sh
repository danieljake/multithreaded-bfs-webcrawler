#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(git rev-parse --show-toplevel)"
cd "$ROOT_DIR"

echo "Running cargo fmt"
cargo fmt --manifest-path Cargo.toml --all -- --check

echo "Running cargo clippy"
cargo clippy --manifest-path Cargo.toml --all-targets --all-features -- -D warnings

echo "Running cargo check"
cargo check --manifest-path Cargo.toml --all-targets --all-features

echo "Running cargo test"
cargo test --manifest-path Cargo.toml --all-targets --all-features

