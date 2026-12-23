#!/bin/sh
# Pre-merge gate: formatting, lints with warnings denied, and every test,
# including the standalone protocol simulator.
set -eu

cd "$(dirname "$0")/.."

echo "== fmt"
cargo fmt --all -- --check

echo "== clippy"
cargo clippy --workspace --all-targets --locked -- -D warnings

echo "== test"
cargo test --workspace --locked

echo "== sim"
(cd sim && cargo test --locked --offline)

echo "gate: ok"
