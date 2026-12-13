#!/usr/bin/env bash
# Runs the Rust test harness (`ti-rust`) using either a prebuilt binary
# (`RUST_TESTS_BINARY`) or Cargo with an explicit feature set
# (`CCXT_RUST_TEST_FEATURES`, defaulting to `all-venues` for standalone local runs).

set -euo pipefail

if [ -n "${RUST_TESTS_BINARY:-}" ] && [ -x "$RUST_TESTS_BINARY" ]; then
    exec "$RUST_TESTS_BINARY" "$@"
fi

FEATURES="${CCXT_RUST_TEST_FEATURES:-all-venues}"
SCRIPT_DIR="$(cd "${BASH_SOURCE[0]%/*}" && pwd)"
exec "$SCRIPT_DIR/cargo-runner.sh" run --manifest-path rust/Cargo.toml -p ccxt_tests --features "$FEATURES" --quiet -- "$@"
