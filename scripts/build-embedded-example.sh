#!/usr/bin/env bash
# Build examples/embedded-hello (outside the workspace) and run it end to end against the
# `smoke` guest (echoes its input) from guests/. Runs it twice on one data dir: the second
# run proves the dir reopens and the first run is still listed.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

cargo build --manifest-path examples/embedded-hello/Cargo.toml \
    --target-dir "$ROOT/examples/embedded-hello/target"

# Same invocation as `guest_wasm` in crates/ostro-server/tests/common/mod.rs.
(
    unset RUSTFLAGS CARGO_ENCODED_RUSTFLAGS CARGO_BUILD_TARGET CARGO_TARGET_DIR RUSTC_WRAPPER
    cargo build --release --target wasm32-wasip2 --manifest-path guests/Cargo.toml \
        --target-dir "$ROOT/target/guests"
)
wasm="$ROOT/target/guests/wasm32-wasip2/release/smoke.wasm"
bin="$ROOT/examples/embedded-hello/target/debug/embedded-hello"
test -f "$wasm"

data="$(mktemp -d)"
trap 'rm -rf "$data"' EXIT

expect1='{"completed":{"name":"ostro"},"runs":1}'
expect2='{"completed":{"name":"ostro"},"runs":2}'
out1="$("$bin" "$data" "$wasm" smoke)"
test "$out1" = "$expect1" || { echo "first run: got '$out1', want '$expect1'" >&2; exit 1; }
out2="$("$bin" "$data" "$wasm" smoke)"
test "$out2" = "$expect2" || { echo "second run: got '$out2', want '$expect2'" >&2; exit 1; }
echo "embedded example ok"
