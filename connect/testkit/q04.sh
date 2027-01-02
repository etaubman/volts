#!/bin/sh
# Run inside the local Linux Docker lab from connect/.
set -eu
: "${CARGO_TARGET_DIR:?use a dedicated absolute target directory}"
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
log=$(mktemp)
trap 'rm -f "$log"' EXIT
if CONNECT_BROKER_BIN="$log/missing" cargo test --locked -p connect-volts-io --test live -- --nocapture --test-threads=1 >"$log" 2>&1; then
    echo "missing broker passed" >&2
    exit 1
fi
cat "$log"
test "$(grep -c 'required broker missing:' "$log")" -eq 2
cargo build --manifest-path ../Cargo.toml --locked -p volts-broker --release -j 3
export CONNECT_BROKER_BIN="$CARGO_TARGET_DIR/release/volts-broker"
sha256sum "$CONNECT_BROKER_BIN"
cargo test --workspace --locked -- --nocapture --test-threads=1
