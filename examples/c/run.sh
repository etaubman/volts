#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build --quiet --locked -p volts-ffi
lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
"${CC:-cc}" -std=c11 -Wall -Wextra -Icrates/volts-ffi/include examples/c/orders.c \
  -L"$lib" -lvolts_ffi -Wl,-rpath,"$lib" -o "$lib/volts-orders-c"
exec "$lib/volts-orders-c"
