#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build --quiet --locked -p volts-ffi
lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
"${CXX:-c++}" -std=c++17 -Wall -Wextra -Icrates/volts-ffi/include -Iclients/cpp examples/cpp/orders.cpp \
  -L"$lib" -lvolts_ffi -Wl,-rpath,"$lib" -o "$lib/volts-orders-cpp"
exec "$lib/volts-orders-cpp"
