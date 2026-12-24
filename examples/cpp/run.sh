#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
example=${1:-orders}
case "$example" in
  orders|publish|snapshot|filter-exit|replay) ;;
  *) echo "Usage: $0 [orders|publish|snapshot|filter-exit|replay]" >&2; exit 2 ;;
esac
cargo build --quiet --locked -p volts-ffi
lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
"${CXX:-c++}" -std=c++17 -Wall -Wextra -Icrates/volts-ffi/include -Iclients/cpp examples/cpp/"$example".cpp \
  -L"$lib" -lvolts_ffi -Wl,-rpath,"$lib" -o "$lib/volts-$example-cpp"
exec "$lib/volts-$example-cpp"
