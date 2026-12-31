#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
example=${1:-readings}
case "$example" in
  readings|publish|snapshot|filter-exit|replay) ;;
  *) echo "Usage: $0 [readings|publish|snapshot|filter-exit|replay]" >&2; exit 2 ;;
esac
cargo build --quiet --locked -p volts-ffi
lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
"${CC:-cc}" -std=c11 -Wall -Wextra -Icrates/volts-ffi/include examples/c/"$example".c \
  -L"$lib" -lvolts_ffi -Wl,-rpath,"$lib" -o "$lib/volts-$example-c"
exec "$lib/volts-$example-c"
