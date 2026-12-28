#!/usr/bin/env bash
# Run after ./examples/run python to use its virtual environment, or set PYTHON.
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build --quiet --locked -p volts-ffi
lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
out=target/native-tests
mkdir -p "$out"
flags=(-Wall -Wextra -Werror -Icrates/volts-ffi/include -L"$lib" -Wl,-rpath,"$lib")
if [[ ${COVERAGE:-0} == 1 ]]; then
    flags+=(--coverage)
    # Start a fresh profile even when rebuilding after a source change.
    rm -f "$out"/test-{c,cpp}-test_volts.gcda
fi
"${CC:-cc}" -std=c11 "${flags[@]}" clients/c/test_volts.c -lvolts_ffi -o "$out/test-c"
asan=(-fsanitize=address,undefined -fno-omit-frame-pointer -ftrivial-auto-var-init=pattern)
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror "${asan[@]}" clients/c/volts_json.c clients/c/volts_wire.c \
  clients/c/fixture_catalog.c clients/c/fixture_catalog_run.c -o "$out/test-c-wire"
"$out/test-c-wire"
"${CXX:-g++}" -std=c++17 "${flags[@]}" clients/cpp/test_volts.cpp -lvolts_ffi -o "$out/test-cpp"
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror "${asan[@]}" -c clients/c/volts_json.c -o "$out/volts_json.o"
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror "${asan[@]}" -c clients/c/volts_wire.c -o "$out/volts_wire.o"
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror "${asan[@]}" -c clients/c/fixture_catalog.c -o "$out/fixture_catalog.o"
"${CXX:-g++}" -std=c++17 -Wall -Wextra -Werror "${asan[@]}" "$out/volts_json.o" "$out/volts_wire.o" \
  "$out/fixture_catalog.o" clients/cpp/test_wire_fixtures.cpp -o "$out/test-cpp-wire"
"$out/test-cpp-wire"
python=${PYTHON:-target/examples/python/bin/python}
"$python" clients/python/test_conformance.py --wire-only "$lib/libvolts_ffi.so"
"$python" clients/c/test_peer.py "$out/test-c" "$out/test-cpp"
if [[ ${COVERAGE:-0} == 1 ]]; then
    gcov -r -p -t "$out"/*-test_volts.gcno > "$out/native.gcov"
    gcov -r -n "$out"/*-test_volts.gcno
fi
