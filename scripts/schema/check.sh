#!/usr/bin/env bash
# Conformance gate for volts schema generate. Run after the SDK build.
set -euo pipefail
cd "$(dirname "$0")/../.."
out="$(mktemp -d target/dx-codecs.XXXXXX)"
trap 'rm -rf -- "$out"' EXIT
src=examples/generated/orders
probes=scripts/schema
gson=target/java/gson-2.13.2.jar
javac --release 17 -cp "$gson" -d "$out" "$src/TopicRecord.java" "$probes/RoundTrip.java"
dotnet build "$probes/RoundTrip.csproj" --nologo --output "$out"
mkdir "$out/orders"
cp "$src/topic.go" "$out/orders/topic.go"
printf 'module generated\n\ngo 1.22\n' > "$out/go.mod"
cp "$probes/roundtrip.go" "$out/"
(cd "$out" && GOWORK=off go build -o RoundTrip roundtrip.go)
cp "$probes/roundtrip.mjs" "$out/"
clients/typescript/node_modules/.bin/tsc --strict --skipLibCheck --module commonjs \
  --target ES2020 --outDir "$out" "$src/topic.ts"
flags=(-Wall -Wextra -Werror -Iclients/c -I"$src")
"${CC:-cc}" -std=c11 "${flags[@]}" -c clients/c/volts_json.c -o "$out/json.o"
"${CC:-cc}" -std=c11 "${flags[@]}" "$probes/roundtrip.c" "$out/json.o" -o "$out/ctest"
"${CXX:-g++}" -std=c++17 "${flags[@]}" "$probes/roundtrip.cpp" "$out/json.o" -o "$out/cpptest"
"${1:-python3}" -B scripts/test_dx_schema.py --out "$out" --gson "$gson"
