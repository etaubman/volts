#!/usr/bin/env bash
# Offline after the first run. The broker never invokes either generator.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# -gt 1 || ($# == 1 && "$1" != --aapl-only) ]]; then
  echo 'Usage: scripts/generate-native-java.sh [--aapl-only]' >&2
  exit 2
fi
out=target/sbe
mkdir -p "$out/gen"
function fetch_native_tool {
  local file="$out/${1##*/}"
  if [[ ! -f "$file" ]]; then
    curl -fsSL --retry 2 --max-time 60 "https://repo.maven.apache.org/maven2/$1" -o "$file.tmp"
    mv "$file.tmp" "$file"
  fi
  echo "$2  $file" | sha256sum --check
}
fetch_native_tool uk/co/real-logic/sbe-all/1.35.6/sbe-all-1.35.6.jar \
  1b85c37264866bcb83cf82d9a8adcf0d7c5faad2e080e75c0813dc9f13c15783
unzip -p "$out/sbe-all-1.35.6.jar" fpl/sbe.xsd > "$out/sbe.xsd"
echo "3be4848172901eae7810696dde9cbca28812c759b3215d6783662eae0d1d0310  $out/sbe.xsd" | sha256sum --check
function generate_sbe_classes {
  java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED \
    -Dsbe.target.language="${3:-Java}" -Dsbe.output.dir="$1" -Dsbe.validation.xsd="$out/sbe.xsd" \
    -Dsbe.validation.stop.on.error=true -Dsbe.validation.warnings.fatal=true \
    -jar "$out/sbe-all-1.35.6.jar" "$2"
}
# The supplied XML is a separate schema. Check its original digest before
# passing this fixed, reviewed file to the upstream compiler.
source_dir=spec/sbe/v1/provisional
(cd "$source_dir" && sha256sum --check SHA256SUMS)
generate_sbe_classes "$out/aapl/gen" "$source_dir/quote.xml"
javac --release 21 -cp "$out/sbe-all-1.35.6.jar" -d "$out/aapl/classes" \
  "$out"/aapl/gen/io/volts/example/*.java clients/java/native/AaplProof.java
java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED \
  -cp "$out/sbe-all-1.35.6.jar:$out/aapl/classes" AaplProof \
  "$source_dir/quote.sbe" "$out/aapl/quote-java.sbe"
python3 -B spec/sbe/v1/verify_aapl.py "$out/aapl/quote-java.sbe"
# Compare the same reference tool's Rust output with the Java and supplied
# bytes, keeping the generated crate out of the broker dependency graph.
generate_sbe_classes "$out/aapl/rust" "$source_dir/quote.xml" Rust
rustc --edition 2021 --crate-name io_volts_example --crate-type lib \
  "$out/aapl/rust/io_volts_example/src/lib.rs" -o "$out/aapl/libio_volts_example.rlib"
rustc --edition 2021 --extern io_volts_example="$out/aapl/libio_volts_example.rlib" \
  spec/sbe/v1/verify_aapl.rs -o "$out/aapl/verify-aapl"
"$out/aapl/verify-aapl" "$out/aapl/quote-java.sbe"
if [[ $# == 1 ]]; then exit 0; fi
fetch_native_tool com/google/protobuf/protoc/4.31.1/protoc-4.31.1-linux-x86_64.exe \
  caaf8517e57c57d34a7d6f0544172d9051abf58556aa35c70d3fb0d824b8cfbb
fetch_native_tool com/google/protobuf/protobuf-java/4.31.1/protobuf-java-4.31.1.jar \
  d60dfe7c68a0d38a248cca96924f289dc7e1966a887ee7cae397701af08575ae
cargo build --locked -p volts-codec --bin volts-layout
python3 scripts/import-native-xml.py spec/sbe/v1/quote.{yaml,layout.json,xml} > "$out/approved-layout.json"
generate_sbe_classes "$out/gen" spec/sbe/v1/quote.xml
chmod +x "$out/protoc-4.31.1-linux-x86_64.exe"
"$out/protoc-4.31.1-linux-x86_64.exe" --proto_path=spec/sbe/v1 --java_out="$out/gen" quote.proto
./clients/java/build.sh
classpath="$out/aapl/classes:target/java/volts.jar:target/java/gson-2.13.2.jar:$out/sbe-all-1.35.6.jar:$out/protobuf-java-4.31.1.jar"
javac --release 21 -cp "$classpath" -d "$out/classes" \
  "$out"/gen/org/volts/{sbe,protobuf}/*.java clients/java/native/NativePeer.java
# Package only generated quote classes and the operator-owned samples.
# The generator, dependencies and test peer remain outside this example JAR.
jar --create --file "$out/volts-quote.jar" --date=1980-01-01T00:00:02Z \
  -C "$out/classes" org/volts/sbe -C "$out/classes" org/volts/protobuf \
  -C "$out/aapl/classes" io/volts/example \
  LICENSE spec/sbe/v1/aapl.layout.json spec/sbe/v1/provisional/{quote.xml,quote.yaml,quote.sbe,binding.json} \
  spec/sbe/v1/quote.{xml,proto,yaml,layout.json,sbe,pb,json} \
  spec/sbe/v1/quote-durable.{yaml,layout.json}
