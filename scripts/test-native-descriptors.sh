#!/usr/bin/env bash
# Run after generate-native-java.sh. No downloads. Keep both generated
# layouts in the same descriptor pool, isolated from the sample JAR.
set -euo pipefail
cd "$(dirname "$0")/.."
tool="${VOLTS_LAYOUT_BIN:-target/debug/volts-layout}"
spec=spec/sbe/v1
protoc=target/sbe/protoc-4.31.1-linux-x86_64.exe
jar=target/sbe/protobuf-java-4.31.1.jar
printf '%s  %s\n' caaf8517e57c57d34a7d6f0544172d9051abf58556aa35c70d3fb0d824b8cfbb "$protoc" d60dfe7c68a0d38a248cca96924f289dc7e1966a887ee7cae397701af08575ae "$jar" | sha256sum --check -
"$protoc" --version
javac -version
work=$(mktemp -d target/sbe/descriptor-check.XXXXXXXX)
mkdir "$work/classes" "$work/generated"
"$tool" "$spec/quote.yaml" "$spec/quote.layout.json" proto > "$work/quote.proto"
cmp "$spec/quote.proto" "$work/quote.proto"
"$tool" "$spec/quote-durable.yaml" "$spec/quote-durable.layout.json" proto | cmp "$work/quote.proto" -
"$tool" "$spec/provisional/quote.yaml" "$spec/aapl.layout.json" proto > "$work/aapl.proto"
pilot=org.volts.protobuf.layout_579df44b12282fb214a034fa389bc3ec1ada01345bd66a0527a666a0b983d03f
grep -Fx "package $pilot;" "$work/aapl.proto"
"$protoc" -I"$work" --descriptor_set_out="$work/both.pb" --java_out="$work/generated" quote.proto aapl.proto
javac --release 21 -cp "$jar" -d "$work/classes" "$work"/generated/org/volts/protobuf/{QuoteOuterClass.java,layout_*/Aapl.java}
java -cp "$jar:$work/classes" clients/java/native/ProtobufProof.java "$spec/quote.pb" "$work/aapl.pb"
"$tool" "$spec/provisional/quote.yaml" "$spec/aapl.layout.json" inspect-protobuf "$work/aapl.pb" | tee "$work/logical.json"
python3 -B - "$work/logical.json" "$spec/provisional/vectors.json" <<'PY'
import json, sys
with open(sys.argv[1]) as actual, open(sys.argv[2]) as vectors:
    if json.load(actual) != json.load(vectors)["logical"]:
        raise SystemExit("generated AAPL Protobuf disagrees with the supplied logical record")
PY
sha256sum "$tool" "$work"/{quote.proto,aapl.proto,both.pb,aapl.pb,logical.json}
echo 'PASS merged descriptor pool, generated Java interop and exact AAPL values'
