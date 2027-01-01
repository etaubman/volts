#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ $# -gt 1 || ($# == 1 && "$1" != --coverage) ]]; then
  echo "Usage: $0 [--coverage]" >&2
  exit 2
fi
./clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/test \
  clients/java/src/VoltsWireConformance.java clients/java/tests/*.java
classpath='target/java/*:target/java/test'
java -ea -cp "$classpath" WireFixtureTest
java -ea -cp "$classpath" WireTest
java -ea -cp "$classpath" NativeWireTest
if [[ $# == 0 ]]; then
  exec java -ea -cp "$classpath" volts.client.SessionTest
fi

version=0.8.13
tools=target/coverage-tools/jacoco-$version
out=target/coverage/java
mkdir -p "$tools" "$out"

function jacoco_jar {
  local name=org.jacoco.$1
  local jar="$name-$version-$2.jar"
  local path="$tools/$jar"
  if [[ ! -f "$path" ]]; then
    curl -fsSL --retry 2 --max-time 60 -o "$path.tmp" \
      "https://repo.maven.apache.org/maven2/org/jacoco/$name/$version/$jar"
    mv "$path.tmp" "$path"
  fi
  if command -v sha256sum >/dev/null; then
    echo "$3  $path" | sha256sum --check
  else
    echo "$3  $path" | shasum -a 256 --check
  fi
}

jacoco_jar agent runtime 47e700ccb0fdb9e27c5241353f8161938f4e53c3561dd35e063c5fe88dc3349b
jacoco_jar cli nodeps 8f748683833d4dc4d72cea5d6b43f49344687b831e0582c97bcb9b984e3de0a3
java -ea "-javaagent:$tools/org.jacoco.agent-$version-runtime.jar=destfile=$out/jacoco.exec,append=false" \
  -cp "$classpath" volts.client.SessionTest
java -jar "$tools/org.jacoco.cli-$version-nodeps.jar" report "$out/jacoco.exec" \
  --classfiles target/java/volts.jar --sourcefiles clients/java/src \
  --csv "$out/coverage.csv" --xml "$out/coverage.xml" --html "$out/html"
cat "$out/coverage.csv"
