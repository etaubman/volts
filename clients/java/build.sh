#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
mkdir -p target/java/classes
gson=target/java/gson-2.13.2.jar
sha=dd0ce1b55a3ed2080cb70f9c655850cda86c206862310009dcb5e5c95265a5e0
if [[ ! -f "$gson" ]]; then
  curl -fsSL --retry 2 --max-time 60 -o "$gson.tmp" \
    "https://repo.maven.apache.org/maven2/com/google/code/gson/gson/2.13.2/${gson##*/}"
  mv "$gson.tmp" "$gson"
fi
if command -v sha256sum >/dev/null; then
  echo "$sha  $gson" | sha256sum --check
else
  echo "$sha  $gson" | shasum -a 256 --check
fi
javac --release 17 -cp "$gson" -d target/java/classes clients/java/src/volts/wire/*.java
javac --release 17 -cp "$gson:target/java/classes" -d target/java/classes clients/java/src/volts/client/*.java
jar --create --file target/java/volts.jar -C target/java/classes . -C . LICENSE
