#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-readings}" in
  readings) sample=FirstReading ;;
  publish) sample=PublishReading ;;
  snapshot) sample=SelectReadings ;;
  filter-exit) sample=FilterExit ;;
  unsubscribe) sample=Unsubscribe ;;
  *) echo "Usage: $0 [readings|publish|snapshot|filter-exit|unsubscribe]" >&2; exit 2 ;;
esac
./clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/example "examples/java/$sample.java"
exec java -cp 'target/java/*:target/java/example' "$sample"
