#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-orders}" in
  orders) sample=FirstOrder ;;
  publish) sample=PublishQuote ;;
  snapshot) sample=SelectOrders ;;
  filter-exit) sample=FilterExit ;;
  unsubscribe) sample=Unsubscribe ;;
  *) echo "Usage: $0 [orders|publish|snapshot|filter-exit|unsubscribe]" >&2; exit 2 ;;
esac
./clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/example "examples/java/$sample.java"
exec java -cp 'target/java/*:target/java/example' "$sample"
