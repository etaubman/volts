#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
./clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/example examples/java/FirstOrder.java
exec java -cp 'target/java/*:target/java/example' FirstOrder
