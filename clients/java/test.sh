#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
./clients/java/build.sh
javac --release 17 -cp 'target/java/*' -d target/java/test clients/java/tests/SessionTest.java
java -ea -cp 'target/java/*:target/java/test' volts.client.SessionTest
