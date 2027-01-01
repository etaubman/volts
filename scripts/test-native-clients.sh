#!/usr/bin/env bash
# Exercise both generated peers against a disposable standalone broker.
set -euo pipefail
cd "$(dirname "$0")/.."
python3 spec/sbe/v1/vectors.py
./scripts/generate-native-java.sh
./scripts/test-native-descriptors.sh
cargo build --locked -p volts-client --example native_quote
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker
python3 -B scripts/test-native-clients.py
