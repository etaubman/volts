#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
sdk=${1:?usage: bash clients/conformance/run.sh SDK}
[[ $sdk =~ ^[a-z]+$ && -f clients/conformance/$sdk.sh ]] || {
  echo "No conformance adapter for $sdk" >&2
  exit 2
}
cargo build --locked -p volts-broker
target=${CARGO_TARGET_DIR:-"$PWD/target"}
source "clients/conformance/$sdk.sh"
python3 clients/conformance/run.py "${adapter[@]}"
