#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-readings}" in
  readings) name=first-reading ;;
  publish|pipeline|filter-exit|replay|query) name=$1 ;;
  *) echo "Choose readings, publish, pipeline, filter-exit, replay or query" >&2; exit 2 ;;
esac
exec cargo run --quiet --locked -p volts-client --example "$name"
