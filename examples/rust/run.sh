#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-orders}" in
  orders) name=first-order ;;
  publish|pipeline|filter-exit|replay) name=$1 ;;
  *) echo "Choose orders, publish, pipeline, filter-exit or replay" >&2; exit 2 ;;
esac
exec cargo run --quiet --locked -p volts-client --example "$name"
