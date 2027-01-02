#!/usr/bin/env bash
# Run from the repository root on a dedicated Linux host.
set -euo pipefail
out=${1:?provide a new results directory}
mkdir "$out"
export Q02_DIR
Q02_DIR=$(realpath "$out")
export VOLTS_LIFECYCLE_LOG="$Q02_DIR/exits.jsonl"
{
  git rev-parse HEAD
  git status --short
  uname -a
  rustc -Vv
  lscpu
  printf 'Q02_ROWS=%s bash scripts/strict-mixed.sh %q\n' "${Q02_ROWS:-1024}" "$out"
} > "$out/environment"
for depth in 1 8 32; do
  export VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH=$depth
  cargo test --locked --release -p volts-broker --test strict_mixed -- --ignored --nocapture 2>&1 |
    tee "$out/depth-$depth.log"
  grep -q '1 passed' "$out/depth-$depth.log"
done
