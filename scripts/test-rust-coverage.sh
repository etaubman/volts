#!/usr/bin/env bash
# Start with fresh instrumentation. A prior partial build can otherwise leave
# extra binaries in the report, including functions that no longer exist.
set -euo pipefail
cd "$(dirname "$0")/.."

args=(--workspace --locked --no-report)
cargo llvm-cov clean --workspace
cargo llvm-cov "${args[@]}" --no-fail-fast
if [[ ${EXTENDED:-0} == 1 ]]; then
  cargo llvm-cov "${args[@]}" --no-clean --test stress_cli -- --ignored
fi
cargo llvm-cov report --summary-only
cargo llvm-cov report --html
