#!/usr/bin/env bash
# Start with fresh instrumentation. A prior partial build can otherwise leave
# extra binaries in the report, including functions that no longer exist.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo llvm-cov clean --workspace
cargo llvm-cov --workspace --locked --no-report --no-fail-fast
if [[ ${EXTENDED:-0} == 1 ]]; then
  cargo llvm-cov --workspace --locked --no-clean --test stress_cli --summary-only -- --ignored
else
  cargo llvm-cov report --summary-only
fi
cargo llvm-cov report --html
