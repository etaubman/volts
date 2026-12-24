#!/usr/bin/env bash
# Require every runtime. The release fixture gate stays independent of these live checks.
set -euo pipefail
cd "$(dirname "$0")/.."
./examples/run all
./clients/c/test.sh

python=target/examples/python/bin/python
tests=(-m unittest discover -s clients/python -p 'test_session.py')
if [[ ${COVERAGE:-0} == 1 ]]; then
  # Keep the SDK-only binaries and profiles separate from workspace coverage.
  export CARGO_LLVM_COV_TARGET_DIR="$PWD/target/sdk-llvm-cov"
  cargo llvm-cov clean --workspace
  cargo llvm-cov --locked -p volts-client -p volts-ffi --summary-only
  npm --prefix clients/typescript run coverage
  "$python" -m pip install --disable-pip-version-check 'coverage==7.18.0'
  export COVERAGE_FILE="$PWD/target/coverage/python/.coverage"
  mkdir -p target/coverage/python
  "$python" -m coverage run --branch --source=clients/python/volts_client "${tests[@]}"
  "$python" -m coverage report -m
  "$python" -m coverage html -d target/coverage/python/html
  ./clients/java/test.sh --coverage
  ./clients/csharp/test.sh --coverage
else
  cargo test --locked -p volts-client -p volts-ffi
  npm --prefix clients/typescript test
  "$python" "${tests[@]}"
  ./clients/java/test.sh
  ./clients/csharp/test.sh
fi
