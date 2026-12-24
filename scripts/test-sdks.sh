#!/usr/bin/env bash
# Require every runtime. The release fixture gate stays independent of these live checks.
set -euo pipefail
cd "$(dirname "$0")/.."
./examples/run all
cargo test --locked -p volts-client -p volts-ffi
npm --prefix clients/typescript test
target/examples/python/bin/python -m unittest discover -s clients/python -p 'test_session.py'
./clients/java/test.sh
./clients/csharp/test.sh
