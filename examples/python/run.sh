#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
venv=target/examples/python
export PIP_CACHE_DIR="${PIP_CACHE_DIR:-$PWD/target/examples/pip-cache}"
if [[ ! -x "$venv/bin/python" ]]; then
  python3 -m venv "$venv"
fi
"$venv/bin/python" -m pip install -q --disable-pip-version-check ./clients/python
exec "$venv/bin/python" examples/python/orders.py
