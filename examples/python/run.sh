#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-readings}" in
  readings|publish|snapshot|unsubscribe|query) name=${1:-readings} ;;
  filter-exit) name=filter_exit ;;
  *) echo "Choose readings, publish, snapshot, filter-exit, unsubscribe or query" >&2; exit 2 ;;
esac
venv=target/examples/python
export PIP_CACHE_DIR="${PIP_CACHE_DIR:-$PWD/target/examples/pip-cache}"
if [[ ! -x "$venv/bin/python" ]]; then
  python3 -m venv "$venv"
fi
"$venv/bin/python" -m pip install -q --disable-pip-version-check ./clients/python
exec "$venv/bin/python" examples/python/"$name".py
