#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../clients/typescript"
case "${1:-readings}" in
  readings|publish|snapshot|replay|query) name=${1:-readings} ;;
  filter-exit) name=filter_exit ;;
  *) echo "Choose readings, publish, snapshot, filter-exit, replay or query" >&2; exit 2 ;;
esac
export npm_config_cache="${npm_config_cache:-$PWD/../../target/examples/npm-cache}"
if [[ ! -x node_modules/.bin/tsc ]]; then
  npm ci --no-audit --no-fund
fi
npm run build
node_modules/.bin/tsc --noEmit --strict --target ES2022 --module NodeNext \
  --skipLibCheck --types node ../../examples/typescript/"$name".mts
exec node ../../examples/typescript/"$name".mts
