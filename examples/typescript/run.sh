#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../clients/typescript"
export npm_config_cache="${npm_config_cache:-$PWD/../../target/examples/npm-cache}"
if [[ ! -x node_modules/.bin/tsc ]]; then
  npm ci --no-audit --no-fund
fi
npm run build
node_modules/.bin/tsc --noEmit --strict --target ES2022 --module NodeNext \
  --skipLibCheck --types node ../../examples/typescript/orders.mts
exec node ../../examples/typescript/orders.mts
