#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-orders}" in
  orders) sample=Program ;;
  publish) sample=PublishQuote ;;
  snapshot) sample=SelectOrders ;;
  filter-exit) sample=FilterExit ;;
  unsubscribe) sample=Unsubscribe ;;
  *) echo "Usage: $0 [orders|publish|snapshot|filter-exit|unsubscribe]" >&2; exit 2 ;;
esac
exec dotnet run --project examples/csharp/FirstOrder.csproj -p:Sample="$sample"
