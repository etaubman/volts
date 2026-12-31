#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-readings}" in
  readings) sample=Program ;;
  publish) sample=PublishReading ;;
  snapshot) sample=SelectReadings ;;
  filter-exit) sample=FilterExit ;;
  unsubscribe) sample=Unsubscribe ;;
  *) echo "Usage: $0 [readings|publish|snapshot|filter-exit|unsubscribe]" >&2; exit 2 ;;
esac
exec dotnet run --project examples/csharp/FirstReading.csproj -p:Sample="$sample"
