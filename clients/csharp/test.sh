#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
project=clients/csharp/Volts.Tests/Volts.Tests.csproj
if [[ $# == 0 ]]; then
  exec dotnet run --project "$project"
fi
if [[ $# != 1 || "$1" != --coverage ]]; then
  echo "Usage: $0 [--coverage]" >&2
  exit 2
fi

version=6.0.4
tools=target/coverage-tools/coverlet-$version
if [[ ! -x "$tools/coverlet" ]]; then
  dotnet tool install --tool-path "$tools" coverlet.console --version "$version"
fi
dotnet build "$project" --nologo
test_dll=clients/csharp/Volts.Tests/bin/Debug/net8.0/Volts.Tests.dll
exec "$tools/coverlet" "$test_dll" --target dotnet --targetargs "$test_dll" \
  --include '[Volts]*' --format cobertura --output target/coverage/csharp/coverage.xml
