#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
exec dotnet run --project clients/csharp/Volts.Tests/Volts.Tests.csproj
