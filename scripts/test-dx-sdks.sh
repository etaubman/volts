#!/usr/bin/env bash
# This gate starts real, private loopback brokers and requires every binding.
set -euo pipefail
cd "$(dirname "$0")/.."
python="${PYTHON:-target/examples/python/bin/python}"
cargo build --locked -p volts-broker --bin volts-broker -p volts-cli --bin volts-cli --bin volts
cargo build --locked -p volts-ffi
cargo test --locked -p volts-schema
cargo test --locked -p volts-broker --test dx_integration
cargo test --locked -p volts-broker --lib server::dx
npm --prefix clients/typescript ci
npm --prefix clients/typescript run build
npm --prefix clients/typescript test
npm --prefix clients/react ci
npm --prefix clients/react test
npm --prefix apps/console ci

lib="$(cd "${CARGO_TARGET_DIR:-target}/debug" && pwd)"
flags=(-Wall -Wextra -Werror -Icrates/volts-ffi/include -L"$lib" -Wl,-rpath,"$lib")
if [[ "${VOLTS_DX_SANITIZERS:-0}" == 1 ]]; then
  flags+=(-fsanitize=address,undefined -fno-omit-frame-pointer -no-pie)
  export ASAN_OPTIONS=detect_leaks=1:halt_on_error=1
  export UBSAN_OPTIONS=halt_on_error=1
fi
"${CC:-cc}" -std=c11 "${flags[@]}" clients/c/dx_live.c -lvolts_ffi -o "$lib/dx_c"
"${CXX:-g++}" -std=c++17 "${flags[@]}" clients/cpp/dx_live.cpp -lvolts_ffi -o "$lib/dx_cpp"
./clients/java/build.sh
javac --release 17 -cp "target/java/*" -d target/java/dxclasses clients/java/tests/DxLiveTest.java
dotnet build clients/csharp/Volts.Tests/Volts.Tests.csproj --nologo \
  -p:StartupObject=DxLiveTest --output target/dx-dotnet
export VOLTS_DX_DOTNET="$PWD/target/dx-dotnet/Volts.Tests.dll"
(cd clients/go && go test -race -mod=readonly ./...)
"$python" -B scripts/test_desk_live_freshness.py -v
"$python" -B scripts/test_dx_testkit.py -v
bash scripts/schema/check.sh "$python"
"$python" -B scripts/test_dx_cli.py -v
"$python" -B scripts/test_dx_queues.py -v
"$python" -B scripts/test-dx.py --go --java --dotnet --native --react --browser
