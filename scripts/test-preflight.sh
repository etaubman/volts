#!/usr/bin/env bash
# Use an isolated checkout and PATH. Any build, install or network command
# escaping the allowlist makes the fixture fail.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
mkdir -p "$root/examples/generated" "$root/bin"
cp examples/run examples/preflight.sh "$root/examples/"
cp examples/generated/preflight.txt "$root/examples/generated/"
cd "$root"
for tool in bash dirname timeout; do
  printf '#!/bin/bash\nexec "%s" "$@"\n' "$(command -v "$tool")" > "bin/$tool"
  chmod +x "bin/$tool"
done
cat > bin/probe <<'EOF'
#!/bin/bash
case "${0##*/} $1" in
  'cargo --version') echo 'cargo 1.88.0 (fixture)' ;;
  'rustc --version') echo 'rustc 1.88.0 (fixture)' ;;
  'cc --version'|'c++ --version'|'npm --version'|'jar --version') echo available ;;
  'python3 -I')
    if [[ $* == *ensurepip* && ${NO_VENV:-0} == 1 ]]; then exit 9; fi ;;
  'javac -version') echo "javac ${JAVA_MAJOR:-17}.0.1" ;;
  'java --version') echo 'openjdk 17.0.1' ;;
  'node --version') echo v24.0.0 ;;
  'dotnet --list-sdks') echo 8.0.100 ;;
  'tsc --version') echo 'Version 5.7.2' ;;
  *) echo unexpected >> unexpected; exit 99 ;;
esac
EOF
chmod +x bin/probe
check() {
  local phase=$1 expected=$2 code=0 result
  shift 2
  result=$(PATH="$PWD/bin" HOME="$PWD" CARGO_HOME="$PWD/cargo" bash examples/run --check --json "$@") || code=$?
  if [[ $code != "$expected" || $result != *"\"phase\":\"$phase\""* || $result != *"\"exit\":$code"* ]]; then
    printf 'Expected %s %s, got %s %s\n' "$phase" "$expected" "$code" "$result" >&2
    exit 1
  fi
}
check catalog 2 python '$(touch injected)'
check cargo 127 python snapshot
for tool in cargo rustc cc python3 node npm java curl jar sha256sum dotnet c++; do
  cp bin/probe "bin/$tool"
done
NO_VENV=1 check venv 9 python readings
check javac 127 java publish
cp bin/probe bin/javac
JAVA_MAJOR=11 check javac 1 java publish
check tsc 127 typescript query
mkdir -p clients/typescript/node_modules/.bin cargo/registry/cache target/java
cp bin/probe clients/typescript/node_modules/.bin/tsc
touch target/java/gson-2.13.2.jar
while read -r language recipe; do
  check ready 0 "$language" "$recipe"
done < examples/generated/preflight.txt
[[ ! -e unexpected && ! -e injected ]]
echo 'All catalog checks and six negative controls passed.'
