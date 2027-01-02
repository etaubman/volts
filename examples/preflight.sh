#!/usr/bin/env bash
# Invoked from the checkout root by examples/run. All JSON strings below are
# fixed messages, validated catalog IDs or numeric results, never tool output.
set -eu
format=text
if [[ ${1:-} == --json ]]; then format=json; shift; fi
lang=${1:-}
task=${2:-readings}
found=false
while read -r language recipe; do
  if [[ $lang == "$language" && $task == "$recipe" ]]; then found=true; break; fi
done < examples/generated/preflight.txt
if [[ $found != true || $# -gt 2 || ! $lang =~ ^[a-z]+$ || ! $task =~ ^[a-z][a-z0-9-]*$ ]]; then
  if [[ $format == json ]]; then
    echo '{"version":1,"phase":"catalog","exit":2,"remedy":"Select a catalog language and recipe"}'
  else
    echo 'Usage: ./examples/run --check [--json] LANGUAGE [RECIPE] (see examples/catalog.json)' >&2
  fi
  exit 2
fi

# Avoid rustup proxy installation, package managers fetching missing tools,
# telemetry, and user-supplied shell/compiler arguments during inspection.
export RUSTUP_AUTO_INSTALL=0 CARGO_NET_OFFLINE=true npm_config_offline=true
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 DOTNET_CLI_WORKLOAD_UPDATE_NOTIFY_DISABLE=1
unset NODE_OPTIONS JAVA_TOOL_OPTIONS _JAVA_OPTIONS JDK_JAVA_OPTIONS JDK_JAVAC_OPTIONS
cache=unknown
[[ -d ${CARGO_HOME:-$HOME/.cargo}/registry/cache ]] && cache=present
client=none
network='Cargo may need downloads'
requirements='Bash 5, timeout, Rust 1.88.0, Cargo and cc'
case $lang in
  python)
    requirements+=', Python 3.11+ with venv and pip'
    client=cold
    [[ -x target/examples/python/bin/python ]] && client=venv
    [[ -d ${PIP_CACHE_DIR:-target/examples/pip-cache} ]] && client+=-pip-cache
    network+=', pip may need packages' ;;
  typescript)
    requirements+=', Node 24+, npm and local TypeScript'
    client=cold
    if [[ -x clients/typescript/node_modules/.bin/tsc ]]; then client=compiler
    else network+=', npm ci needs cached packages or network'; fi ;;
  javascript) requirements+=', Node 24+' ;;
  java)
    requirements+=', JDK 17+, curl and SHA-256 tool'
    client=cold
    if [[ -f target/java/gson-2.13.2.jar ]]; then client=jar
    else network+=', Gson download required'; fi ;;
  csharp) requirements+=', .NET 8 SDK'; network+=', NuGet may need packages' ;;
  c) requirements+=', C11' ;;
  cpp) requirements+=', C++17' ;;
esac

probes=
finish() {
  local phase=$1 status=$2 remedy=$3
  if [[ $format == json ]]; then
    printf '{"version":1,"language":"%s","recipe":"%s","requirements":"%s","cargoCache":"%s","clientCache":"%s","network":"%s","phase":"%s","exit":%d,"remedy":"%s","probes":[%s]}\n' \
      "$lang" "$task" "$requirements" "$cache" "$client" "$network" "$phase" "$status" "$remedy" "$probes"
  else
    printf '%s %s · %s\nRequires %s\nCargo cache %s · client %s\n%s\n%s (exit %d) · %s\n' \
      "$lang" "$task" "prerequisites only" "$requirements" "$cache" "$client" "$network" "$phase" "$status" "$remedy"
  fi
  exit "$status"
}

probe() {
  local name=$1 remedy=$2 pattern=$3 output code=0 start=$EPOCHREALTIME
  shift 3
  output=$(timeout -s KILL 2 "$@" 2>&1) || code=$?
  local end=$EPOCHREALTIME elapsed
  elapsed=$(( (10#${end/./} - 10#${start/./}) / 1000 ))
  if (( code == 0 )) && [[ ! $output =~ $pattern ]]; then code=1; fi
  probes+=${probes:+,}
  probes+=$(printf '{"name":"%s","ms":%d,"exit":%d}' "$name" "$elapsed" "$code")
  if [[ $format == text ]]; then printf '%s · %d ms · exit %d\n' "$name" "$elapsed" "$code"; fi
  if (( code != 0 )); then finish "$name" "$code" "$remedy"; fi
}

[[ -n ${EPOCHREALTIME:-} ]] || finish bash 1 'Use Bash 5 or later'
command -v timeout >/dev/null || finish timeout 127 'Install GNU coreutils for timeout'
command -v cargo >/dev/null || finish cargo 127 'Install Rustup with Rust 1.88.0 and add Cargo to PATH'
if command -v rustup >/dev/null; then
  export RUSTUP_TOOLCHAIN=1.88.0
  probe toolchain 'Run rustup toolchain install 1.88.0' '' rustup which --toolchain 1.88.0 cargo
fi
probe cargo 'Install the pinned Cargo 1.88.0 toolchain' '^cargo 1\.88\.0 ' cargo --version
probe rustc 'Install the pinned Rust 1.88.0 toolchain' '^rustc 1\.88\.0 ' rustc --version
probe cc 'Install a C toolchain such as build-essential' '' cc --version
case $lang in
  python)
    py=python3
    [[ -x target/examples/python/bin/python ]] && py=target/examples/python/bin/python
    probe python 'Install Python 3.11 or later' '' "$py" -I -B -c 'import sys; sys.exit(sys.version_info < (3,11))'
    probe venv 'Install python3-venv including ensurepip' '' "$py" -I -B -c 'import venv, ensurepip'
    if [[ $py != python3 ]]; then probe pip 'Restore pip in the example venv' '' "$py" -I -B -c 'import pip'; fi ;;
  typescript|javascript)
    probe node 'Select Node.js 24 or later' '^v(2[4-9]|[3-9][0-9]|[1-9][0-9][0-9]+)\.' node --version
    if [[ $lang == typescript ]]; then
      probe npm 'Install npm with Node.js' '' npm --version
      [[ $client == compiler ]] || finish tsc 127 'Run npm ci in clients/typescript when dependencies are available'
      probe tsc 'Restore the locked TypeScript compiler with npm ci in clients/typescript' '^Version ' clients/typescript/node_modules/.bin/tsc --version
    fi ;;
  java)
    probe javac 'Select JDK 17 or later' '^javac (1[7-9]|[2-9][0-9])([. ]|$)' javac -version
    probe java 'Select Java 17 or later' '^(openjdk|java) (1[7-9]|[2-9][0-9])([. ]|$)' java --version
    probe jar 'Install JDK jar' '' jar --version
    command -v curl >/dev/null || finish curl 127 'Install curl'
    command -v sha256sum >/dev/null || command -v shasum >/dev/null || finish checksum 127 'Install sha256sum or shasum' ;;
  csharp) probe dotnet 'Install the .NET 8 SDK' '(^|[[:space:]])8\.' dotnet --list-sdks ;;
  cpp) probe cpp 'Install a C++17 compiler' '' c++ --version ;;
esac
finish ready 0 "Prerequisites look available. Verify separately with ./examples/run $lang $task"
