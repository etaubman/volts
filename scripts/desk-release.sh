#!/usr/bin/env bash
# Linux, Python 3.12, websockets 16.0. Keep the output outside both checkouts.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo 'usage: bash scripts/desk-release.sh CONTROL_CHECKOUT NEW_OUTPUT_DIRECTORY' >&2
  exit 2
fi
control=$(realpath "$1")
candidate=$(git rev-parse --show-toplevel)
mkdir "$2"
out=$(realpath "$2")
cd "$candidate"
{
  printf 'bash scripts/desk-release.sh %q %q\n' "$control" "$out"
  uname -a
  lscpu
  rustc -Vv
  python3 --version
  python3 -c 'import websockets; print(websockets.__version__)'
  ulimit -n
  taskset -pc $$
  sha256sum scripts/{desk_release,dx_desk_load}.py
} > "$out/environment"
python3 -B scripts/test_desk_release.py
for side in control candidate; do
  root=${!side}
  (
    cd "$root"
    git rev-parse HEAD > "$out/$side.revision"
    git diff --exit-code HEAD
    CARGO_TARGET_DIR="$out/$side" cargo build --release --locked -p volts-broker --bin volts-broker
    sha256sum "$out/$side/release/volts-broker" >> "$out/$side.revision"
  )
done
failed=0
run_point() {
  local point=$1 side=$2
  local cmd=(python3 -B scripts/desk_release.py "$out/$side/release/volts-broker")
  printf '%q ' "${cmd[@]}" > "$out/$point.command"
  if ! "${cmd[@]}" > "$out/$point.json" 2> "$out/$point.stderr"; then
    failed=1
    echo "failed $point" >&2
  fi
}
run_point aa1 control
run_point aa2 control
for i in {1..5}; do
  if ((i % 2)); then
    run_point "$i-a" control
    run_point "$i-b" candidate
  else
    run_point "$i-b" candidate
    run_point "$i-a" control
  fi
done
exit "$failed"
