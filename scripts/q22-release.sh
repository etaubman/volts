#!/usr/bin/env bash
# Run from the candidate checkout on the reserved Linux host.
set -euo pipefail
base=$(realpath "${1:?provide a clean compatible baseline checkout}")
candidate=$(pwd -P)
mkdir "${2:?provide a new output directory}"
out=$(realpath "$2")
export RUSTFLAGS="-C target-cpu=native"
export CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
{
  uname -a
  lscpu
  taskset -pc $$
  rustc -Vv
  python3 --version
  printf 'bash scripts/q22-release.sh %q %q\n' "$base" "$out"
  printf 'RUSTFLAGS=%s LTO=thin codegen-units=1\n' "$RUSTFLAGS"
  for source in "$base" "$candidate"; do
    git -C "$source" rev-parse HEAD
    test -z "$(git -C "$source" status --porcelain)"
  done
} > "$out/environment"
(cd "$base" && cargo build --locked --release --target-dir "$out/base" -p volts-broker --bin volts-broker)
cargo build --locked --release --target-dir "$out/current" -p volts-broker --bin volts-broker
cargo build --locked --release --target-dir "$out/driver" -p volts-broker --bin volts_stress_bench --features benchmark-idle-tests
python3 -B scripts/q22_pairs.py --out "$out/results" --base "$out/base/release/volts-broker" \
  --candidate "$out/current/release/volts-broker" --client "$out/driver/release/volts_stress_bench"
