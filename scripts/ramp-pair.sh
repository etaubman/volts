#!/usr/bin/env bash
# Usage: scripts/ramp-pair.sh CONTROL_CHECKOUT CANDIDATE_CHECKOUT NEW_RESULTS_DIR
# Reserve the whole Linux host for this job, with one runner and no other builds.
set -euo pipefail
control=$(realpath "$1")
candidate=$(realpath "$2")
mkdir "$3"
out=$(realpath "$3")
unset VOLTS_BENCH_STRICT VOLTS_BENCH_READ_LOOPS
unset BROKER_CPUS PUBLISHER_CPUS VOLTS_BENCH_PACER_MODE VOLTS_BENCH_PACER_SPIN_US VOLTS_BENCH_PACER_PHASE
exec > >(tee "$out/run.log") 2>&1
set -x
uname -a
lscpu
taskset -pc $$
for tree in "$control" "$candidate"; do
    git -C "$tree" rev-parse HEAD
    (cd "$tree" && rustc -Vv && cargo build --release --locked -p volts-broker \
        --target-dir target --bin volts-broker --bin volts_stress_bench)
done

# Check the actual idle fraction after compilation, independent of stale load averages.
quiet() {
    python3 - <<'PY'
import time

def counters():
    with open("/proc/stat") as f:
        ticks = list(map(int, f.readline().split()[1:9]))
    return ticks[3], sum(ticks)

idle, total = counters()
time.sleep(2)
end_idle, end_total = counters()
fraction = (end_idle - idle) / (end_total - total)
print(f"host idle {fraction:.2%}")
if fraction < 0.95:
    raise SystemExit("Contended host, no qualification")
PY
}

failed=0
measure() {
    local bin="$1/target/release" dir="$out/$2"
    mkdir "$dir"
    (
        cd "$dir"
        cat /proc/loadavg /proc/stat > before.txt
        "$bin/volts_stress_bench" --broker "$bin/volts-broker" --quick \
            --scenarios views.join.churn,ramp.volatile.1sub --publishers 4 \
            --step-secs 0.5 --data-root . --json results.json --env-json environment.json \
            >report.md 2>stderr.log || echo "$?" > exit-code
        cat /proc/loadavg /proc/stat > after.txt
    )
    if [[ -e "$dir/exit-code" || ! -s "$dir/results.json" ]]; then
        failed=1
    fi
}

# Keep all observations. A failed control cannot qualify a candidate.
quiet
measure "$control" aa-1
measure "$control" aa-2
for i in 1 2 3 4; do
    quiet
    if (( i % 2 )); then
        measure "$control" "$i-A"
        measure "$candidate" "$i-B"
    else
        measure "$candidate" "$i-B"
        measure "$control" "$i-A"
    fi
done
exit "$failed"
