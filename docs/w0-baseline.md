# Durability qualification baseline

The F19/F20 reference for this campaign is main at
`cb604be31678ef4109e52029e67d9b9ed4353c51` including #552, with Git blob
`791025a4a4dbbd8c4fcd99700a3177009bb947c9` for Cargo.lock.
The untouched storage library ran 80 tests successfully with one ignored
on x86_64-pc-windows-msvc, Rust 1.88.0, using
`cargo test --locked -p volts-storage --lib`.

The f18 milestone in #166 had no separate accepted build. For historical
reference, v0.1.0 (`72bd1fe397e17005128c63aac10bd62061d154ed`) includes
#163, #164, #175, #178, #179, #183 and #184 plus branch tip `bde00f7`.
That tag also includes #187 and #188, so it cannot isolate the cost of
those changes. Use the frozen post-#552 revision above for this campaign.

## Measuring route selection

Build the broker with `--features route-counters` and sample
`volts_storage::routes` in the benchmark process. Subtract each static's
`counts()` before a run from its value after draining. Report selected
divided by the sum of selected and fallback, leaving an empty sum undefined.
Use a dedicated process because totals include all topics and threads.

| Static | Selected | Fallback |
| --- | --- | --- |
| OWNER_BATCH | multiple runs drained together | one run |
| DIRECT_DELIVERY | direct slot selected | no direct slot selected |
| DEFERRED_WAL | frame stays buffered | immediate drain |
| DIRECT_REPLAY | direct capture used | memory capture attempted |

Delivery counts selection before queue admission. These are decisions,
not completed messages. The feature gates both counters and call sites
at compile time. New I/O plans and forced exits exist only in storage
unit tests. Run `cargo test --locked -p volts-storage --lib --features route-counters`
for the counter, one-shot write, delay and subprocess checks.

For each of volts-storage and volts-broker, emit a library with
`cargo rustc --locked --lib -p <package> -- --emit=llvm-ir=default.ll -Cdebuginfo=0 -Ccodegen-units=1`.
Repeat with `--features route-counters` before `--` and a different
output path. On Windows both default modules had no counter symbols or
record calls. The enabled broker referenced the three broker selections
and the enabled storage module contained all four statics. This checks
that the disabled build omits the instrumentation. It cannot bound timing
variation between independently built executables.

## Strict A/A observation on the frozen reference

[All six runs](w0-aa.json) used the identical uninstrumented release executable
on one Windows host, alternating AB, BA, AB. Each reported 3,000 durable
receipts and 3,000 observations with zero reported gaps or duplicate IDs.
All failed the existing fixed-rate gate. Reader p99 ranged from 18.688 to
2,228.224 ms. The host also ran development work during this experiment.
Keep the result invalid for tuning and retain all adverse runs. No W1
candidate or stage attribution is supported by this observation.

Reproduce from the reference revision in PowerShell with an unused work directory.

```powershell
cargo build --locked --release -p volts-broker --bin volts-broker --bin volts_stress_bench
$env:VOLTS_BENCH_STRICT='1'
node scripts/paired-bench.mjs --rounds 3 --a-broker target/release/volts-broker.exe --b-broker target/release/volts-broker.exe --bench target/release/volts_stress_bench.exe --scenarios ramp.durable.1sub --focus-case ramp.durable.1sub --modes durable --subs 1 --steps 1000 --step-secs 3 --out-json target/aa.json --out-md target/aa.md --work-dir target/aa
```

## Linux repeatability check

Each series used one unchanged pair of release binaries in a Linux
container on the same development host with CPUs 16–23 and no external
network. The order was A1 B1 B2 A2 A3 B3. Both sides used the same
executable. The CPU set limits placement without reserving cores.

| Duration per step | Durable and observed | Steps passing | Reader p99 range |
| --- | --- | --- | --- |
| [3 seconds](w0-aa-linux-3s.json) | 18,000 | 4/6 | 0.568–129.024 ms |
| [15 seconds](w0-aa-linux-15s.json) | 90,000 | 1/6 | 0.752–344.064 ms |

The short series overlapped workspace testing. The longer series ran
after that job ended. Both had zero reported gaps, duplicates, unresolved
writes or drops. Both failed repeatability at the existing 5 ms gate.
Defer W1 comparisons until controls are repeatable and matched stage
measurements can attribute the delay.

Run inside the container with binaries built from the reference revision.
Keep per-run exit codes and inspect every case even when a step fails.

```sh
for seconds in 3 15; do
  for id in a1 b1 b2 a2 a3 b3; do
    code=0
    VOLTS_BENCH_STRICT=1 ./volts_stress_bench --broker "$PWD/volts-broker" \
      --label "$id" --json "$seconds-$id.json" --scenarios ramp.durable.1sub \
      --modes durable --subs 1 --steps 1000 --step-secs "$seconds" || code=$?
    echo "$seconds $id exit $code"
  done
done
```

### Affinity control

On the verification host the same Linux test executable passed
`cpu_layout_reads_smt_groups_from_sysfs_when_present` with
`taskset -c 0-7` and failed with `taskset -c 16-23`. Both masks exposed
eight CPUs. The affinity reader in the frozen revision checks IDs below
the available CPU count, so it can report an empty list for the latter
mask. This finding alone does not explain the observed latency.

[Six more 15-second runs](w0-aa-linux-15s-zero.json) repeated the command
above with only the 15-second duration and container CPUs 0–7. The binary
hashes match the earlier series. All 90,000 durable receipts matched the
observation counts with zero reported drops, duplicates, gaps or unresolved
writes. Three of six steps passed. The reader p99 range was 0.424–111.616 ms.
Each of the three pairs contained one failed step. Keep the W1 comparison
deferred even with a CPU mask the affinity reader recognizes.
