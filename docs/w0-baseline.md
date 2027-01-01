# Durability qualification baseline

The F19/F20 reference for this campaign is main at
`cb604be31678ef4109e52029e67d9b9ed4353c51` including #552, with Git blob
`791025a4a4dbbd8c4fcd99700a3177009bb947c9` for Cargo.lock.
The untouched storage library ran 80 tests successfully with one ignored
on x86_64-pc-windows-msvc, Rust 1.88.0, using
`cargo test --locked -p volts-storage --lib`.
The fetched tags do not identify the accepted f18 revision in #166.
This freeze cannot establish historical A/A repeatability. Keep that
comparison pending until the accepted build can be identified.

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
