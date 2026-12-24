# Performance and benchmark methodology

Volts treats performance evidence as **measured gates**, not marketing numbers. Run benchmarks on hardware you control; cite only values your gate run printed.

## Suites overview

| Suite | Gate IDs | What it measures |
|---|---|---|
| Oracle characterize | `B01`–`B08` | In-process engine: pub/sub, fan-out, filters, deltas, snapshots, conflation |
| Desktop delivery | `DESKTOP_ACCEPT` | End-to-end WebSocket: applied ACK rate + per-subscriber frame reconciliation |
| Tail latency | `R6_TAIL` | Subscription index vs naive scan; p50–p99.99 delivery latency |
| Native perf lab | `C04` (parity) | Oracle lab scenarios (`volts-parity`) |
| Wave 9 hot-path budgets | `W9_HOTPATH` | In-workspace micro-benches: codec, router, fan-out coalesce, agent dispatch ([`WAVE9_LATENCY_BUDGETS.md`](WAVE9_LATENCY_BUDGETS.md)) |
| reference broker comparative | `C05` | Rejects head-to-head ratios without attached reference broker reference |

Entry point:

```bash
cd control-plane/volts
cargo run --locked -p volts-xtask --release -- verify --id B01
```

Evidence directories: `target/evidence/<GATE_ID>/` when the gate writes artifacts.

## Latency and before/after comparisons

`volts_stress_bench` reports use the schema `volts-stress-bench/v4`. Latency runs from the moment a
message was due to be sent until the subscriber has it, so time a publisher spends held back is
part of the result. Schema v3 measured latency the same way, so its reports can still be compared.
Older schemas started the clock at the actual send and cannot be compared with these.

Every load is announced before it starts as one manifest per publisher connection: topic, epoch,
first id, last id and count. The epoch is unique to the load and travels with the id in each
document. A subscriber accepts only ids in its manifests, and a case fails when an id is missing,
repeated, out of order, from another epoch, or arrives with a value other than the published one.
Snapshots, queries, replays, recovered brokers and replicas are compared key by key and value by
value. `tests/gate_negative_controls.rs` in `volts-broker` damages frames from a real broker in each
of these ways and requires the check to fail.

A percentile is reported only when the samples can tell it from the maximum: p50 takes 3 samples,
p90 10, p99 100 and p99.9 1,000. Otherwise the output reads `insufficient samples (n=…)` and the
JSON holds `null`. The `xtask` gates follow the same rule.

To compare two builds, run the same harness against both and check the second run against the first:

```bash
cargo build --release --locked -p volts-broker --bins --examples
target/release/volts_stress_bench --broker <old volts-broker> --scenarios 'ramp*' --json before.json
target/release/volts_stress_bench --scenarios 'ramp*' --json after.json --json-diff before.json
```

The second run fails when p99 or ingress is worse by more than `--diff-tolerance-pct` (25), except
for p99 increases below `--diff-floor-ms` (0.05), and when no comparison can be made. A case with too few samples for a p99 is compared by its
maximum.

Two examples in `volts-broker` measure what the harness does not:

| Example | What it shows |
|---|---|
| `writer_stalls -- <volts-broker>` | How long a steady writer waits for its acknowledgments while first-time filters, views, SQL and whole-topic snapshots are served from the same topic |
| `commit_costs` | Whether a commit gets dearer with groups, subscribers or ended filters that it does not touch |

## B01–B08 (characterize)

Implemented in `volts-model::bench` and invoked from `xtask` `f5_gates`.

| ID | Focus | Example output fields |
|---|---|---|
| B01 | Simple publish/commit path | `ratePerSec`, `events` |
| B02 | Fan-out aggregate deliveries | `fanout`, `aggregateDeliveries` |
| B03 | Many publishers / scheduler fairness | `publishers`, `eventsPerPublisher` |
| B04 | Keyed updates | keyed mutation rate |
| B05 | Filter evaluation | filter path cost |
| B06 | Delta delivery | delta characterize |
| B07 | Snapshot delivery | snapshot characterize |
| B08 | Conflation | conflation characterize |

Run all characterize gates:

```bash
for id in B01 B02 B03 B04 B05 B06 B07 B08; do
  cargo run --locked -p volts-xtask --release -- verify --id "$id"
done
```

### CI scaling

When `GITHUB_ACTIONS` or `VOLTS_CI=1`, bench workloads shrink (~50×) so CI stays bounded. **Do not** compare CI rates to local full-scale numbers.

## DESKTOP_ACCEPT (throughput)

Multi-subscriber WebSocket harness: three subscribers (`orders`, `trades`, filtered `orders`) with `slowClient: disconnect` so lag fails loudly.

| Environment | Min applied-ACK rate | Notes |
|---|---|---|
| Local default | 8,000/s | ~15s gate duration |
| CI | 4,000/s | Shortened |
| `VOLTS_FULL=1` | 10,000/s | Full qualification duration |

```bash
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
```

The gate prints the **actual** rate; use that number in reports.

## R6_TAIL (p50 / p99 / tail)

Compares indexed subscription delivery against a naive baseline on the same workload. Output includes microsecond-scale percentiles (reported as ns/1000 in JSON/markdown evidence):

| Statistic | Meaning |
|---|---|
| p50 | Median delivery latency |
| p99 | 99th percentile |
| p99.9 / p99.99 | Tail for slow-consumer and index regressions |

Failure: indexed p99.99 more than **2×** naive tail (`R6_TAIL` bail).

```bash
cargo run --locked -p volts-xtask --release -- verify --id R6_TAIL
```

Topology logged via `volts_instrument::discover_topology` at broker boot — record CPU/NUMA context beside evidence.

## Soak and chaos (stability, not peak RPS)

| Gate | Purpose |
|---|---|
| `R6_SOAK` | RSS stability; every attempted publish must commit |
| `R6_CHAOS` | Multi-process fault injection and rolling restart; records every broker exit |
| `P07` | Upgrade / soak / trace audit (`VOLTS_SOAK_HOURS`, optional `VOLTS_SOAK_FULL=1`) |

See [`SOAK-AND-CHAOS.md`](SOAK-AND-CHAOS.md).

## reference broker bench driver (optional)

`volts_stress_bench` binary supports HA and replication scenarios with env-tuned WAL (used in tests). Not a substitute for `B01`–`B08`; use for integration-style replication characterize.

## Measurement pitfalls (avoid bogus numbers)

1. **Cold vs warm JVM/OS** — First run after boot can skew; warm up with discarded iterations when hand-rolling microbenches.
2. **CI vs laptop** — Always label `VOLTS_CI` / `GITHUB_ACTIONS` / `VOLTS_FULL` in evidence.
3. **Debug builds** — Use `--release` for `volts-xtask verify` and broker binaries.
4. **Concurrent admin traffic** — Heavy `/admin/v1/sql` during throughput tests depresses ACK rates.
5. **Disk sync mode** — `VOLTS_WAL_SYNC_MODE` changes durable latency; note mode in startup diagnostics.
6. **Memory profile** — `desktop-8g` vs CI defaults changes queue depths and retention (`VoltsMemoryProfile`).
7. **Do not cite reference broker ratios** without `C05` evidence and attached reference install (`EXTERNAL_UNATTACHED` otherwise).

## Reproduce before/after a change

```bash
cd control-plane/volts
cargo run --locked -p volts-xtask --release -- verify --id B01
cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
cargo run --locked -p volts-xtask --release -- verify --id R6_TAIL
```

Store `target/evidence/` artifacts with your PR description when touching hot paths.

## Traceability

Requirement mapping: [`traceability.csv`](traceability.csv) rows for `P01`, `B01`–`B08`, `R6_TAIL`, `DESKTOP_ACCEPT`.