# Qualification & benchmarking

All gates run through **`volts-xtask`** (offline after `cargo fetch`):

```bash
cargo run --locked -p volts-xtask --release -- verify --id <GATE_ID>
```

Unsupported IDs exit nonzero with a fail-closed message. Evidence artifacts land in `target/evidence/<GATE_ID>/` when the gate writes them.

## Core hygiene (every PR)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cd clients/typescript && npm run build && npm test
cd apps/console && npm run typecheck && npm run test && npm run build
```

## R6 production gates

| ID | What it proves |
|---|---|
| `R6_E2E` | Rows, views, policy epoch and queue counts survive restarts of a real broker process (`r6_restart_integration`, `r6_issue79_regressions`) |
| `R6_TAIL` | Subscription index correctness + tail latency vs naive + filter-exit fan-out |
| `R6_CHAOS` | Leader crash, rolling restart with fencing, disk pressure and resume on real broker processes (`r6_chaos_multiprocess`, `rolling_restart_fencing`) |
| `R6_SOAK` | Soak / RSS stability; every attempted publish must commit |
| `R6_SDK` | Cross-language wire conformance (toolchains optional locally; CI installs `mono-mcs`, `gcc`, `g++`) |
| `DESKTOP_ACCEPT` | Wire delivery: every subscriber's frames reconciled against the applied publishes, then the applied-ACK rate |

### Broker exits in `R6_E2E` and `R6_CHAOS`

Their restart tests stop and start `volts-broker` processes on the same data directory and read
back every published value. The rolling restart restarts the primary and the replica from disk,
promotes the replica, checks that the old primary refuses writers before and after its own
restart, and rejoins it as a replica. How each process ended (role, requested signal, exit code)
is in the evidence under `brokerExits`. A gate fails when a restart test recorded no restart or a
process asked to shut down exited with anything but 0.

### `DESKTOP_ACCEPT` accounting

Three subscribers (`orders`, `trades`, and a filtered `orders` view) read on their own sockets
for the whole run with `slowClient: disconnect`, so lag fails loudly instead of dropping. The
publisher pipelines publishes on one socket, then publishes one barrier per topic and waits
until every subscriber has the barrier. Every ACK or ERROR is classified by `rid` as applied,
rejected, duplicate, unknown or unacknowledged. Each subscriber's expected effects (an
`UPSERT` while a row matches, one `REMOVE` when it leaves the filter) are built from the
applied offsets and compared with what its socket delivered: missing, duplicate, unexpected
and out-of-order effects, a document that differs from the published one, `dseq` gaps, a missing
barrier, and any `ERROR` fail the gate with one line per subscriber. CI runs the gate on every VOLTS change.

### `DESKTOP_ACCEPT` scale knobs

| Environment | Min applied-ACK rate | Duration |
|---|---|---|
| Local default | 8,000/s | gate default (~15s) |
| CI (`CI` / `GITHUB_ACTIONS`) | 4,000/s | shortened |
| Full qualification (`VOLTS_FULL=1`) | 10,000/s | full duration |

```bash
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
```

Report only rates printed by the gate on **your** machine—do not cite fabricated benchmarks.

## Operator-facing gates (requested for R6 polish)

```bash
cargo run --locked -p volts-xtask --release -- verify --id U05
cargo run --locked -p volts-xtask --release -- verify --id U06
cargo run --locked -p volts-xtask --release -- verify --id U08
cargo run --locked -p volts-xtask --release -- verify --id P07
```

- **`U05`** — console / UI qualification (R1 evidence family).
- **`U06`** — hardened deployment & recovery drills (F9).
- **`U08`** — independent parity rerun (R5).
- **`P07`** — upgrade / soak / trace audit (`volts-qualify`).

## Release evidence bundles

```bash
cargo run --locked -p volts-xtask --release -- r1-evidence
cargo run --locked -p volts-xtask --release -- r3-evidence
cargo run --locked -p volts-xtask --release -- r4-evidence
cargo run --locked -p volts-xtask --release -- r5-evidence
cargo run --locked -p volts-xtask --release -- r4-release-bundle
```

## reference broker comparative work

| Gate | Native | External reference broker |
|---|---|---|
| `C01` | Capability matrix fail-closed report | `EXTERNAL_UNATTACHED` unless reference attached |
| `C02`–`C07` | Oracle / lab evidence | No fabricated head-to-head ratios |

```bash
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
# Optional, with licensed reference broker installed:
cargo run --locked -p volts-xtask -- parity inventory --reference ./private/reference.toml
```

## Fixture integrity

```bash
cargo run --locked -p volts-xtask -- fixtures digest
```

## Traceability

Requirement → test mapping: [`docs/traceability.csv`](../traceability.csv).