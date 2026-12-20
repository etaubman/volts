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
| `R6_E2E` | Broker integration tests (`r6_restart`, `r6_issue79` patterns) |
| `R6_TAIL` | Subscription index correctness + tail latency vs naive + filter-exit fan-out |
| `R6_CHAOS` | Multi-process chaos harness |
| `R6_SOAK` | Soak / RSS stability |
| `R6_SDK` | Cross-language wire conformance (toolchains optional locally; CI installs `mono-mcs`, `gcc`, `g++`) |
| `DESKTOP_ACCEPT` | End-to-end publish/ack sustained rate + duplicate detection |

### `DESKTOP_ACCEPT` scale knobs

| Environment | Min publish/ack rate | Duration |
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