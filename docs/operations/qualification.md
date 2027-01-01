# Qualification & benchmarking

Run the numbered release checks through **`volts-xtask`** from the repository root. Replace `V01` with the ID of the check you need.

```bash
cargo run --locked -p volts-xtask --release -- verify --id V01
```

Unsupported IDs exit nonzero with a fail-closed message. Evidence artifacts land in `target/evidence/<GATE_ID>/` when the gate writes them.

## Core hygiene (every PR)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
./scripts/test-sdks.sh
(cd apps/console && npm ci && npm run typecheck && npm run coverage && npm run build)
```

The [example guide](../../examples/README.md) lists the toolchains for the live SDK tests. Check the [website and Markdown exports](../website.md#check-the-site) whenever an example changes. The first run downloads dependencies. The separate `R6_SDK` check exercises the golden binary fixture. Its optional language checks can be skipped when a compiler is missing.

GitHub Actions runs the same commands in `.github/workflows/ci.yml`. A superseded pull request run is cancelled; pushes to `main` are not. Docs-only or website-only pull requests skip the Rust, SDK and verify jobs and still run `frontend`. A pull request whose base is not `main` runs `rust-lint`, plus `frontend` when website or docs files changed, and skips the heavy jobs. Retargeting that pull request to `main` runs the full suite.

## Coverage

Run these checks from the repository root on Linux. For Rust coverage, install the LLVM tools for the pinned toolchain and [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov) (tested with 0.9.4).

```bash
rustup component add llvm-tools-preview
./scripts/test-rust-coverage.sh
COVERAGE=1 ./scripts/test-sdks.sh
npm ci --prefix apps/console
npm --prefix apps/console run coverage
```

The Rust script clears prior workspace coverage artifacts, measures the test suite and writes `target/llvm-cov/html/index.html`. Set `EXTENDED=1` to include the longer loopback workloads for replay, transport, queries, journal recovery and other broker operations. Their assertions check delivery and report contents. Run `cargo test --workspace --lib --locked -- --ignored` for the four optional library checks. Use release builds for performance measurements. The ordinary Cargo run also checks doctests.

The SDK check runs all live examples first. Each client suite then tests protocol behavior on its own, including malformed frames and disconnects. Use Python 3.11 or newer and GCC with gcov for the native tests. The coverage option installs its Python, Java and .NET reporting tools locally under `target/`.

| Component | Measurement and output |
|---|---|
| Rust client and C ABI | LLVM line, region and function summary in the terminal, with a separate build under `target/sdk-llvm-cov/` |
| C and C++ | gcov results in `target/native-tests/native.gcov`. The C driver calls the Rust ABI. The C++ wrapper has its own result. |
| TypeScript | Node.js 24 V8 report for compiled client modules in the terminal |
| Python | Statement and branch report at `target/coverage/python/html/index.html` |
| Java | JaCoCo report at `target/coverage/java/html/index.html` for the client JAR |
| C# | Coverlet report at `target/coverage/csharp/coverage.xml` for the client assembly |
| Operations Console | Vitest V8 report at `apps/console/coverage/index.html`, including the worker and application entry point |

The SDK check builds the TypeScript package that the console imports. CI checks the console coverage thresholds and runs the [guide browser tests](../website.md#check-the-site). Each tool counts code differently. Compare results within the same suite and keep live interoperability checks separate from code coverage.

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
barrier, and any `ERROR` fail the gate with one line per subscriber. CI runs the gate on every Volts change.

### `DESKTOP_ACCEPT` scale knobs

| Environment | Min applied-ACK rate | Duration |
|---|---|---|
| Local default | 8,000/s | gate default (~15s) |
| CI (`CI` / `GITHUB_ACTIONS`) | 4,000/s | shortened |
| Full qualification (`VOLTS_FULL=1`) | 10,000/s | full duration |

```bash
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
```

Report the measured rate alongside the machine, workload, broker revision and profile. The table lists pass thresholds.

## Operator checks

```bash
cargo run --locked -p volts-xtask --release -- verify --id U05
cargo run --locked -p volts-xtask --release -- verify --id U06
cargo run --locked -p volts-xtask --release -- verify --id U08
cargo run --locked -p volts-xtask --release -- verify --id P07
```

- **`U05`** — console / UI qualification (R1 evidence family).
- **`U06`** — hardened deployment & recovery drills (F9).
- **`U08`** — independent parity rerun (R5).
- **`P07`** — [simulated soak duration](../LIMITATIONS.md), upgrade and trace audit (`volts-qualify`).

## Release evidence bundles

```bash
cargo run --locked -p volts-xtask --release -- r1-evidence
cargo run --locked -p volts-xtask --release -- r3-evidence
cargo run --locked -p volts-xtask --release -- r4-evidence
cargo run --locked -p volts-xtask --release -- r5-evidence
cargo run --locked -p volts-xtask --release -- r4-release-bundle
```

## Comparison with a reference broker

| Gate | Native | Reference broker |
|---|---|---|
| `C01` | Capability matrix fail-closed report | `EXTERNAL_UNATTACHED` unless reference attached |
| `C02`–`C07` | Oracle / lab evidence | No fabricated head-to-head ratios |

```bash
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
# Optional inventory for a separately configured reference broker
cargo run --locked -p volts-xtask -- parity inventory --reference ./private/reference.toml
```

## Fixture integrity

```bash
cargo run --locked -p volts-xtask -- fixtures digest
```

## Traceability

Requirement → test mapping: [`docs/traceability.csv`](../traceability.csv).

## Feature coverage

| Area | Volts (native gates) | Evidence |
|---|---|---|
| SOW + filters + OOF | `V06`–`V10`, `C02` | Oracle-verified. Reference broker `EXTERNAL_UNATTACHED`. |
| Durable journal / recovery | `V17`–`V19`, `P05` | Oracle-verified |
| Views / joins / SQL admin | `V20`–`V22`, `U06` | Oracle-verified |
| Queues / policy | `V21`–`V22`, `X08` | Oracle-verified |
| HA / consensus | `V23`, `X13`–`X14` | Oracle-verified |
| Console + qualification | `U05`, `R6_*`, `P07`, `V24` | SDK comparison requires a reference broker |
| Comparative perf ratios | `C04` lab | `C05` requires measured reference results |

See the [full coverage matrix](../COVERAGE-MATRIX.md) or its [JSON source](../../spec/v1/coverage-matrix.json).

## Release roadmap

| Release | Scope | Key exits |
|---|---|---|
| **R0** | Contracts, oracle, fixtures, offline CI | `V02`, traceability |
| **R1** | Single-node WS broker, sim, console shell, demo | `V01`–`V12`, `P01`–`P03`, `U01`–`U05` |
| **R2** | Durable journal, binary transport | `V13`–`V19`, `P04`–`P05` |
| **R3** | Views, queues, policy, SQL admin | `V20`–`V22`, `P06`, `U06` |
| **R4** | Raft, qualification packaging | `V23`–`V24`, `P07`, `U07` |
| **R5** | Coverage matrix and gap closure | `C01`–`C07`, `G01`–`G06`, `U08` |
| **R6** | Production hardening, console completion, tail/chaos/soak/SDK gates | `R6_E2E`, `R6_TAIL`, `R6_CHAOS`, `R6_SOAK`, `R6_SDK`, `DESKTOP_ACCEPT` |
