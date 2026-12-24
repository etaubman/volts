# Soak, benchmarks, and multi-process chaos (R6.2)

## Hardware baseline (reference)

| Item | CI default (`ubuntu-latest`) | Full scale (`VOLTS_FULL=1`) |
|---|---|---|
| vCPU | 2–4 (GitHub-hosted) | Operator hardware |
| RAM | 7 GB | ≥ 16 GB recommended |
| Storage | `tmpfs` / SSD workspace | Local SSD with fsync |
| OS | Linux 6.x | Linux 6.x |

Record your host with:

```bash
cargo run --locked -p volts-xtask --release -- verify --id R6_SOAK
# evidence: target/evidence/R6_SOAK/
```

## Gates

| Gate | Purpose |
|---|---|
| `R6_CHAOS` | Multi-process 3-node file-lock cluster, `SIGKILL` leader and restart it from disk, rolling restart with epoch fencing, disk pressure, bookmark `RESUME`; broker exit codes are in the evidence |
| `R6_SOAK` | Sustained publish soak with p50/p99/p99.9/p99.99 and RSS growth bounds |
| `R6_SDK` | C/C++/Python/Java/C# wire conformance matrix |

## Reproduction

```bash
cargo build -p volts-broker --release --locked
cargo test -p volts-broker --test r6_chaos_multiprocess --test rolling_restart_fencing --release --locked -- --nocapture --test-threads=1

export VOLTS_FULL=1   # optional full-scale soak (longer)
cargo run --locked -p volts-xtask --release -- verify --id R6_CHAOS
cargo run --locked -p volts-xtask --release -- verify --id R6_SOAK
cargo run --locked -p volts-xtask --release -- verify --id R6_SDK
```

Binary name `voltsd` is an alias of `volts-broker` for operator docs.

## Regression thresholds

| Metric | CI threshold | Notes |
|---|---|---|
| `R6_SOAK` RSS ratio | ≤ 200% | median-first-half vs median-second-half on harness |
| `R6_TAIL` indexed p99.99 | ≤ 20× naive | unchanged batch-1 gate |
| `R6_CHAOS` failover | new leader within ~8s | file-lock election |

## Rollback

- Cluster: stop extra `voltsd` processes; run single-node broker without `--cluster-dir`.
- Native SDKs: remove `volts-ffi` / `clients/{c,cpp,python,java,csharp}` from deployment; Rust + TypeScript clients unchanged.
- Evidence under `target/evidence/R6_*` is diagnostic only.