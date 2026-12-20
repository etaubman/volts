# Volts

**Volts** is a standalone, open-source Rust messaging and live state engine: an open alternative to commercial messaging brokers. It delivers the broker, SDKs, a first-party operations UI, a self-contained seeded demo, a conformance suite, a differential reference broker adapter and a reproducible performance laboratory in one independent repository.

> **Naming note.** The requirements specification was drafted under the working product name **Flux**. The project name is now **Volts**, which supersedes "Flux". The specification is committed verbatim in [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md), so it still says "Flux" and uses `flux-*` crate names, the `flux.json.v1` subprotocol and `flux-server` commands. Treat every occurrence of "Flux" there as **Volts** until the owner ratifies naming in an ADR.

## What it must do

- Sustain at least **10,000 unique logical events/s** at both backend publication and UI application over the same continuous interval, with **zero valid steady-state loss** (APP-02, P01).
- Maintain live keyed state (state of the world) with filtered subscriptions, atomic snapshot plus live handoff, out-of-focus removals, bounded replay, deltas, conflation, timestamps, sequence numbers, reconnect and explicit gaps.
- Run with no trader desktop, external application, external database, sibling checkout or licensed service. Only the separate side-by-side reference broker qualification job needs an authorized reference reference broker installation.

## Release roadmap

| Release | Scope | Key exits |
|---|---|---|
| **R0 · Executable Contract** | Deterministic reference engine, schemas, traces, benchmark accounting (F0) | V02, hand-worked trace, offline CI |
| **R1 · Standalone Preview** | Single node, JSON over WebSocket, synthetic generator, live state, filters, atomic snapshot, bounded memory replay, TS client, inspector, built-in console and seeded demo (F1–F3) | V01, V03–V12, P01–P03, U01–U05 |
| **R2 · Durable Single Node** | Journal, restart, indexed queries, deltas, conflation, versioned history, binary transport and operational controls (F4–F7) | V13–V19, P04–P05 |
| **R3 · Analytics & Service Operation** | Incremental views, queues, policy enforcement, hardened deployment and recovery drills (F8–F9) | V20–V22, P06, U06 |
| **R4 · Replicated Service** | Consensus, failover, migration and native qualification (F10–F11) | V23–V24, P07, U07 |
| **R5 · Comparative reference broker Parity Release** | Reproducible reference parity matrix, gap closures, head-to-head evidence and independent rerun (F12) | C01–C07, G01–G06, U08 |

R4 is the native engineering milestone. R5 is the mandatory comparative release.

## Documentation

- [Requirements, architecture and implementation plan](docs/REQUIREMENTS.md) (Draft 1.1, verbatim; drafted as "Flux")
- [Engineering Addendum 01 (X01–X15)](docs/ADDENDUM-01.md) (verbatim; drafted as "Flux"). Apply alongside the requirements: it adds engineering contracts X01–X15, sequenced across F0–F12, and is tracked in [`docs/traceability.csv`](docs/traceability.csv). Base SHA-256 `862d2ba8…cd9693` matches `docs/REQUIREMENTS.md` exactly.
- [First assignment (Section 21)](docs/REQUIREMENTS.md#21-first-assignment): implement F0 only. Tracked as the first issue in milestone R0.

Work is tracked in [Issues](https://github.com/etaubman/volts/issues) and [Milestones](https://github.com/etaubman/volts/milestones).

## License

Apache-2.0 is *proposed* for original code in the specification. The owner has not yet decided the license. No license is granted until that decision is recorded.

## R0 developer commands (offline)

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run --locked -p volts-xtask -- verify --id V02
cargo run --locked -p volts-xtask -- fixtures digest
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
```

Agent instructions: [`AGENTS.md`](AGENTS.md).
