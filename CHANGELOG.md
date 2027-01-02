# Changelog

Release notes for each tag are in [`docs/releases/`](docs/releases/).

## v0.2.0 (2027-01-01)

See [docs/releases/v0.2.0.md](docs/releases/v0.2.0.md).

- Opt-in Desk Performance switches, all off by default. `--dx-commit-wake` moves ordinary `SUBSCRIBE_QUERY` and `SUBSCRIBE_CHANGES` workers from the 20 ms poll to a commit signal.
- `--multi-topic-publish` stages eligible volatile publishes by topic (P04, #297); dispatch is still serial and no throughput benefit is claimed.
- Track D P15 (#292) adds a shared ranked evaluator as a shadow oracle; private evaluators stay authoritative.
- `--dx-view-batches`, `--dx-share-plans` and `--dx-plan-shadow` are reserved or diagnostics-only in this revision.
- VOLTS Connect F00–F06 in a separate `connect/` workspace. No external adapter ships.
- Track B with `--dx-commit-wake`: on an i9-13900KF, sparse p99 97.7% lower (20.492 to 0.466 ms) and mixed p99 0.016× control; on a 4-CPU cloud guest, sparse p99 86.7% lower. Descriptive only, 40 samples per arm per round. Backlog drain and missed last write PASS. Changed-row display p99 fails in both arms; see known issues. Baseline rate gates fail; pooled p99, reader age, repair and drain are not yet measured.
- `scripts/paired-bench.mjs` reports separate validity, correctness, load and latency verdicts and can rescore saved results (Q01, #310).
- No default changes.

## v0.1.4

See [docs/releases/v0.1.4.md](docs/releases/v0.1.4.md).
