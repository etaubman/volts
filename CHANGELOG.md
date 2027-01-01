# Changelog

Release notes for each tag are in [`docs/releases/`](docs/releases/).

## v0.2.0 (draft, not tagged)

See [docs/releases/v0.2.0.md](docs/releases/v0.2.0.md).

- Opt-in Desk Performance switches, all off by default. `--dx-commit-wake` moves ordinary `SUBSCRIBE_QUERY` and `SUBSCRIBE_CHANGES` workers from the 20 ms poll to a commit signal.
- `--multi-topic-publish`, `--dx-view-batches`, `--dx-share-plans` and `--dx-plan-shadow` are reserved or diagnostics-only in this revision.
- VOLTS Connect F00–F06 in a separate `connect/` workspace. No external adapter ships.
- Track B with `--dx-commit-wake`: sparse p99 86.7% lower (descriptive only, 40 samples per arm per round), backlog drain PASS, missed last write PASS. Changed-row display p99 is still FAIL (905 vs 901 ms).
- No default changes in this draft.

## v0.1.4

See [docs/releases/v0.1.4.md](docs/releases/v0.1.4.md).
