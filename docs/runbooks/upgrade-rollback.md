# Upgrade, downgrade, and rollback (F11 / V24)

## Supported upgrade

1. Record the current binary or image digest, configuration, generation and per-topic offsets. Retain a way to launch the exact current release.
2. Run `cargo run --locked -p volts-xtask --release -- verify --id V24` for the upgrade fixtures. Rehearse the actual change on an isolated [backup copy](recovery.md#backup-and-restore), including metadata migration where applicable.
3. Pause publishers, drain sessions, stop the broker and take a final cold backup. Preserve that backup before starting the candidate on a separate copy.
4. Check `/startupz` for the expected generation and durability. Confirm `/readyz`, per-topic recovery, offsets, permissions and a representative snapshot. Verify writer ownership and replica health before routing traffic.

## Downgrade

- **Unsupported** if storage `format_version` or cluster metadata V2 would move backward.
- **Unsupported** as an in-place downgrade after the first transaction. Segment version `65537` requires a transaction-aware reader. Export and restore into a fresh generation, or restore the pre-upgrade backup. See [ADR 0006](../adr/0006-transaction-journal.md).
- If downgrade is required, restore from a backup taken on the target release (see `recovery.md`).

## Soak / endurance (P07)

```bash
# CI-scale (default in GitHub Actions)
cargo run --locked -p volts-xtask --release -- verify --id P07

# Simulate 72 hours of workload in the harness
VOLTS_SOAK_HOURS=72 cargo run --locked -p volts-xtask --release -- verify --id P07
```

## Disaster recovery rehearsal

Time a restore onto an empty volume with the original release and configuration. Compare recovered offsets, rows and digests against the recorded backup point. The [recovery runbook](recovery.md) covers the independent checks.

## Rollback procedure

1. Pause clients and stop the candidate. Preserve its state and logs.
2. Identify writes accepted since the backup. Plan how to reconcile them before reverting.
3. Restore the old binary, configuration and complete pre-upgrade backup onto a fresh volume. Keep other writers fenced.
4. Repeat the startup checks above. Resume writes only after resolving any differences.

## Evidence paths

| Gate | Path |
|---|---|
| V24 | `target/evidence/V24/manifest.json` |
| P07 | `target/evidence/P07/manifest.json` |
| R4 bundle | `target/release-bundle/manifest.json` |
