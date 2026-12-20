# Upgrade, downgrade, and rollback (F11 / V24)

## Supported upgrade

1. Quiesce clients (drain WebSocket sessions).
2. Stop `volts-broker` on each node (`SIGTERM`).
3. Replace binaries with the R4 bundle from `cargo run --locked -p volts-xtask --release -- r4-release-bundle`.
4. Verify cluster metadata parses and migrates V1→V2 if present:
   `cargo run --locked -p volts-xtask --release -- verify --id V24`
5. Start brokers and confirm `/metrics` `recovery_status=clean`.

## Downgrade

- **Unsupported** if storage `format_version` or cluster metadata V2 would move backward.
- If downgrade is required, restore from a backup taken on the target release (see `recovery.md`).

## Soak / endurance (P07)

```bash
# CI-scale (default in GitHub Actions)
cargo run --locked -p volts-xtask --release -- verify --id P07

# Operator 72 h profile (time-compressed harness unless VOLTS_SOAK_FULL=1)
VOLTS_SOAK_HOURS=72 cargo run --locked -p volts-xtask --release -- verify --id P07
```

## Disaster recovery rehearsal

Included in `V24`: independent archive restore on a clean volume. For production:

1. Copy verified backup tree (`docs/runbooks/recovery.md`).
2. Start on clean host with matching generation.
3. Compare `state_digest` to backup manifest.

## Rollback procedure

1. Stop traffic and brokers.
2. Restore prior image digests from `target/release-bundle/manifest.json` (previous release artifact).
3. Restore partition directory from last checkpoint before upgrade.
4. Run `verify --id V17` and `verify --id V24` on staging before re-admitting traffic.

## Evidence paths

| Gate | Path |
|---|---|
| V24 | `target/evidence/V24/manifest.json` |
| P07 | `target/evidence/P07/manifest.json` |
| R4 bundle | `target/release-bundle/manifest.json` |