# Runbooks

| Runbook | Phase |
|---|---|
| [recovery.md](recovery.md) | F6–F7 durable single-node recovery |

| Runbook | Phase |
|---|---|
| [recovery.md](recovery.md) | R2 durable recovery |
| [upgrade-rollback.md](upgrade-rollback.md) | R4 F11 upgrade / soak / rollback |
| [multi-site-dr.md](multi-site-dr.md) | R4 X13 multi-site DR |

F0 runbooks:

- **Offline verification:** `cargo run --locked -p volts-xtask -- verify --id V02`
- **Fixture digests:** `cargo run --locked -p volts-xtask -- fixtures digest`
- **C01 fail-closed report:** `cargo run --locked -p volts-xtask -- parity report --formats json,markdown`