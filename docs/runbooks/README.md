# Runbooks

| Runbook | Phase |
|---|---|
| [recovery.md](recovery.md) | F6–F7 durable single-node recovery |

Additional runbooks (F11 qualification) land in later phases.

F0 runbooks:

- **Offline verification:** `cargo run --locked -p volts-xtask -- verify --id V02`
- **Fixture digests:** `cargo run --locked -p volts-xtask -- fixtures digest`
- **C01 fail-closed report:** `cargo run --locked -p volts-xtask -- parity report --formats json,markdown`