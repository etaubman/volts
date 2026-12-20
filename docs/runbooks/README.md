# Runbooks

Operational runbooks are introduced in later phases (F6+ recovery, F11 qualification).

F0 runbooks:

- **Offline verification:** `cargo run --locked -p volts-xtask -- verify --id V02`
- **Fixture digests:** `cargo run --locked -p volts-xtask -- fixtures digest`
- **C01 fail-closed report:** `cargo run --locked -p volts-xtask -- parity report --formats json,markdown`