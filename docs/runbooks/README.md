# Runbooks

Phase-specific operator procedures. For deployment profiles, metrics, and R6 qualification gates, start at [`docs/operations/README.md`](../operations/README.md).

| Runbook | Phase |
|---|---|
| [recovery.md](recovery.md) | R2 durable single-node recovery |
| [upgrade-rollback.md](upgrade-rollback.md) | R4 F11 upgrade / soak / rollback |
| [multi-site-dr.md](multi-site-dr.md) | R4 X13 multi-site DR |

## Offline verification (F0+)

```bash
cargo run --locked -p volts-xtask -- verify --id V02
cargo run --locked -p volts-xtask -- fixtures digest
cargo run --locked -p volts-xtask -- parity report --formats json,markdown
```

## Consolidated operator flows

Daily startup, backup, failover, and troubleshooting: [`docs/operations/runbooks.md`](../operations/runbooks.md).