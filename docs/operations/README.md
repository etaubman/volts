# Operations & production

| Guide | Purpose |
|---|---|
| [Deployment & configuration](deployment.md) | Profiles, TLS/mTLS, RBAC, CORS, containers |
| [Metrics & observability](metrics.md) | `/metrics` JSON, suggested alerts, Grafana hints |
| [Qualification & benchmarking](qualification.md) | Every `volts-xtask verify --id …` gate, evidence paths |
| [Operator runbooks](runbooks.md) | Startup/shutdown, backup, failover, tuning, troubleshooting |
| [Durable recovery](../runbooks/recovery.md) | Journal + checkpoint PITR |
| [Upgrade / rollback](../runbooks/upgrade-rollback.md) | R4 qualification packaging |
| [Multi-site DR](../runbooks/multi-site-dr.md) | X13 drills |

Native qualification never fabricates reference broker measurements. External reference broker comparison status is **`EXTERNAL_UNATTACHED`** unless you attach a licensed reference binary and set `REFERENCE_ENDPOINT` (see [reference broker coverage matrix](../COVERAGE-MATRIX.md)).