# Operations & production

| Guide | Purpose |
|---|---|
| [Demo cold-start runbook](../OPERATOR_RUNBOOK.md) | `--demo`, health, seed/reset, shutdown, recovery |
| [Security & auth](../SECURITY_AND_AUTH.md) | TLS, tokens, prod hardening, secret handling |
| [Config reference](../CONFIG_REFERENCE.md) | CLI flags, env vars, defaults, validation |
| [Performance benchmarks](../PERFORMANCE_BENCHMARKS.md) | B01–B08, DESKTOP_ACCEPT, R6_TAIL methodology |
| [Protocol reference](../wire-examples.md) | SOW wire semantics and examples |
| [AI SOW topics](../AI_SOW_TOPICS.md) | Agent Fleet + `td.*` catalog |
| [Deployment & configuration](deployment.md) | Profiles, TLS, RBAC, CORS, containers |
| [Metrics & observability](metrics.md) | `/metrics` JSON, suggested alerts, Grafana hints |
| [Qualification & benchmarking](qualification.md) | Every `volts-xtask verify --id …` gate, evidence paths |
| [Operator runbooks](runbooks.md) | Startup/shutdown, backup, failover, tuning, troubleshooting |
| [Durable recovery](../runbooks/recovery.md) | Journal + checkpoint PITR |
| [Upgrade / rollback](../runbooks/upgrade-rollback.md) | R4 qualification packaging |
| [Multi-site DR](../runbooks/multi-site-dr.md) | X13 drills |

Native qualification never fabricates reference broker measurements. External reference broker comparison status is **`EXTERNAL_UNATTACHED`** unless you attach a licensed reference binary and set `REFERENCE_ENDPOINT` (see [reference broker coverage matrix](../COVERAGE-MATRIX.md)).
