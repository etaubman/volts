# Operations & production

| Guide | Purpose |
|---|---|
| [Demo cold-start runbook](../OPERATOR_RUNBOOK.md) | `--demo`, health, seed/reset, shutdown, recovery |
| [Security & auth](../SECURITY_AND_AUTH.md) | TLS, tokens, prod hardening, secret handling |
| [Config reference](../CONFIG_REFERENCE.md) | CLI flags, env vars, defaults, validation |
| [Performance benchmarks](../PERFORMANCE_BENCHMARKS.md) | B01–B08, DESKTOP_ACCEPT, R6_TAIL methodology |
| [Protocol reference](../wire-examples.md) | SOW wire semantics and examples |
| [Wave 6 AI wiring](../WAVE6_AI_WIRING.md) | Live AI topic channels and demo seeding |
| [Deployment & configuration](deployment.md) | Profiles, TLS, RBAC, CORS, containers |
| [Metrics & observability](metrics.md) | `/metrics` JSON, suggested alerts, Grafana hints |
| [Qualification & benchmarking](qualification.md) | Every `volts-xtask verify --id …` gate, evidence paths |
| [Operator runbooks](runbooks.md) | Startup/shutdown, backup, failover, tuning, troubleshooting |
| [Durable recovery](../runbooks/recovery.md) | Cold backup, journal recovery and restore verification |
| [Upgrade / rollback](../runbooks/upgrade-rollback.md) | Release rehearsal, downgrade limits and rollback |
| [Multi-site DR](../runbooks/multi-site-dr.md) | Writer fencing, replica promotion and failback |

Native checks use the independent oracle. The [coverage matrix](../COVERAGE-MATRIX.md) records **`EXTERNAL_UNATTACHED`** when no reference broker is attached.
