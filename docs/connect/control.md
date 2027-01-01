# Connect F07 operations API

[`connect/crates/control`](../../connect/crates/control) is the local operations plane. Mutations stay off until `mutations_enabled` is set. The listener bind must be loopback.

## Rules

- Viewer, editor, operator, investigator, recovery-admin and monitor roles are separate. Pause and resume need operator. Secret rotation and TLS reload need recovery-admin.
- A command carries an ID and an expected revision. A stale revision or an unauthorized role changes nothing.
- Replaying the same command ID with the same body returns the original result. The same ID with different arguments conflicts.
- Every accepted mutation writes one audit record and one readiness transition.
- Readiness reports recovering, blocked, paused or ready.
- Secrets are `secret://` references. Inline secret values are rejected.
- Preview defaults to no payload data.
- Worker classes keep separate checkpoint directories, CPU and memory caps.
- `POST /connect/v1/validate` compiles a route with no remote calls.
- `POST /connect/v1/routes/{id}/commands` requires a bearer role and `If-Match` revision.
- The optional Docker profile lives in [`connect/deploy/docker-compose.connect.yml`](../../connect/deploy/docker-compose.connect.yml). Default Compose is unchanged.

## Commands

```sh
cargo test --manifest-path connect/Cargo.toml -p connect-control --locked
docker compose -f connect/deploy/docker-compose.connect.yml --profile connect config --quiet
```

## Rollback

Turn mutations off. Keep liveness, readiness and metrics. Reapply the last reviewed revision through the same revision check.
