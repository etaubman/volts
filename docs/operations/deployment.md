# Deployment & configuration

## Binaries

| Binary | Crate | Role |
|---|---|---|
| `volts-broker` / `voltsd` | `volts-broker` | WebSocket ingress + admin API |
| `volts-sim` | `tools/sim` | Deterministic load generator |
| `volts-cli` | `volts-cli` | Operator CLI / exports |
| `volts-xtask` | `xtask` | Verification runner, evidence bundles |

## Dev single-node (default)

```bash
cargo run --locked -p volts-broker -- \
  --ws-bind 127.0.0.1:9000 \
  --admin-bind 127.0.0.1:9100 \
  --profile dev
```

For a durable local instance, stop the first broker and use a private directory. Reuse that directory on restart.

```bash
DATA=$(mktemp -d)
printf 'Data directory %s\n' "$DATA"
cargo run --locked -p volts-broker -- \
  --data-dir "$DATA" \
  --profile dev
```

## Runtime profiles

Choose a policy with `--profile`.

| Profile | CLI value | Behavior |
|---|---|---|
| Dev | `dev` | Wildcard CORS, anonymous ingress allowed, TLS off by default |
| Production hardened | `prod` or `hardened` | Restricted CORS and hardened policy defaults. Configure TLS and authentication separately |

The broker validates the selected [policy defaults](../../crates/volts-policy/src/profile.rs) at startup.

### TLS

The production policy describes the intended deployment. Configure the actual client listener with `--tls-cert` and `--tls-key` and set `--auth-file` separately. See [security and authentication](../SECURITY_AND_AUTH.md).

### Auth / RBAC

Load principals with `--auth-file`. Use a separate `VOLTS_ADMIN_TOKEN_FILE` to protect administrative and replication routes. Check `GET /admin/v1/policy` and verify permissions with real client requests.

### CORS

The production profile lists `https://console.local`. The CLI has no origin-list option. Restrict access and enforce the intended origins at your ingress, including WebSocket upgrades.

### Container image

The [release image](../../deploy/Dockerfile) starts `volts-broker --profile prod --ws-bind 0.0.0.0:8080`. Mount credentials and set [listener security](../SECURITY_AND_AUTH.md) before publishing ports. In the separate [development Compose stack](../OPERATOR_RUNBOOK.md#docker-compose-broker--sim--console), port 8080 serves the console.

## Operations Console (dev proxy)

```bash
(cd clients/typescript && npm ci && npm run build)
(cd apps/console && npm ci && npm run dev)
```

Vite proxies `/v1/ws`, `/admin`, `/metrics`, `/healthz`, `/readyz`, `/stats` to `127.0.0.1:9000` / `9100` (see `apps/console/vite.config.ts`).

See [the console guide](../console.md#configuration) for client-side URL overrides.

## Embedded static UI

Set `BrokerConfig.static_ui_dir` to a built `apps/console/dist` directory to serve the console from the admin listener (`tower_http::ServeDir` fallback).

## Cluster

`--cluster-dir` and `--cluster-node-id` select a shared-directory coordination harness. Each durable node needs a distinct data directory. The harness uses `leader.lock` and `leader.json` for leadership. It does not copy records between nodes.

For streaming replication, use a separate durable replica with `--replicate-from ws://127.0.0.1:9100` pointing at the primary admin listener. Give the replica its own ports on a shared host. Use a protected network path and matching admin credentials. See [promotion and recovery](../runbooks/multi-site-dr.md).

## Environment hooks

| Variable | Effect |
|---|---|
| `VOLTS_DISK_PRESSURE=1` | Simulates disk pressure fencing |
| `RUST_LOG` | Tracing filter (default includes `volts_broker=info`) |
| `REFERENCE_ENDPOINT` | Optional reference broker for comparison jobs (unset in CI) |
