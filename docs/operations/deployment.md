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

Optional durability:

```bash
mkdir -p /var/lib/volts/data
cargo run --locked -p volts-broker -- \
  --data-dir /var/lib/volts/data \
  --profile dev
```

## Runtime profiles

CLI flag `--profile` selects `RuntimeProfile`:

| Profile | CLI value | Behavior |
|---|---|---|
| Dev | `dev` | Local CORS for console (`127.0.0.1:8080`), anonymous ingress allowed, TLS off |
| Production hardened | `prod` or `hardened` | Restricted CORS and hardened policy defaults. Configure TLS and authentication separately |

Configuration struct: `volts_policy::RuntimeProfileConfig` (`dev_defaults()` / `prod_defaults()`). Validation runs at broker startup via `BrokerConfig::validate_profile()`.

### TLS

The production policy describes the intended deployment. Configure the actual client listener with `--tls-cert` and `--tls-key` and set `--auth-file` separately. See [security and authentication](../SECURITY_AND_AUTH.md).

### Auth / RBAC

Policy state is served at `GET /admin/v1/policy` (revision + epoch). Ingress frames carry policy epoch from `WELCOME`; mismatches yield structured `ERROR` codes from `spec/v1/errors.json`. Detailed policy crates: `crates/volts-policy`.

### CORS

Dev allows `*` and local console origins. Prod allows an explicit origin list only (`https://console.local` placeholder—replace with your console URL).

### Container image

`deploy/Dockerfile` + `deploy/container-manifest.json` describe the R4 broker image (`volts-broker`, default port 8080 in manifest—map to your `ws_bind` / `admin_bind` in orchestration).

## Operations Console (dev proxy)

```bash
(cd clients/typescript && npm ci && npm run build)
(cd apps/console && npm ci && npm run dev)
```

Vite proxies `/v1/ws`, `/admin`, `/metrics`, `/healthz`, `/readyz`, `/stats` to `127.0.0.1:9000` / `9100` (see `apps/console/vite.config.ts`).

Optional env overrides (`apps/console/src/config.ts`):

- `VITE_BROKER_WS` — WebSocket URL
- `VITE_BROKER_ADMIN` — admin API prefix (default `""` uses proxied `/admin`)
- `VITE_BROKER_METRICS` — metrics path (default `/metrics`)

## Embedded static UI

Set `BrokerConfig.static_ui_dir` to a built `apps/console/dist` directory to serve the console from the admin listener (`tower_http::ServeDir` fallback).

## Cluster

```bash
cargo run --locked -p volts-broker -- \
  --data-dir /var/lib/volts/node1 \
  --cluster-dir /var/lib/volts/cluster \
  --cluster-node-id 1 \
  --profile prod
```

See [runbooks: failover](runbooks.md#raft-failover-and-quorum-recovery) and [multi-site DR](../runbooks/multi-site-dr.md).

## Environment hooks

| Variable | Effect |
|---|---|
| `VOLTS_DISK_PRESSURE=1` | Simulates disk pressure fencing |
| `RUST_LOG` | Tracing filter (default includes `volts_broker=info`) |
| `REFERENCE_ENDPOINT` | Optional external reference broker hook for parity jobs (not set in CI) |
