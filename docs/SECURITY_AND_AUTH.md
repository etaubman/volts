# Security and authentication configuration

Volts separates **ingress auth** (WebSocket sessions), **admin auth** (HTTP operator API), **TLS**, and **runtime profile** hardening (`dev` vs `prod`). No secrets belong in the git repository or in log output.

## Deployment requirements

**Set the listener credentials explicitly.** The `prod` flag selects a policy profile. The [profile defaults](../crates/volts-policy/src/profile.rs) include a placeholder TLS configuration. The [broker CLI](../crates/volts-broker/src/main.rs) loads the certificate, key, principals and admin token separately. Verify that the listener negotiates TLS and rejects unauthenticated sessions before exposing any endpoint.

| Surface | Default dev | Production hardened |
|---|---|---|
| WebSocket `/v1/ws` | Anonymous allowed | Auth required (`--auth-file` or admin-provisioned principals) |
| Admin HTTP | Open on loopback | `VOLTS_ADMIN_TOKEN` recommended; bind `127.0.0.1` |
| TLS | Off | Required (`--tls-cert` / `--tls-key` or env) |
| CORS | `*` + local console | Explicit origin list only |

Implementation: `volts-policy` (`RuntimeProfileConfig`, `LiveAuth`, `PrincipalSpec`).

## TLS

### Broker-terminated TLS

```bash
cargo run --locked -p volts-broker --release -- \
  --profile prod \
  --auth-file /secure/volts-auth.json \
  --tls-cert /path/to/fullchain.pem \
  --tls-key /path/to/privkey.pem \
  --ws-bind 0.0.0.0:9443 \
  --admin-bind 127.0.0.1:9100
```

Environment equivalents:

| Variable | Purpose |
|---|---|
| `VOLTS_TLS_CERT` | PEM certificate chain path |
| `VOLTS_TLS_KEY` | PEM private key path |
| `VOLTS_TLS_HANDSHAKE_TIMEOUT_MS` | Handshake deadline (default from `transport::Timeouts`) |

Reload without restart: `POST /admin/v1/tls/reload` after replacing files on disk (when `reload_poll` is enabled, files are also polled every 2s by default).

### Ingress-terminated TLS

Terminate TLS at a reverse proxy; proxy WebSocket upgrades to plain `ws://127.0.0.1:9000/v1/ws`. Keep admin on a private interface. Set console `VITE_BROKER_WS` to the public `wss://` URL.

For proxy-only TLS, keep the plain WebSocket listener unreachable from untrusted networks.

## Session authentication (WebSocket)

### Auth file bootstrap

```json
{
  "principals": [
    {
      "id": "desk-bot",
      "tenant": "demo",
      "roles": ["publisher", "subscriber"],
      "topics": ["orders", "agent.*", "td.*"],
      "tokens": ["replace-with-long-random-secret"]
    }
  ]
}
```

Start broker:

```bash
cargo run --locked -p volts-broker --release -- \
  --auth-file /secure/volts-auth.json \
  --data-dir /var/lib/volts/data
```

| Flag / env | Behavior |
|---|---|
| `--auth-file` / `VOLTS_AUTH_FILE` | Seed principals at boot |
| With `--data-dir` | Admin API changes and revocations persist and override file on restart |
| `POST /admin/v1/auth/reload` | Reload auth file |

Tokens are stored internally as **SHA-256 fingerprints** only (`PrincipalSpec::token_sha256`). Parse errors never echo token values in error strings.

### Client `HELLO`

Sessions present bearer material during negotiation (see `volts-policy::session`). Policy epoch in `WELCOME` must match subsequent publishes; revocations apply to live sessions without waiting for reconnect.

### Agent guardrails (`volts-agent`)

`validate_agent_publish` restricts topics unless `allow_trading_topics` is true. Default allowed trading prefixes: `agent.`, `orders`, `risk`, `alerts`.

## Admin API authentication

| Variable | Purpose |
|---|---|
| `VOLTS_ADMIN_TOKEN` | Bearer token required on `/admin/*` and `/replication/*` |
| `VOLTS_ADMIN_TOKEN_FILE` | Read token from file (preferred over env in production) |

Replicas present the same admin token to the primary replication endpoint.

**Never** commit tokens, auth JSON with live secrets, or TLS private keys. Use secret managers and file mounts.

## Logging and secret handling

`volts_broker::log_filter` forces `tungstenite` / `tokio_tungstenite` to `debug` minimum so handshake `Authorization` headers and message bodies with tokens do not appear at `trace`.

Rules:

- Do not log `HELLO` payloads at info level in custom code.
- Redact `PrincipalSpec` debug output (built-in `Debug` redacts token strings).
- Rotate tokens via admin revocation APIs; do not append secrets to issue trackers or CI logs.

## Safe local-demo defaults

`--demo` and `--profile dev`:

- Loopback binds only (`127.0.0.1:19851/19852` or `9000/9100`).
- No auth file required.
- No TLS.
- Volatile data only.

Suitable for laptops and CI. **Do not** expose `--demo` or `dev` profile to untrusted networks without enabling `prod` controls.

## Production hardening checklist

1. `--profile prod` (or `hardened`).
2. TLS on client listener (or documented proxy-only TLS with locked-down network path).
3. `--auth-file` or admin-provisioned principals; no anonymous ingress.
4. `VOLTS_ADMIN_TOKEN_FILE` on admin listener.
5. Bind admin to loopback or management VPC only.
6. Replace `https://console.local` in `RuntimeProfileConfig::prod_defaults()` CORS with real console origins.
7. Disable `--demo` in production images.
8. Audit `GET /admin/v1/audit` chain for sensitive operations.

## Policy and audit

- Policy revision: `GET /admin/v1/policy`
- Authorization crate: `crates/volts-policy` (`LiveAuth`, `AuditLog`)
- Gate: `verify_v22` (policy epoch enforcement)

## Related docs

- [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md) — all flags and env vars
- [`operations/deployment.md`](operations/deployment.md) — profiles and compose
- [`OPERATOR_RUNBOOK.md`](OPERATOR_RUNBOOK.md) — demo vs prod startup
