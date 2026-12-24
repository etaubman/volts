# Security and authentication configuration

Volts separates **ingress auth** (WebSocket sessions), **admin auth** (HTTP operator API), **TLS**, and **runtime profile** hardening (`dev` vs `prod`). No secrets belong in the git repository or in log output.

## Deployment requirements

**Set the listener credentials explicitly.** The `prod` flag selects a policy profile. The [profile defaults](../crates/volts-policy/src/profile.rs) include a placeholder TLS configuration. The [broker CLI](../crates/volts-broker/src/main.rs) loads the certificate, key, principals and admin token separately. Verify that the listener negotiates TLS and rejects unauthenticated sessions before exposing any endpoint.

| Surface | Default dev | Configure before deployment |
|---|---|---|
| WebSocket `/v1/ws` | Anonymous allowed | Auth required (`--auth-file` or admin-provisioned principals) |
| Admin HTTP | Open on loopback | Set `VOLTS_ADMIN_TOKEN_FILE` and bind `127.0.0.1` |
| TLS | Off | Required (`--tls-cert` / `--tls-key` or env) |
| CORS | `*` + local console | Explicit origin list only |

The client TLS flags cover the WebSocket listener. The admin listener uses plain HTTP, including the replication upgrade. Keep it private and encrypt any traffic that leaves the host.

## TLS

### Broker-terminated TLS

Prepare the [principals file](#auth-file-bootstrap), a separate single-line admin token, PEM files and a private data directory. Replace the paths below with files readable by the broker account. This example keeps both listeners on loopback.

```bash
export VOLTS_ADMIN_TOKEN_FILE=/secure/volts-admin-token
grep -q '[^[:space:]]' "$VOLTS_ADMIN_TOKEN_FILE" || exit 1
cargo run --locked -p volts-broker --release -- \
  --data-dir /var/lib/volts/data \
  --profile prod \
  --auth-file /secure/volts-auth.json \
  --tls-cert /path/to/fullchain.pem \
  --tls-key /path/to/privkey.pem \
  --ws-bind 127.0.0.1:9443 \
  --admin-bind 127.0.0.1:9100
```

Connect with `wss://` using a hostname covered by the certificate. These environment variables select the same PEM files and tune handshake timing.

| Variable | Purpose |
|---|---|
| `VOLTS_TLS_CERT` | PEM certificate chain path |
| `VOLTS_TLS_KEY` | PEM private key path |
| `VOLTS_TLS_HANDSHAKE_TIMEOUT_MS` | Handshake deadline (default from `transport::Timeouts`) |

Replace both PEM files and issue `POST /admin/v1/tls/reload`. Check `GET /admin/v1/tls` and verify the certificate with a new client connection. The broker also polls by default every two seconds outside demo mode.

### Ingress-terminated TLS

Terminate TLS at a reverse proxy and forward WebSocket upgrades to plain `ws://127.0.0.1:9000/v1/ws`. Keep admin on a private interface. Set console `VITE_BROKER_WS` to the public `wss://` URL.

For proxy-only TLS, keep the plain WebSocket listener unreachable from untrusted networks.

## Session authentication (WebSocket)

### Auth file bootstrap

Save this structure outside the repository. Replace the sample token with a random secret and restrict topics to those the client needs.

```json
{
  "principals": [
    {
      "id": "desk-bot",
      "tenant": "demo",
      "roles": ["writer", "reader"],
      "topics": ["orders", "agent.*", "td.*"],
      "tokens": ["replace-with-long-random-secret"]
    }
  ]
}
```

Use the [role names](../crates/volts-policy/src/live.rs) exactly as written. `writer` allows publishing, `reader` allows reading, subscribing, querying and exporting, and `queue_consumer` allows subscribing and consuming or acknowledging queue items. `operator` grants read, write, subscribe and query. Reserve `admin` for unrestricted actions. Topic grants can be exact names or prefixes ending in `*`.

| Flag / env | Behavior |
|---|---|
| `--auth-file` / `VOLTS_AUTH_FILE` | Seed principals at boot |
| With `--data-dir` | Admin API changes and revocations persist and override file on restart |
| `POST /admin/v1/auth/reload` | Reload auth file |

Tokens are stored internally as **SHA-256 fingerprints** only (`PrincipalSpec::token_sha256`). Parse errors never echo token values in error strings.

### Client `HELLO`

Negotiate `flux.json.v1` on `/v1/ws` and send the raw session token in `HELLO`. Use a different secret for admin requests.

```json
{"op":"HELLO","rid":"h1","versions":[1],"token":"replace-with-long-random-secret"}
```

Check for `WELCOME`. Repeat without a token and expect `AUTH_FAILED`. Then test a valid principal denied access to the target topic and confirm the broker rejects the operation. Revocations apply to live sessions. On `AUTH_REVOKED`, stop the affected workload and check its permissions before reconnecting.

### Agent guardrails (`volts-agent`)

The [agent draft validator](../crates/volts-agent/src/guardrail.rs) accepts agent bus topics and `agent.*`. Enabling `allow_trading_topics` also permits configured prefixes such as `orders`, `risk` and `alerts`. Session permissions still apply.

## Admin API authentication

| Variable | Purpose |
|---|---|
| `VOLTS_ADMIN_TOKEN` | Bearer token required on `/admin/*` and `/replication/*` |
| `VOLTS_ADMIN_TOKEN_FILE` | Read token from file (preferred over env in production) |

The token file takes precedence over the environment token. **A blank token after trimming disables the check.** Replicas present the same admin token to the primary replication endpoint.

Test this from the broker host. The first request should return HTTP 401. The second should return the auth status. The shell passes the header on standard input so the command line contains no token value.

```bash
ADMIN=http://127.0.0.1:9100
curl -sS -o /dev/null -w '%{http_code}\n' "$ADMIN/admin/v1/auth"
printf 'Authorization: Bearer %s\n' "$(cat "$VOLTS_ADMIN_TOKEN_FILE")" |
  curl -fsS --header @- "$ADMIN/admin/v1/auth"
```

The bearer check covers `/admin/*` and `/replication/*`. Probes, `/metrics`, `/stats`, preflight requests and static files remain accessible. Restrict the entire listener at the network boundary.

**Never** commit tokens, auth JSON with live secrets, or TLS private keys. Use secret managers and file mounts.

## Logging and secret handling

The broker caps WebSocket library tracing at `debug` to reduce the risk of logging credentials. Review application and proxy logs independently.

- Do not log `HELLO` payloads at info level in custom code.
- Redact `PrincipalSpec` debug output (built-in `Debug` redacts token strings).
- Rotate tokens via admin revocation APIs. Never append secrets to issue trackers or CI logs.

## Safe local-demo defaults

With a clean environment, `--demo` uses loopback ports `9000` and `9100`, anonymous access and volatile data. Bind flags can expose the listeners. Keep demos on trusted machines with synthetic data.

## Production hardening checklist

1. `--profile prod` (or `hardened`).
2. TLS on client listener (or documented proxy-only TLS with locked-down network path).
3. `--auth-file` or admin-provisioned principals. Verify anonymous access fails.
4. `VOLTS_ADMIN_TOKEN_FILE` on admin listener.
5. Bind admin to loopback or management VPC only.
6. Enforce the intended browser origins at your ingress. The production policy uses `https://console.local` as a placeholder.
7. Remove `--demo` and unset `VOLTS_DEMO`.
8. Audit `GET /admin/v1/audit` chain for sensitive operations.

## Policy and audit

Check the active policy through `GET /admin/v1/policy` and principal state through `GET /admin/v1/auth`. After changing a principal or revoking a token, inspect `GET /admin/v1/audit` and verify `chainValid`. Keep the bootstrap file consistent with live changes before explicitly reloading it.

## Related docs

- [`CONFIG_REFERENCE.md`](CONFIG_REFERENCE.md) — all flags and env vars
- [`operations/deployment.md`](operations/deployment.md) — profiles and compose
- [`OPERATOR_RUNBOOK.md`](OPERATOR_RUNBOOK.md) — demo vs prod startup
