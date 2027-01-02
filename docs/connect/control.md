# Local Connect operations API

The admin service runs separately. Starting the broker starts no admin listener.
The optional [Docker profile](../../connect/deploy/docker-compose.connect.yml)
uses a read-only root filesystem, UID 65532, a private network namespace,
a named state volume and no published ports. Its [example](../../connect/deploy/admin.json)
contains no principals or routes. Only local health probes are available on startup.

```sh
docker compose -p volts-f07-test -f connect/deploy/docker-compose.connect.yml --profile connect up --build --wait
docker compose -p volts-f07-test -f connect/deploy/docker-compose.connect.yml --profile connect exec connect-admin connect-admin probe 127.0.0.1:9070
```

## Configuration

Use `connect-admin serve /etc/connect/admin.json` in the local namespace.
Bind a numeric loopback address. Mount the configuration and secret files read-only.
Use a private absolute checkpoint root writable by the service user. Only one
supervisor should own a journal. This example shows the file format for a
configured service. Supply synthetic credentials only for local tests.

```json
{
  "bind": "127.0.0.1:9070",
  "checkpoint_root": "/state",
  "mutations_enabled": false,
  "routes": {"orders": "origin-1"},
  "principals": {
    "observer": {"role": "viewer", "token_file": "/run/secrets/view"},
    "shift": {"role": "operator", "token_file": "/run/secrets/ops"},
    "recovery": {"role": "recovery-admin", "token_file": "/run/secrets/recovery"}
  },
  "secrets": {"next": "/run/secrets/next"},
  "tls": {"name": "admin", "cert_file": "/run/secrets/cert.pem", "key_file": "/run/secrets/key.pem"}
}
```

Use distinct opaque bearer tokens of 32–256 printable non-space ASCII bytes.
Role names alone fail authentication. The route map is the allowlist. Its
values are stable public identities. Keep payloads, tokens and provider
identifiers with sensitive values out of names, event identities and command IDs.
With TLS configured, replace the plaintext example health probe with a client
that verifies the configured certificate. Certificates and keys are PEM files.
No client follows redirects or contacts a provider during validation.

## Requests

All paths start with `/connect/v1/`. Each request uses a fresh connection.
The service accepts 64 concurrent connections, limits request bodies to
16 KiB and gives each connection a ten-second deadline.

| Method and path | Access | Result |
|---|---|---|
| GET livez, readyz | Local | Health and readiness, with 503 for recovering, paused or blocked |
| GET metrics | Authenticated | Prometheus gauges. A monitor can only read metrics and health. |
| GET routes | Viewer or other non-monitor | Global revision and public route status |
| GET routes/{id}/preview | Same | No payload |
| POST validate | Editor, operator, recovery admin | Offline route compilation and signature |
| POST routes/{id}/commands | Operator or recovery admin | Pause and resume. Rotation requires recovery admin. |
| POST commands | Recovery admin | Reload the configured certificate |
| GET commands/{id} | Initiating principal | Original command result |
| GET audit | Investigator or recovery admin | Most recent 100 correlated transitions |

Set `mutations_enabled` only after reviewing the allowlist. Use the global
revision from GET routes as the decimal If-Match value. Send a JSON object
such as `{"id":"change-1","op":"pause"}`. Use a fresh ID for each new intent.
Other operations are `resume`, `rotate-secret` with `"secret":"secret://next"`
and `reload-tls` with `"secret":"secret://admin"`. Rotation selects a loaded
reference. TLS reload reads the certificate and key again for new connections.
A failed reload leaves the running certificate unchanged.

Resume applies only to paused routes. It restores the state from before
the pause, including blocked or recovering, even after repeated pauses
and a supervisor restart. A legacy pause with no saved state resumes in
recovery. Resolve the underlying fault before expecting readiness.

After a lost response, retry the same command with the original principal,
body and revision. A conflicting ID returns 409. A stale new command returns
412. The SQLite journal commits a single audit and status record before
publishing the transition. Replay restores the public identity and reference
name. Retain referenced names across restarts. Free-form reasons are withheld.
The service controls registered route status. Provider dispatch and external
worker enforcement depend on their respective integrations.

## Isolation and rollback

The optional worker-lab profile defines one CPU and a separate checkpoint
volume per class. The native limit is 256 MiB and JVM and columnar limits
are each 512 MiB. The lab runs a one-shot check in each container. It does
not qualify an adapter. Run after building the admin image on a cgroup v2 host.

```sh
for class in native jvm columnar; do
  limit=536870912
  if [ "$class" = native ]; then limit=268435456; fi
  docker compose -p volts-f07-test -f connect/deploy/docker-compose.connect.yml --profile worker-lab run --rm --no-deps --entrypoint sh "$class" /usr/local/bin/check-isolation.sh "$class" "$limit" || exit 1
done
```

Disable mutations and restart the admin service with the same state volume.
Check readiness, drain active routes and keep the journal for reconciliation.
Stop the lab with Compose down without deleting volumes. Reapply reviewed
configuration through the revision check.
