# Operator runbooks

## Startup

1. Ensure a single process holds the `data_dir` file lock (second instance exits).
2. Start broker with intended profile:
   ```bash
   cargo run --locked -p volts-broker --release -- \
     --data-dir /var/lib/volts/data \
     --admin-bind 127.0.0.1:9100 \
     --ws-bind 127.0.0.1:9000 \
     --auth-file /secure/volts-auth.json \
     --tls-cert /secure/fullchain.pem --tls-key /secure/privkey.pem \
     --profile prod
   ```
3. Wait for `GET /readyz` → `ready` and `GET /metrics` → `recovery_status` = `live`.
4. Start console or SDK clients only after `WELCOME` policy epoch is observed.

## Graceful shutdown

1. Stop publishers (drain upstream).
2. `SIGTERM` the broker process.
3. Confirm WebSockets close and final checkpoint attempted (`persist_service_state` on durable nodes).

## Backup & point-in-time recovery

**Backup (quiesced or checkpointed):**

1. Stop broker or trigger checkpoint via controlled restart.
2. Copy entire `data_dir` (partition + `service_snapshot.json`).
3. Record generation string from `/metrics`.

**Restore:**

1. Restore tree to empty volume; match generation.
2. Run read-only digest:
   ```bash
   cargo run -p volts-storage --bin volts-durable-cli -- digest <partition-dir> <generation>
   ```
3. Start broker; verify `V17`–`V19` on staging copy.

Full detail: [recovery.md](../runbooks/recovery.md).

## Raft failover and quorum recovery

1. Identify leader via `GET /admin/v1/cluster`.
2. If leader lost, ensure majority of voters still have intact `cluster_dir` + `data_dir`.
3. Restart failed nodes one at a time; avoid split-brain by enforcing single writable leader.
4. Run `cargo run --locked -p volts-xtask --release -- verify --id V23` on staging after topology changes.

Multi-site: [multi-site-dr.md](../runbooks/multi-site-dr.md).

## Capacity planning & tail latency

| Knob | Location | Guidance |
|---|---|---|
| `volatile_retention_entries` | `BrokerConfig` | Raise for longer bookmark replay at memory cost |
| `delivery_queue_capacity` | `BrokerConfig` | Per-session backpressure threshold |
| Subscription count | workload | `R6_TAIL` guards index behavior up to 1k filters |
| Conflation | subscribe options | Use for UI-heavy fan-out |
| CPU topology | host | `volts-instrument::discover_topology` logged in `R6_TAIL` evidence |

Re-measure after changes:

```bash
cargo run --locked -p volts-xtask --release -- verify --id R6_TAIL
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
```

## Troubleshooting

| Symptom | Check | Mitigate |
|---|---|---|
| Clients stuck at HELLO | WS subprotocol `flux.json.v1`, path `/v1/ws` | Align URL with `vite.config.ts` proxy |
| Policy epoch errors | `/admin/v1/policy` vs client `WELCOME` | Reconnect clients after policy rotation |
| Missing OOF events | Filter tightened on live row | Expected; verify with `filter_exit_emits_oof` tests |
| SQL Studio errors | `/admin/v1/sql` response body | Only read-only SQL; check explain plan panel |
| Queue backlog | `/admin/v1/queues` | Inspect DLQ; scale consumers |
| Parity panel empty | Evidence dirs | Run `verify --id C01` and the R5 gates. Expect `EXTERNAL_UNATTACHED` without a reference broker. |

## Upgrade / rollback

Follow [upgrade-rollback.md](../runbooks/upgrade-rollback.md). Keep prior checkpoint files until `P07` and `V24` pass on staging data.
