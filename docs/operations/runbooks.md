# Operator runbooks

## Startup

1. Check the data directory owner, disk space, current writer and backup location. Each durable broker needs exclusive access to its directory.
2. Follow [deployment](deployment.md) for a local instance or [secure startup](../SECURITY_AND_AUTH.md#broker-terminated-tls) for a durable instance with session and admin credentials.
3. Confirm `/startupz` shows the intended generation, demo setting and durability. Wait for `/readyz` to return HTTP 200. Inspect [topic recovery and replication](metrics.md) before assigning traffic.
4. Connect a client with the intended credentials, inspect `WELCOME` and read a known key. Verify that an unauthorized client fails the same test.

## Graceful shutdown

1. Stop publishers and record the last acknowledged versions.
2. Send SIGTERM to the broker process and wait for exit.
3. Check logs for WAL, checkpoint and service-state persistence errors before taking a copy or restarting.

## Backup & point-in-time recovery

Follow the [cold backup and restore procedure](../runbooks/recovery.md#backup-and-restore). Restore to the recorded backup point. Opening a partition with the digest tool can change it, so verify a disposable copy.

## Raft failover and quorum recovery

`V23` exercises a deterministic Raft harness. The broker’s `--cluster-dir` mode elects a local writer using a shared lock file. It leaves each node’s data independent. Do not infer that a majority of those directories contains a committed update.

For a primary with a streaming replica, follow the [promotion procedure](../runbooks/multi-site-dr.md#forced-promotion-async). Fence the old writer and compare per-topic offsets first.

## Capacity planning & tail latency

| Knob | Location | Guidance |
|---|---|---|
| `volatile_retention_entries` | `BrokerConfig` | Raise for longer bookmark replay at memory cost |
| `delivery_queue_capacity` | `BrokerConfig` | Per-session backpressure threshold |
| Subscription count | workload | `R6_TAIL` guards index behavior up to 1k filters |
| Conflation | subscribe options | Use for UI-heavy fan-out |
| CPU topology | host | `volts-instrument::discover_topology` logged in `R6_TAIL` evidence |

Re-measure after changes with the following gates.

```bash
cargo run --locked -p volts-xtask --release -- verify --id R6_TAIL
VOLTS_FULL=1 cargo run --locked -p volts-xtask --release -- verify --id DESKTOP_ACCEPT
```

## Troubleshooting

| Symptom | Check | Mitigate |
|---|---|---|
| Clients stuck at HELLO | WS subprotocol `flux.json.v1`, path `/v1/ws` | Align URL with `vite.config.ts` proxy |
| Policy epoch errors | `/admin/v1/policy` vs client `WELCOME` | Reconnect clients after policy rotation |
| Missing OOF events | Did the row match before the update? | Check for `OOF` with `FILTER_EXIT` on the same key and subscription |
| SQL Studio errors | `/admin/v1/sql` response body | Check the read-only query and explain plan |
| Queue backlog | `/admin/v1/queues` | Inspect the dead-letter queue and consumer capacity |
| Parity panel empty | Evidence dirs | Run `verify --id C01` and the R5 gates. Expect `EXTERNAL_UNATTACHED` without a reference broker. |

## Upgrade / rollback

Follow [upgrade-rollback.md](../runbooks/upgrade-rollback.md). Retain the prior release and a complete cold backup through validation.
