# Publish receipt levels (W13-08)

Volts separates the **requested** durability on `PUBLISH` from the **achieved** durability on `ACK`.

## Wire fields

| Field | Direction | Meaning |
| --- | --- | --- |
| `receipt` | `PUBLISH` (optional) | Producer asks for `RECEIVED`, `APPLIED`, `WRITTEN`, or `DURABLE` |
| `level` | `ACK` | Legacy compatibility (`APPLIED`, `PERSISTED`, …) |
| `achieved` | `ACK` | Actual receipt: `RECEIVED`, `APPLIED`, `WRITTEN`, or `DURABLE` |

An acknowledgment never exceeds achieved durability.

## Defaults (durable topics)

| Role | Default when `receipt` is omitted |
| --- | --- |
| Leader (primary) | Wait for local `DURABLE` when the WAL has synced through the offset; `achieved` reflects WAL progress |
| Replica | Followers report `REPL_ACK` with `level` at most `WRITTEN` until a local fsync completes; **buffered replica writes never satisfy a `DURABLE` request** |

With `--replication-sync-ack`, the leader waits for a **single eligible replica** to confirm data at `WRITTEN` before acknowledging durable publishes. Bookmark `BOOKMARK_ACK` waits for the same replica to hold both the data offset and bookmark version (`AckStream` isolation).

## WAL mode in startup diagnostics

`wal_sync_mode` in startup diagnostics is the **effective** lane mode (`inline` or `background_deferred`), not merely `VOLTS_WAL_SYNC_MODE`. `inline` requires `--data-dir`. Unsupported combinations fail broker startup.

## Replication

`REPL_ACK` reports the applied `offset`, how much of it is in the follower's journal file (`written`) and on stable storage (`synced`), and `level`, the receipt reached at `offset`. A sync-ack is confirmed through `written`, so a follower that has applied more than it has written confirms only the written part. A follower whose WAL flush fails sends `REPL_QUORUM_FENCE`; the primary removes that replica from durable quorums and increments `replicaQuorumFenced` (also exposed under `gauges.replicaQuorumFenced` in metrics).