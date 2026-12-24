# Publish receipt levels (W13-08)

For a `PUBLISH`, match the reply by `rid`, check `level` for the write outcome, then check `achieved` for local persistence. An application that also maintains a subscription should update its screen from the subscription events. The event may arrive before the reply.

## Wire fields

Send this command on a [connected session](wire-examples.md#1-handshake).

```json
{"op":"PUBLISH","rid":"seed","topic":"orders","key":"P-1048","data":{"status":"WORKING"},"receipt":"DURABLE"}
```

A fresh in-memory broker can return the following reply.

```json
{"op":"ACK","rid":"seed","level":"APPLIED","offset":"1","achieved":"APPLIED"}
```

**The live broker accepts the optional `receipt` field but does not enforce a per-write wait for that level.** The protocol vocabulary includes `RECEIVED`, `APPLIED`, `WRITTEN` and `DURABLE`. Choose a broker storage mode that meets your requirements and inspect the returned value.

| Publish result | What the client can conclude |
|---|---|
| `ACK`, `level:"APPLIED"` | The write committed at `offset`. Check `achieved` below. |
| `ACK`, `level:"APPLIED"`, `duplicate:true` | The producer retried an applied write. The broker returns its original offset and current local persistence level. |
| `ACK`, `level:"REJECTED"` | A version condition failed. Read the latest row before deciding whether to write again. |
| `ACK`, `level:"UNCHANGED"` | There was nothing to change. Like `REJECTED`, the offset identifies the topic head. |
| `ERROR` | Read `code` and `retryable`. A replication timeout can follow a successful local commit. |

The outer `BATCH` receipt uses `level:"RECEIVED"`. Inspect each entry's own reply. A [named bookmark](protocol.md#bookmarks) uses `level:"PERSISTED"` to acknowledge a consumer position.

## Defaults (durable topics)

| Broker configuration | What happens before a successful publish reply |
|---|---|
| No `--data-dir` | `APPLIED` means the in-memory topic accepted the change. |
| `--data-dir`, default `background_deferred` | The broker writes to the local write-ahead log (WAL). `WRITTEN` means the file write completed. A group sync can still be pending. |
| `--data-dir`, `VOLTS_WAL_SYNC_MODE=inline` | The broker waits for the local sync. `DURABLE` means the WAL synced through this offset. |

Inspect `durable` → `walSync` in `GET /admin/v1/stats` for local progress and sync failures. If a journal fails, see [durable write failures](protocol.md#durable-write-failures) before restoring a subscriber.

## WAL mode in startup diagnostics

Look for `wal_sync_mode` in startup diagnostics to verify the effective lane mode. `inline` requires `--data-dir`. Unsupported combinations fail at startup.

## Replication

With `--replication-sync-ack`, a durable publish also waits for **one eligible replica** to write through the offset. This boundary is a replica file write. It provides neither a quorum guarantee nor a replica fsync guarantee. For a durable `BOOKMARK_ACK`, the same replica must confirm both the data offset and the bookmark version.

A retryable `REPLICATION_TIMEOUT` means the primary applied the write and could not confirm it in time. Supply a stable `producerId` and `producerSeq` on the original command and reuse that pair for the identical retry. A new request ID alone cannot deduplicate a write.

The replica reports applied `offset`, journal `written`, stable `synced` and the receipt `level` reached at that offset in `REPL_ACK`. Only its written progress counts toward sync-ack. A failed WAL flush sends `REPL_QUORUM_FENCE`. The primary stops counting that replica and increments `gauges.replicaQuorumFenced`.

See the [replication protocol](protocol.md#leadership-fencing-and-sync-ack) and the [write outcome implementation](../crates/volts-broker/src/ack.rs).
