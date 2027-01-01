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

The default session treats the optional `receipt` field as advisory. To require local sync, use a separate connection with `"capabilities":["strict_receipt","dx_extensions_v1"]`. Verify `WELCOME.extensions.strict_receipt.floor` equals `DURABLE` before writing. Legacy brokers can echo the offered capabilities. Send `"receipt":"DURABLE"` on every publish on this connection. A strict session rejects a missing or lower floor. A successful durable write requires both `level:"APPLIED"` and `achieved:"DURABLE"`.

If the connection closes or a deadline expires after sending, the result is **unknown**. Keep the original producer ID, sequence, topic, key and payload for reconciliation. An applied ACK below the requested floor establishes a commit with insufficient durability. Retrying with a fresh sequence can apply the write twice.

| Publish result | What the client can conclude |
|---|---|
| `ACK`, `level:"APPLIED"` | The write committed at `offset`. Check `achieved` below. |
| `ACK`, `level:"APPLIED"`, `duplicate:true` | The producer retried an applied write. The broker returns its original offset and current local persistence level. |
| `ACK`, `level:"REJECTED"` | A version condition failed. Read the latest row before deciding whether to write again. |
| `ACK`, `level:"UNCHANGED"` | There was nothing to change. Like `REJECTED`, the offset identifies the topic head. |
| `ERROR` | Read `code` and `retryable`. A replication timeout can follow a successful local commit. |

Independent-topic staging preserves the achieved level of each local journal write. A `WRITTEN` receipt does not promise local sync. Strict sessions keep serial receipt processing.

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

Current JSON writes with a producer identity retain an identity for the complete document, mutation and expiration. Changing a business field such as qty while reusing the sequence produces SEQUENCE_CONFLICT. Conditional inserts also include their insert intent. Journals created by earlier releases retain their original typed mutation checks. Use a fresh sequence for a new write. The [lost reply test](../scripts/test_dx_testkit.py) restarts the broker after a durable write and verifies the duplicate offset, conflicting body and recovered document.

The replica reports applied `offset`, journal `written`, stable `synced` and the receipt `level` reached at that offset in `REPL_ACK`. Only its written progress counts toward sync-ack. A failed WAL flush sends `REPL_QUORUM_FENCE`. The primary stops counting that replica and increments `gauges.replicaQuorumFenced`.

See the [replication protocol](protocol.md#leadership-fencing-and-sync-ack) and the [write outcome implementation](../crates/volts-broker/src/ack.rs).
