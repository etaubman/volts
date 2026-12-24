# Multi-site disaster recovery (X13)

Use this procedure for a durable primary and a configured replica. The file-based [cluster harness](../operations/deployment.md#cluster) has no data transfer mechanism.

## Profiles

| Mode | What a successful publish tells you |
|---|---|
| Asynchronous replication | The primary accepted the write. The replica can lag |
| `--replication-sync-ack` | One replica wrote the entry to its journal file. The remote write can still be waiting for fsync |

A `REPLICATION_TIMEOUT` can follow a local commit. Reconcile the order key and version before retrying. Decide in advance how much loss and downtime the application can tolerate.

## Observability

Collect `GET /admin/v1/replication` on both hosts through the protected admin path. Record `role`, `epoch`, `ownership`, `lastError` and `pendingReseed`. Check `replicasConnected` on the primary and `connected` on the replica. For each topic, compare `appliedOffset` with `primaryHead`. A disconnected replica can have an outdated view of the head.

## Forced promotion (async)

1. Pause publishers. If the primary is available, drain it and wait for the candidate to reach each recorded final head.
2. **Fence the old writer first.** Stop it and prevent restart or isolate it from all writers. A network timeout leaves the old writer’s status unknown. Automatic promotion with `--promote-after-ms` needs the same external safeguards.
3. Compare the candidate’s offsets with the source ledger. Record any missing range, including uncertainty if the final head is unknown. Obtain approval for the potential loss. Resolve pending reseeds before proceeding.
4. On the selected replica, issue authenticated `POST /admin/v1/replication/promote` with JSON `{}`. On HTTP 409 inspect `promotionRefused`. On 503 check storage. Keep traffic paused on either failure.
5. Verify `promoted`, the new role, epoch, ownership and `/readyz`. Direct clients only to this writer. Reconcile missing events with upstream records.

## Failback

Preserve the old data for reconciliation. Bring up a fresh replica of the new writer with a separate data directory and `--replicate-from`. Wait for all topic offsets to catch up. If a return is required, repeat the controlled switchover with publishers paused and the current writer fenced.

## Independent archive restore

Restore a [cold backup](recovery.md#backup-and-restore) on a clean host. Verify row counts, offsets and digests. Measure elapsed time and the actual loss window.

## Verification

`X13` models cross-site catch-up with 80 ms RTT and a 120 s lab target. `V23` exercises the deterministic consensus harness. Measure live recovery times separately.

```bash
cargo run --locked -p volts-xtask --release -- verify --id X13
cargo run --locked -p volts-xtask --release -- verify --id V23
```
