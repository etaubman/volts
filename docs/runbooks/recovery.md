# Durable partition recovery runbook (R2)

Start here if startup fails, a write lane is fenced or a restore is due. Work from a **stopped copy of the entire data directory**. Opening storage can change files during recovery.

## Symptoms

- Check logs for I/O errors and the affected partition. If the broker is running, inspect `GET /admin/v1/stats?topic=orders` and the topic’s `durable.recoveryStatus`.
- Track `wal.syncFailures`, `wal.fencedLanes` and `checkpoint_failures` in [metrics](../operations/metrics.md). The top-level `recovery_status` describes replay position. It cannot certify journal integrity.

## Safe startup sequence

1. Stop publishers. Save the exact broker version, configuration, generation from `/startupz`, per-topic offsets and any last acknowledged versions from clients.
2. Stop the broker with SIGTERM, wait for exit and prevent an automatic restart. Preserve the original disk and logs. A failing device needs a healthy recovery target.
3. Follow the [backup procedure](#backup-and-restore). Check the recovered offsets against the known acknowledgements. Investigate every unexplained difference before routing traffic.
4. Start the verified copy on an isolated host with the original settings and credentials. Check `/startupz`, `/readyz`, per-topic recovery, representative keyed rows and authorization. Keep replication disconnected from live peers during this check.

## Corruption classes

| Class | Detection | Operator action |
|---|---|---|
| Torn active tail | Incomplete final record | Let recovery process the copy. Check the last committed offset against client receipts |
| Interior checksum | `quarantined_interior` | Keep the affected segments for investigation. Restore a verified backup |
| Missing entries | `missing_entries_after_<offset>` | Restore a consistent directory containing the complete journal and checkpoints |
| Invalid snapshot | `checkpoint_invalid` | Verify recovery on a copy. If it fails, restore a known good backup. Never rename checkpoints to force selection |
| ENOSPC or sync failure | Write error or fenced partition | Restore capacity and healthy storage. Keep the promised receipt level |

## Backup and restore

With the broker stopped, capture the default `partition/`, topic partitions, service state, credentials and ownership metadata together. Protect the backup like the live database. Store an independent copy off-host with the matching configuration and external secrets secured separately.

For a local rehearsal, set `DATA` to the stopped broker’s absolute data path. Create two private directories outside that tree. Keep the first untouched after copying.

```bash
set -eu
: "${DATA:?Set DATA to the stopped broker data directory}"
test -d "$DATA/partition"
BACKUP=$(mktemp -d)
CHECK=$(mktemp -d)
cp -a "$DATA/." "$BACKUP/"
cp -a "$BACKUP/." "$CHECK/"
printf 'Backup %s\nWorking copy %s\n' "$BACKUP" "$CHECK"
```

For a default `g1` generation, check the default partition on the **working copy** from the repository root. Substitute the recorded generation and repeat for each `topics/<topic>/partition`.

```bash
cargo run --locked -p volts-storage --bin volts-durable-cli -- backup-meta "$CHECK/partition"
cargo run --locked -p volts-storage --bin volts-durable-cli -- digest "$CHECK/partition" g1
```

`backup-meta` reads `manifest.json`. `digest` opens storage and can perform recovery. Compare its offset and digest with a trusted record taken at the same backup point. An independently generated digest alone cannot establish whether the backup includes every acknowledged write.

Restore the approved backup to an empty volume and repeat the startup checks. Account for any writes since the backup before reopening ingress.

## Rollback

Keep the original release, directory and backup until reconciliation is complete. Follow the [rollback procedure](upgrade-rollback.md#rollback-procedure) if the replacement fails validation.

## Verification commands

These gates exercise fixtures independently of the backup. They take no production data path.

```bash
cargo run --locked -p volts-xtask --release -- verify --id V17
cargo run --locked -p volts-xtask --release -- verify --id V18
cargo run --locked -p volts-xtask --release -- verify --id V19
cargo run --locked -p volts-xtask --release -- verify --id P05
```
