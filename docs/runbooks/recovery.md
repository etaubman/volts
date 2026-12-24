# Durable partition recovery runbook (R2)

## Symptoms

- Broker reports `recovery_status` other than `clean` on `/metrics` or startup logs.
- Gate `V18` style failures: torn active tail, interior checksum mismatch, invalid snapshot.
- Disk pressure above 90%: optional jobs restricted; at 95% durable writes fence.

## Safe startup sequence

1. Stop the broker process (SIGTERM, drain clients).
2. Inspect partition directory: `manifest.json`, newest `checkpoint-*.snap`, `segment-*.log`.
3. Run read-only digest:  
   `cargo run -p volts-storage --bin volts-durable-cli -- digest <partition-dir> <generation>`
4. If `checkpoint_invalid`, select the previous `checkpoint-*.snap` with valid magic `VSNP` and matching footer digest.
5. Start broker; recovery replays contiguous committed prefix and tolerates a torn final uncommitted record.

## Corruption classes

| Class | Detection | Operator action |
|---|---|---|
| Torn active tail | Truncated last frame | Restart; no data loss for acknowledged prefix |
| Interior checksum | `quarantined_interior` | Stop writes; copy segments aside; restore from verified backup |
| Missing entries | `missing_entries_after_<offset>` | The journal ends short of the next checkpoint or skips entries. Stop writes; restore the missing segments or a verified backup |
| Invalid snapshot | `checkpoint_invalid` | Fall back to older checkpoint + replay suffix |
| ENOSPC / sync fail | write error, fenced partition | Free disk; never acknowledge weaker receipt level |

## Backup and restore

Hot backup (partition quiesced or checkpoint taken):

```bash
cargo run -p volts-xtask --release -- verify --id V19  # evidence path: target/evidence/V19/
cp -a <partition-dir>/. <backup-dir>/
cargo run -p volts-storage --bin volts-durable-cli -- backup-meta <backup-dir>
```

Restore on empty volume: copy backup tree, start broker with matching generation, confirm digest matches backup manifest.

## Rollback

- Keep prior checkpoint and segment files until a replacement release passes `V17`/`V18` on staging data.
- Do not downgrade durable topics to volatile without owner-approved migration.

## Verification commands

```bash
cargo run --locked -p volts-xtask --release -- verify --id V17
cargo run --locked -p volts-xtask --release -- verify --id V18
cargo run --locked -p volts-xtask --release -- verify --id V19
cargo run --locked -p volts-xtask --release -- verify --id P05
```