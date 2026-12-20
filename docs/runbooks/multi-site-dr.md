# Multi-site disaster recovery (X13)

## Profiles

| Profile | When to use | RPO | RTO (lab target) |
|---|---|---|---|
| Active-passive (sync bookmark) | Same region DR | Near-zero on quorum ack | 10s (`V23`) |
| Async geographic | Cross-region | Unreplicated async prefix may be lost | 120s catch-up (`X13`) |

## Observability

- Expose `confirmed_remote_offset`, replication `lag_events`, and `oldest_unreplicated_ts_ms` (see `volts-cluster::multisite::ReplicationBookmark`).
- Distinguish **loss of quorum member** (failover via `V23`) from **loss of entire region** (async promotion).

## Forced promotion (async)

1. Confirm primary region is unreachable.
2. Fence the old writer (increment fence token; reject writes on stale authority).
3. Record **exact unreplicated range** against the source ledger before admitting writes on the promoted site.
4. Never claim zero data loss for traffic only asynchronously acknowledged.

## Failback

1. Restore connectivity and let WAN bridge catch up (`verify --id X13` models 80 ms RTT).
2. Demote former primary until bookmarks match.
3. Re-run `verify --id V23` after membership stabilizes.

## Independent archive restore

Use backups with **no dependency** on the original host disk (cold object storage or air-gapped copy). Validate row count and digest after restore.

## Verification

```bash
cargo run --locked -p volts-xtask --release -- verify --id X13
cargo run --locked -p volts-xtask --release -- verify --id V23
```