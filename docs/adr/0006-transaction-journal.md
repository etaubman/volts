# ADR 0006. Atomic records in the partition journal

## Decision

Reserve segment version 65537 for transaction-aware readers. The first append of a transaction rotates out of the old segment. Subsequent segments retain the new version, including after reopen. Version 1 single-entry frames stay readable. A version 1 broker rejects the new header when it encounters data. Roll back admission by disabling new transactions while retaining the upgraded reader. Downgrading a data directory requires an export and restore into a fresh generation.

The existing length and CRC32C surround one payload. For a transaction the payload starts with the four bytes VTX1 and contains a compact JSON array of 1 to 64 full journal decisions, followed by the four bytes DONE. Every decision has an applied outcome, a distinct key, a consecutive logical offset and the same owner commit time. The checksum covers the tag, array and terminator. The last member advances the written and synced receipt positions. Even a single-member transaction uses this format.

Recovery inspects the entire frame before applying a member. An incomplete final write leaves the preceding cut in place. A complete damaged envelope, a missing prefix, a noncontiguous offset, or a checkpoint in the middle of an envelope fails recovery. No reader may install a checkpoint from a partially applied batch. Resume scans may reread a physical frame and skip the already emitted logical prefix.

## Rollout

Use durable storage and enable `--transactions` on the replica before enabling the primary. The replica announces support on REPL_FROM. A primary with transactions enabled checks the capability and storage mode before registering a stream or transferring a snapshot. A legacy request receives REPL_TXN_REQUIRED. The owner sends each complete WAL envelope in a dedicated REPL_TXN frame. The replica checks the leader epoch, logical position, unique keys, producer identity, prior versions and resulting decisions under one owner guard. It installs the complete journal record through local sync before exposing its final offset. A request inside an envelope fails with REPL_TXN_BOUNDARY.

Ordinary batches still use REPL_ENTRIES. A checkpoint carries full row images and the producer window. Installing a snapshot with a transaction receipt marks the new segment with version 65537. A reader restarting from the checkpoint replays only the suffix. Upgrade the readers first. Keep the gate configured on every node that can become a source of upgraded history. A transaction receipt proves local sync. A primary failure before asynchronous shipping can lose that transaction. Inspect replica progress through the last offset before a planned promotion. The broker rejects cluster mode and synchronous replica receipts for this feature.

The [process test](../../crates/volts-broker/tests/replication_multiprocess.rs) compacts an initial batch into a checkpoint, installs it on a fresh replica, reopens the replica, ships a second batch, compares complete sorted state and offsets, promotes the replica and checks duplicate receipts again after restart. The [transport test](../../crates/volts-storage/src/transaction.rs) refuses a legacy cursor and a cursor inside a batch. Use [the downgrade test](../../scripts/test_dx_downgrade.py) with two broker paths to check that the earlier reader exits on the new header with identical WAL hashes and the upgraded reader restores the original receipt. The test uses a private copy.

## Evidence required

Test all byte truncations, checksum and semantic corruption, ordinary writes on both sides, mixed segment rotation, bounded readers, restore and retries with payload mismatch. Qualify 2, 8, 32 and 64 entries under sustained writes before enabling this path by default.
