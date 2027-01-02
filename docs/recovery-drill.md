# Restore a recorded partition cut

Use this rehearsal to decide whether a **quiesced single partition** can be
recovered before a known bad batch. It uses disposable directories. An online
service backup also needs a coordinated cut of the catalog, security state,
queues, producer identities, bookmarks and every required topic. This drill
does not capture those dependencies.

## Rehearse before an incident

Run `cargo test --locked -p volts-storage --test recovery_drill -- --nocapture`.
The test `restore_recorded_cut_before_bad_import` rotates real WAL segments,
checkpoints at 8 and archives the closed partition at 12. It deletes a row
at 13 on the source. A separate process checks the clone against the saved
state digest. The test verifies the checkpoint, the four ordered producer
sequences after 8 and unchanged source and archive inventories.

One Windows rehearsal copied 4,755 bytes and took 419 ms from verification
of the archive through copying, process startup and replay checks. It omitted
one later committed operation. This small fixture uses the same host and
filesystem and establishes no service recovery time or device-loss objective.

## Operator procedure for an isolated partition

1. Drain admissions and finish accepted work. Require a successful WAL flush
   and a synced offset equal to the agreed cut. Record generation, offset,
   checkpoint, state digest and the time the cut was taken. Close the writer
   and stop cleanup before copying. A checkpoint by itself is insufficient.
2. Inventory every regular file by name, length and SHA-256. Keep the
   ledger independently of the archive. Copy into a fresh location and
   compare both inventories with the ledger. Stop on a missing, changed,
   additional or non-regular entry. The rehearsal rejects a truncated file
   and then the missing file. It assumes a trusted ledger.
3. Choose an archived cut recorded before the bad operation. Refuse an
   ambiguous timestamp or a request between recorded cuts. Never trim WAL
   bytes to approximate a time. Record the omitted range from cut + 1
   through the last known durable head. Treat an unknown head as unknown
   exposure. Preserve the newer source for reconciliation.
4. Repeat verification and copy into an empty, isolated scratch location.
   Use no broker listeners, credentials or outgoing replication. Run
   `cargo run --locked -p volts-storage --bin volts-durable-cli -- digest <scratch> <generation>`
   **only on the scratch copy**. Opening can repair a tail and remove
   temporary files. Require the exact cut and digest. Check the expected
   recovery status and ordered suffix using the rehearsal assertions.
   On any discrepancy quarantine the scratch copy, retain the evidence
   and investigate before trying a different verified point.
5. Recheck archive and source inventories. Record elapsed time, bytes,
   excluded operations and results. Stop before attaching the clone to
   production. This procedure grants no new writer epoch or access rights.

## Separate native rollback rehearsal

After building the native broker and layout inspector, run
`python scripts/native_recovery.py --out <new-directory>` with Python 3.11+
and the websockets synchronous client. The drill kills the writer, copies
the native root after offset 140, rejects writes on the reader, checks
snapshot and replay across the retained floor and compares file hashes
before allowing a disposable writer to reconcile 141. Keep its log and
observer ledger. This tests reader-only rollback with the current reader.
It cannot certify an older executable or a replicated native deployment.
