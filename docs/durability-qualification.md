# Journal and failover qualification

Run from the repository root with Cargo, Python 3.11+ and loopback access.
Run one tier at a time because broker tests reserve ports.

| Tier | Command | Coverage |
| --- | --- | --- |
| PR | `python scripts/qualify_durability.py pr` | I/O faults, six crash trials, byte tears, restart, catch-up, fencing, promotion and bookmark replay |
| Nightly | `python scripts/qualify_durability.py nightly` | PR plus the full storage package, 29 abrupt exits, broker checkpoint churn and native recovery with both codecs |

Nightly requires the Python websockets synchronous client. Its output includes
a fresh system temporary directory for the broker logs, external ACK
ledgers, SHA-256 inventories and per-trial results. Preserve it on failure.
Use a local scratch directory outside file synchronization services. Set
TEMP on Windows or TMPDIR on Unix to choose the rehearsal volume before
starting the command. On Windows a synchronized checkout saw access denied
during activation and an uncertain write at offset 91 in separate trials.
The latter recovered all 90 confirmed writes and the complete uncertain
record on a clone. These observations do not establish the underlying cause.
Each native codec runs 16 boundaries against insert, delete, replace with
history and delete with history. Run the storage sweep alone with
`cargo test --locked -p volts-storage --lib qualification:: -- --include-ignored`.

## What a passing run establishes

* `io_fences_and_restarts` injects disk full, I/O error and a flushed prefix
  at the data write. `failed_barriers_preserve_prior_receipts` fails file
  sync and native frontier replacement or directory sync. The writer stops
  admitting new records. The prior synced pair survives. A complete write
  whose sync failed may be present on restart. Reconcile before retrying.
* `older_job_cannot_cover_later_rotations` delays or fails the job holding
  retired files. Completion covers only the submitted offset. A later
  inline barrier cannot pass an outstanding job. Legacy foreground sync
  uses sync_all and background jobs use sync_data in file order.
* `crash_smoke` and `crash_sweep` require the child to exit at the selected
  point without unwinding. The sweep includes a retired-file job, checkpoint
  directory sync and both sides of native frontier replacement. Each run starts from two synced rows and a
  checkpoint. The parent checks the recovered state, continues writing,
  reopens and checks the ordered suffix at every cursor. A native cursor
  below the checkpoint floor must fail. The native strict path syncs
  the journal, syncs a temporary frontier, replaces it and calls directory
  sync before reporting progress. The reader-only open cannot append.
* `w0_catch_up_promote_restart_preserves_epoch_and_exact_suffix` kills a
  primary **after** observing the replica reach the data and bookmark cut.
  It checks a single epoch increment, the promoted suffix, new writes and
  bookmark progress across another restart.
  `w0_torn_replica_catches_up_before_promotion` stops a replica at 8,
  appends and syncs only the first 16 bytes of the primary's ninth frame
  to the replica log, then requires catch-up to 16 and bookmark 11 before
  killing the primary. It checks the stopped replica's WAL at 8 and 18,
  including two new writes after promotion, then checks both full and
  named replay on restart. Both W0 cases require a local DURABLE receipt
  with the matching request ID and exact offset for every publish.
  Separately,
  `sync_ack_named_bookmark_resumes_strictly_after_the_ack_on_a_promoted_replica`
  kills immediately after a synchronous bookmark ACK.
  These are JSON replication trials. Native topics are single-node.

## Failure model

The OS and filesystem remain running. A forced process exit preserves
kernel buffers. A complete unacknowledged record can survive, while
process-buffered bytes and a torn final record can be lost. A local
durable receipt requires the sync watermark to cover the offset.
An applied or written position does not establish that watermark.
Replica catch-up alone does not prove remote fsync. No trial simulates
loss of power, a lying device, independent loss of both hosts, or two
unfenced writers. Directory sync is a no-op outside Unix. Injected
directory failures there test error handling only.
