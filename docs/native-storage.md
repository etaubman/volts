# Standalone native journal

This experimental storage path implements the local journal and recovery work for [S11](https://github.com/etaubman/volts/issues/542), [S12](https://github.com/etaubman/volts/issues/543) and the compatibility part of [P23](https://github.com/etaubman/volts/issues/470). A fresh data directory and the exact operator-approved catalog are required. Existing R2 journal and transaction files keep their original readers and versions.

## Start a disposable writer

Run from the repository root. Use a local filesystem with exclusive file locks, atomic rename, file sync and directory sync. The crash tests run on Linux. Provision the directory under a private parent. The operator must have write permission on the parent during activation. A trusted operator controls its contents throughout the process lifetime. Symlinks and parent-directory components are rejected.

```sh
root="$(mktemp -d)"
cargo run --locked -p volts-broker --features native-codecs --bin volts-broker -- \
  --codec-registry --create-native-root --native-mixed \
  --topic-manifest spec/sbe/v1/quote-durable.yaml \
  --codec-layout spec/sbe/v1/quote-durable.layout.json \
  --native-data-dir "$root"
```

The command uses the development profile and loopback defaults. The build feature makes the implementation available, and `--codec-registry` selects it at runtime. Keep `--create-native-root` **only for first activation**. A normal restart requires an existing compatible catalog. The example includes `--native-mixed` to permit authorized JSON access. Omit that flag for binary-only business access. Add `--enable-protobuf` for the additional opted-in adapter. A topic whose canonical format is Protobuf always requires its reader. All native declarations in a durable root must use journaled manifests. Use a separate root for a different schema, generation, topic set or codec identity. The server checks the installed catalog and each topic's reader floor before accepting writes. No binding handle persists on disk.

## Receipts and failure handling

- **WRITTEN** means the complete record reached the operating system. Machine failure can lose an unsynced suffix.
- **DURABLE** requires a successful sync of the journal through the exact offset, publication of a checksummed frontier and a directory sync. A strict retry of an earlier WRITTEN success can advance this floor. A barrier covers prior writes on that journal only.
- A rejected admission leaves the previous image, producer ledger and offset in place. An I/O error after handoff can leave an **unknown outcome**. The journal fences further appends and syncs. Restart with the same catalog, reconnect, bind again and retry the same producer ID, sequence and mutation. Changing the mutation under that identity is a conflict. Never infer that a timed-out request failed.
- The broker's native owner serializes buffered appends, inline strict barriers, periodic group sync, rotation and checkpoints. A slow disk or checkpoint can delay operations for that topic. The separate R2 WAL worker and its tuning modes do not service native journals. No replicated, quorum or transaction receipt is offered.

For the standalone quote configuration, a write with a producer tuple records the canonical mutation digest, exact offset and version. Recovery restores the last 16,384 producer events and a high-water event for every retained producer. A sequence below the high-water mark that has aged out of this window has an unknown outcome and cannot be silently reapplied.

## Recovery, retention and downgrade

The storage reader verifies the frontier and checks every retained segment in order before opening a writer. Each retained transition must link to its predecessor by key version and exact prior image, including deletion and reinsertion. Starting from the older cut, the reader reconstructs the latest checkpoint's selection of key and producer records and compares their offsets and SHA-256 digests. Two independently valid histories that disagree stop startup before any repair. The comparison uses temporary digests over the checked records and leaves the disk format unchanged.

If the latest cut is missing or damaged, the older cut and the complete, contiguous WAL suffix must validate. If only the older cut is missing or damaged, the current cut must validate. Its surviving rows at or below the retention floor seed the comparison. The first retained event for a key may then refer to a predecessor that was pruned. Recovery still checks every link available in the retained interval and every event selected by the current cut. A checksummed record from an unsupported descriptor or revision stops startup.

Only an incomplete final append in the active segment beyond the synced offset is eligible for truncation. The reader checks the available length, checksum bytes, header fields, expected offset and identity. Once the key is available it also checks the prior version and any present preimage bytes against recovered history. A partial header that already contradicts the format stops recovery. Complete bad checksums, gaps, missing durable records and torn sealed segments also stop recovery. A read-only restart leaves an eligible incomplete tail untouched.

The owner requests checkpoints at the configured commit and time intervals (`--checkpoint-every-commits` and `--checkpoint-interval-secs`) and on graceful shutdown. The native format keeps two published cuts regardless of the R2 retention setting. Each cut records the last event per key, including tombstones, and the producer history above, deduplicated by offset. It retains the preimage of each event for exact filter exits. The file is synced, renamed, directory-synced and reread before the frontier advances. A new segment begins at the next offset. Only after this sequence can segments fully covered by the older retained cut be removed. The previous cut and the complete suffix remain a recovery fallback. Unpublished temporary files and retired segments left by a crash have no authority over the frontier. A subsequent checkpoint finishes interrupted retirement.

Replay scans exclusive cursors through an inclusive cut with record-count and byte budgets. Each segment has an in-memory byte offset index rebuilt at open. A request for disk history before the retained floor expires explicitly. A partial recovery snapshot cannot be used as replay history. Keep checkpoints enabled to bound the size of the WAL and its offset index. Checkpoint work is proportional to the retained suffix, latest key images and producer state.

For withdrawal, stop writers, preserve the entire closed directory with its catalog, and back up the manifests, sidecars and matching executable separately. Restore into a fresh location and repeat the command with `--native-read-only` and the restored path. Check the last durable offset, key versions, tombstones and retry outcomes before resuming writes. Omit the creation flag on all restarts. Add `--native-no-bind` to suppress native subprotocol negotiation on a recovery reader. Keep `--native-mixed` for authorized JSON recovery reads. The reader still takes exclusive ownership. The switch applies to native topics. A missing or damaged identity requires a compatible backup. Never point an old writer at the root, remove guard files or hand-edit the catalog. To return to R2, restore the pre-pilot R2 backup separately and reconcile any later changes at the application level.

For a state-only migration, quiesce publishers, record the final producer positions and source cut, then export authorized logical rows with their versions and canonical digests. Use a fresh generation and verify the target independently. Consumers must resnapshot and producers must reconcile their last acknowledged positions. The pilot provides no automatic history-preserving migration or translation of old cursors.

For authenticated deployments, back up the operator auth file and `auth_state.json` with the root. The latter contains persisted revocations. Restoring only the seed file can restore access that was revoked after provisioning. Reader-only mode consults the saved revocations and leaves the restored bytes unchanged. Any policy changes made in that mode last only for the session of the broker process.

## File contract

New roots are built in a private sibling directory on the same filesystem. The writer creates and syncs every topic, segment, frontier, guard and catalog before it atomically renames the staging directory over an empty target and syncs its parent. A competing writer cannot replace an activated nonempty root. An interrupted staging directory has no authority.

All fixed-width integers are little-endian. Format and minimum reader are `0x00020002`. The earlier development-only format `0x00020001` used disposable test directories and has no in-place upgrade. The root and each numbered topic contain an immutable `topic-schemas-v1.json` descriptor, a `partition.lock` directory to prevent old broker lock-file creation, and an exclusively locked `segment-00000000.log` guard. The guard's unsupported version rejects legacy partition readers. Topic paths derive from sorted catalog ordinals. Client strings never become path components.

Each header is 68 bytes. It contains a four-byte tag, u32 version, SHA-256 of the exact topic or root descriptor, three u64 fields and CRC32C over the preceding 64 bytes.

| Tag | File | Three fields |
| --- | --- | --- |
| `VLOG` | Legacy reader guard | 0, 0, 0 |
| `VNWL` | `native-<first>.wal` | first offset, 0, 0 |
| `VNCP` | `state-<cut>.cut` | cut offset, record count, retry window |
| `VNFR` | `native.frontier` | synced offset, checkpoint cut, replay floor |

Offsets in names are zero-padded to 20 digits. WAL and checkpoint records use one decoder. Each record starts with `VNR2`, a u32 length covering the inner record and a CRC32C of the first eight bytes. A final CRC32C covers the full prefix and inner record. The inner header is exactly 116 bytes. All offsets below are relative to its start, 12 bytes after the record starts.

| Byte | Field |
| --- | --- |
| 0, 1 | u8 kind (1 replacement, 2 tombstone), u8 revision (1) |
| 2, 4 | u16 flags (bit 0 means producer present), u32 fixed length (116) |
| 8, 16, 24 | u64 commit offset, previous key version and ingest time in Unix nanoseconds |
| 32 | 32-byte topic descriptor digest bound to the segment generation and partition 0 |
| 64, 66 | u16 key and producer ID byte lengths |
| 68, 72 | u32 canonical image and auxiliary byte lengths |
| 76, 84 | u64 producer sequence and 32-byte request digest |
| 116 | UTF-8 key, optional UTF-8 producer ID, canonical image and optional auxiliary section |

Each replacement has a nonempty image. A tombstone has no new image and always carries the prior image. The only auxiliary section supported is a preimage with u8 tag 1, u8 revision 1, two zero bytes, u32 byte count and the prior canonical bytes. An insert has no preimage. Reinsertion after a deletion retains the tombstone version. This profile uses the original commit offset as the row version.

Absent producer IDs, sequences and digests are empty or zero. Unknown flags and nonzero reserved fields are refused. Each name is limited to 1,024 bytes and each image to 1 MiB. The maximum encoded record occupies 2,099,340 bytes, including prefix, auxiliary header and both checksums. The broker and layout can impose tighter limits.

## Verification

```sh
python3 spec/sbe/v1/storage_vectors.py
cargo test --locked -p volts-storage
cargo test --locked -p volts-storage --test native_journal --test native_rotation -- --nocapture
VOLTS_LEGACY_BIN_DIR=/path/to/independent/control/target/debug \
  cargo test --locked -p volts-storage --test native_journal -- \
  --ignored --exact unchanged_legacy_executables_refuse_before_modification
```

The last command requires an unchanged Linux `volts-broker` and `volts-durable-cli` from the pre-native revision. It tries both executables on a disposable root and its topic directory before and after the first record, compares the file inventory and bytes and reopens the data using the current reader. The Python standard library generator independently encodes the WAL, checkpoint and frontier vectors. The Rust process tests stop child writers at injected failure boundaries, kill them from an external observer and verify the recovered records, strict watermarks and continuation. These exercise process failure. Hardware power-loss and controller behavior require a separate qualification run.

### Broker process drill

Build the broker and the layout inspector from the same checkout. Use Python 3.11 or newer and the synchronous client in the `websockets` package (tested with 16.0). Choose a new output directory on a private Linux filesystem. The optional `--block-fsync` check requires Linux `strace` with syscall delay injection (tested with 6.13) and permission to trace a child.

```sh
cargo build --locked -p volts-broker --features native-codecs --bin volts-broker -p volts-codec --bin volts-layout
python3 scripts/native_recovery.py --out target/recovery-drill --auth --graceful --block-fsync
python3 scripts/native_fault_matrix.py --primary sbe --out target/recovery-sbe
python3 scripts/native_fault_matrix.py --primary protobuf --out target/recovery-protobuf
python3 -B -m unittest discover -v -s scripts -p 'test_native_restart.py'
```

The script runs only its own loopback processes, using an isolated copy of the executable. It obtains the expected layout fingerprint from the offline inspector. Python constructs binary envelopes and checks every delivery against independently specified offsets, versions, sequence numbers, change reasons and quote bytes. The run retains external ACK ledgers, process logs and private copies of the data. It first verifies explicit activation, including failures immediately before and after catalog publication. Publishers request the strict receipt extension and check the DURABLE floor in WELCOME.

1. Kill immediately after the first DURABLE acknowledgment in separate Protobuf and SBE roots. Check the exact bytes on disk, reopen, replay and retry each identity using the other codec. Verify JSON projection and require refusal if the primary Protobuf decoder is disabled. On the SBE root, submit different content under the same identity and require a conflict.
2. Write through offset 70 with a 64-entry memory history. Replay from offset 1 under an OPEN predicate. Verify the disk-backed filter exit at 2, re-entry at 68, deletion at 69 and reinsert at 70.
3. Kill again after the second checkpoint at 140. Restore the closed root into a new location, disable writes, check an expired bookmark and a retained replay, and verify the backup remains byte-identical. Repeat with native negotiation disabled and JSON recovery enabled.
4. Attempt startup with a different generation and a damaged middle record. Require refusal without mutation. Append an incomplete record header to another closed copy. Verify that only the writer repairs it and restores the exact original bytes.
5. Reject an append before handoff and check the key, offset and complete directory inventory. Then inject an error after sync. Require an unknown outcome, restart and resolve the same identity at the original offset 141 without duplicating the write. Repeat a conditional delete through writer completion, both ledger boundaries and pre-ACK failure. Reinsert and retry at 142. The external `conditional.jsonl` records each affected root inventory and durable frontier.
6. With `--block-fsync`, delay the first sync for two seconds. One session receives WRITTEN at 141. A second session requests a strict write at 142. Its ACK must wait until that offset is synced.
7. With `--auth`, revoke one of two credentials, kill the broker and restart a reader with the same seed. The revoked token must fail while the other can bind. Also remove a viewer’s quotes grant while a 4,096-row replay is running and check the in-stream policy barrier. With `--graceful`, inject a background sync error, check the fence through the admin API and resolve a strict retry on restart. Then check successful periodic sync at offset 142 and a final checkpoint on SIGTERM.

The second script runs 64 independent write and restart trials for each primary codec. Both the publisher and replay reader use the selected codec. It injects 16 faults for each of four cases. New roots exercise conditional insert and deletion of a single row. A root with two checkpoints and a pruned prefix exercises conditional replacement and deletion. Each trial requests a strict receipt, kills the writer, compares the synced offset with the expected boundary, reopens the root, retries twice and verifies one replay event. The per-trial observer captures the command, responses, durable frontiers and before, crash and recovery file hashes. The two catalog activation boundaries run separately in the first script.

Keep failed-run directories for inspection and choose a fresh path when repeating the drill.

## Verification scope

The isolated storage run passed 121 tests with four ignored. The archived-binary check ran separately and passed. The first implementation showed a short-lived lock after another thread forked. The reader now explicitly releases the advisory lock on drop. An early broker build also lost a revocation after restart. The native root now stores the auth state and the reader-only startup test checks the restored policy.

Three successful Linux drills on the same development binary passed through offset 142 and produced identical SBE and Protobuf ACK ledgers. Replay revocations followed 589, 885 and 518 rows. Each run observed zero further rows after the policy barrier. An intervening test run stopped when the fsync probe mistook a heartbeat for an early ACK. The corrected probe ignores heartbeats within the same deadline. The checkout was changing during integration. The hashes identify the exact executable and ledgers tested. The [control record](native-baseline.md) describes the host and parent revision.

| Artifact | SHA-256 |
| --- | --- |
| Broker | `b92270367d32ce375b0617a8c6790884edb905dc314eeee361c26346798092cf` |
| `observer.jsonl` | `c4597c8b05b1200cc14317e6396f9a947697fda2e0dec2ec03cdafffb98b9b61` |
| `protobuf-observer.jsonl` | `811a66c2fe2f376ce23c778c9f8862676dabf6ac191b814c0fda52770ba92d55` |
| Both `results.jsonl` case summaries | `aa92dcf2f986db7e09ca00b4dc2fbd7839c31afcd306a7e99d6da2d7a51da76c` |

An archived broker also committed seven DURABLE JSON writes to a fresh R2 root. After SIGKILL, both versions of the durable CLI recovered offset 7 and state digest `e7804f105aaa88507f6af6d041346acd82947f48451aca8b47595a18d4a7ca4f` from separate copies.

| Check | Evidence for this implementation |
| --- | --- |
| S03 A02 | The restart test holds IDs fixed and changes decimal scale, padding width, enum codes and the signed-minimum null convention independently. Both reader and writer startup reject the changes without modifying the root. The original layout still recovers the row and its receipt. |
| S11 A01–A02 | The unit gate holds one journal's strict barrier while a second journal syncs the same offset. The loopback drill checks separate sessions, pre-append rejection and unknown outcomes. |
| S11 A03, P23 A02 | [Archived control](native-baseline.md) broker and durable CLI refused both native paths before modification. The storage suite also runs the existing R2 and transaction tests. |
| S12 A01, P23 A01 | External observers check the 12 shared failpoints and six native-only boundaries, real SIGKILL restarts, typed replay and cross-codec producer retries. |
| P23 A03 | After the `AUTH_REVOKED` marker, a second writer commits offset 4,097. The viewer can still ping the broker and receives `DENIED` on a new bind. |
| S12 A02 | A storage reader holds a filter exit with a pruned predecessor while a writer rotates segments and evicts the pinned memory suffix. An independent oracle checks order, reason and membership through the original cut, followed by typed cursor expiry. The broker drill separately checks filtered replay across the memory floor. |
| S12 A03–A04 | Tests split real replacements and tombstones at every byte, reject impossible partial headers and checksums, and splice a valid WAL with a conflicting preimage or producer digest into another root. Other tests cover pruning, interrupted retirement, fallback, repeated cuts and producer eviction beyond 16,384 entries. |

All 128 conditional fault trials passed, 64 for each primary codec. Both case summaries report the same offsets, statuses and binary hash. The input layouts, body hashes and per-trial file inventories distinguish the two runs.

The broker holds the topic lock while assembling a bounded initial replay. The standalone readers replace the legacy text readers for this profile. Legacy tailers cannot attach to native roots. Writer rotation between pages is exercised directly at the storage API. Native expiration, R2 worker combinations, replication, and transaction replay are outside this standalone profile. These local checks provide no hardware power-loss, throughput or release qualification.
