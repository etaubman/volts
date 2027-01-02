//! Fault injection for WAL and checkpoint recovery: torn and zero-filled tails, garbage
//! final records, interrupted segment rotation, interrupted compaction, torn checkpoints
//! and stale temp files. Every case reopens the partition, checks it holds exactly the
//! writes that reached the disk intact, then appends and reopens again so a repaired tail
//! never hides later writes.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

use serial_test::serial;
use tempfile::TempDir;
use volts_model::{OrderRow, StateMutation};
use volts_storage::failpoint::{arm_failpoint, disarm_failpoint, FailPoint};
use volts_storage::format::SegmentHeader;
use volts_storage::partition::{
    generation_from_str, rebuild_shadow, shadow_checkpoint_job, DurablePartition,
};

const GEN: &str = "wal-faults";

struct DisarmFailpointOnDrop;

impl Drop for DisarmFailpointOnDrop {
    fn drop(&mut self) {
        disarm_failpoint();
    }
}

fn gen() -> [u8; 16] {
    generation_from_str(GEN)
}

fn row(key: &str, filled: i64) -> StateMutation {
    StateMutation::Replace(OrderRow {
        key: key.into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(filled),
    })
}

/// Write `n` rows over `keys` keys continuing after the committed offset; returns the
/// final committed offset.
fn write(part: &mut DurablePartition, n: u64, keys: u64) -> u64 {
    for _ in 0..n {
        let next = part.store.committed_offset() + 1;
        part.durable_write(
            row(&format!("k{}", next % keys), next as i64),
            "test",
            1,
            next,
            next,
            next,
        )
        .expect("write");
    }
    part.flush_wal().expect("flush");
    part.store.committed_offset()
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    v.sort();
    v
}

fn newest_segment(dir: &Path) -> PathBuf {
    segments(dir).pop().expect("a segment")
}

fn copy_dir(from: &Path) -> TempDir {
    let to = TempDir::new().unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        if e.path().is_file() {
            std::fs::copy(e.path(), to.path().join(e.file_name())).unwrap();
        }
    }
    to
}

fn append_bytes(path: &Path, bytes: &[u8]) {
    OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

/// Reference state: the same writes applied to a fresh partition.
fn reference(n: u64, keys: u64) -> (u64, String) {
    let dir = TempDir::new().unwrap();
    let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
    let off = write(&mut p, n, keys);
    (off, p.state_digest())
}

/// After recovery, more writes land at the next offsets and survive another reopen.
fn assert_appends_survive(dir: &Path, recovered: u64) {
    let mut p = DurablePartition::open(dir, gen()).expect("reopen");
    assert_eq!(p.store.committed_offset(), recovered);
    let after = write(&mut p, 7, 1_000_000);
    assert_eq!(after, recovered + 7);
    let digest = p.state_digest();
    drop(p);
    let p = DurablePartition::open(dir, gen()).expect("reopen after append");
    assert_eq!(
        p.store.committed_offset(),
        recovered + 7,
        "appends were lost"
    );
    assert_eq!(p.state_digest(), digest);
}

#[test]
#[serial]
fn torn_final_record_at_every_byte_recovers_the_prefix_and_keeps_appending() {
    let base = TempDir::new().unwrap();
    let mut p = DurablePartition::open(base.path(), gen()).unwrap();
    write(&mut p, 19, 7);
    let seg = newest_segment(base.path());
    let before = std::fs::metadata(&seg).unwrap().len();
    write(&mut p, 1, 7);
    drop(p);
    let after = std::fs::metadata(&seg).unwrap().len();
    assert!(after > before + 8);
    let (want_off, want_digest) = reference(19, 7);
    for cut in before..after {
        let dir = copy_dir(base.path());
        let seg = newest_segment(dir.path());
        OpenOptions::new()
            .write(true)
            .open(&seg)
            .unwrap()
            .set_len(cut)
            .unwrap();
        let p = DurablePartition::open(dir.path(), gen()).expect("open torn");
        assert_eq!(p.store.committed_offset(), want_off, "cut at byte {cut}");
        assert_eq!(p.state_digest(), want_digest, "cut at byte {cut}");
        drop(p);
        assert_appends_survive(dir.path(), want_off);
    }
}

#[test]
#[serial]
fn zero_filled_tail_is_truncated_instead_of_hiding_later_appends() {
    // Power loss after the file size grew but before the data blocks were written leaves
    // zeros at the tail (also seen with preallocated files).
    for zeros in [8usize, 13, 4096] {
        let dir = TempDir::new().unwrap();
        let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
        let off = write(&mut p, 10, 4);
        let digest = p.state_digest();
        drop(p);
        append_bytes(&newest_segment(dir.path()), &vec![0u8; zeros]);
        let p = DurablePartition::open(dir.path(), gen()).expect("open zero tail");
        assert_eq!(p.store.committed_offset(), off, "{zeros} zero bytes");
        assert_eq!(p.state_digest(), digest);
        drop(p);
        assert_appends_survive(dir.path(), off);
    }
}

#[test]
#[serial]
fn garbage_final_record_is_a_torn_tail() {
    let cases: [(&str, Vec<u8>); 3] = [
        ("bad checksum", {
            let mut f = volts_storage::format::wrap_record(br#"{"offset":11}"#);
            *f.last_mut().unwrap() ^= 0xff;
            f
        }),
        (
            "valid frame, not an entry",
            volts_storage::format::wrap_record(br#"{"corrupt":true}"#),
        ),
        ("length past the end", vec![0xff, 0xff, 0, 0, 1, 2, 3, 4, 5]),
    ];
    for (case, garbage) in cases {
        let dir = TempDir::new().unwrap();
        let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
        let off = write(&mut p, 10, 4);
        drop(p);
        append_bytes(&newest_segment(dir.path()), &garbage);
        let p = DurablePartition::open(dir.path(), gen()).unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!(p.store.committed_offset(), off, "{case}");
        drop(p);
        assert_appends_survive(dir.path(), off);
    }
}

#[test]
#[serial]
fn interior_corruption_is_never_truncated_away() {
    let dir = TempDir::new().unwrap();
    let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
    write(&mut p, 30, 5);
    drop(p);
    let seg = newest_segment(dir.path());
    let mut bytes = std::fs::read(&seg).unwrap();
    let len = bytes.len();
    // Flip a byte inside an early record's payload; valid records follow it.
    bytes[48 + 20] ^= 0xff;
    std::fs::write(&seg, &bytes).unwrap();
    // Refusing to open is fine too; silently opening with the tail cut off is not.
    if let Ok(p) = DurablePartition::open(dir.path(), gen()) {
        assert_eq!(p.recovery_status, "quarantined_interior");
    }
    assert_eq!(
        std::fs::metadata(&seg).unwrap().len() as usize,
        len,
        "valid records after interior corruption must stay on disk"
    );
}

fn small_segments(dir: &Path) -> DurablePartition {
    let mut p = DurablePartition::open(dir, gen()).unwrap();
    p.set_wal_segment_bytes(600);
    p
}

fn next_segment_path(dir: &Path) -> PathBuf {
    let newest = newest_segment(dir);
    let id: u32 = newest
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .trim_start_matches("segment-")
        .parse()
        .unwrap();
    dir.join(format!("segment-{:08}.log", id + 1))
}

fn header_first_offset(path: &Path) -> u64 {
    let bytes = std::fs::read(path).unwrap();
    SegmentHeader::decode(&bytes[..48])
        .expect("valid header")
        .first_offset
}

#[test]
#[serial]
fn rotation_failpoints_at_each_stage_leave_recoverable_prefix() {
    for fp in [
        FailPoint::BeforeSegmentRotate,
        FailPoint::AfterSegmentRotate,
    ] {
        let dir = TempDir::new().unwrap();
        let mut p = small_segments(dir.path());
        let off = write(&mut p, 40, 6);
        let digest = p.state_digest();
        arm_failpoint(fp.name());
        let _disarm = DisarmFailpointOnDrop;
        let _crash = (0..15).find(|_| {
            let next = p.store.committed_offset() + 1;
            p.durable_write(
                row(&format!("fp{next}"), next as i64),
                "test",
                1,
                next,
                next,
                next,
            )
            .is_err()
        });
        drop(p);
        let reopened = DurablePartition::open(dir.path(), gen()).expect("reopen after failpoint");
        assert!(
            reopened.store.committed_offset() >= off,
            "{fp:?}: prefix must survive"
        );
        let recovered = reopened.store.committed_offset();
        drop(reopened);
        assert_appends_survive(dir.path(), recovered);
        let _ = digest;
    }
}

#[test]
#[serial]
fn interrupted_successor_part_is_replaced_on_rotation() {
    let dir = TempDir::new().unwrap();
    let mut p = small_segments(dir.path());
    let off = write(&mut p, 50, 6);
    let digest = p.state_digest();
    assert!(segments(dir.path()).len() >= 2);
    drop(p);
    let next_id = segments(dir.path()).len() as u32;
    let part = dir.path().join(format!("segment-{next_id:08}.log.part"));
    std::fs::write(&part, b"stale-partial").unwrap();
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(p.store.committed_offset(), off);
    assert_eq!(p.state_digest(), digest);
    drop(p);
    let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
    let after = write(&mut p, 8, 6);
    assert!(after > off);
    drop(p);
    assert_appends_survive(dir.path(), after);
    assert!(
        !part.exists() || part.metadata().map(|m| m.len() > 8).unwrap_or(false),
        "stale part must not survive as the only successor"
    );
}

#[test]
#[serial]
fn interrupted_segment_rotation_recovers_and_records_the_true_first_offset() {
    // A rotation that crashed after creating the next segment, before (or while) writing
    // its 48-byte header.
    for header_bytes in [0usize, 1, 20, 47] {
        let dir = TempDir::new().unwrap();
        let mut p = small_segments(dir.path());
        let off = write(&mut p, 40, 6);
        let digest = p.state_digest();
        assert!(segments(dir.path()).len() > 2);
        drop(p);
        let next = next_segment_path(dir.path());
        let header = SegmentHeader {
            magic: volts_storage::format::MAGIC_SEGMENT,
            format_version: volts_storage::FORMAT_VERSION,
            generation: gen(),
            partition: 0,
            first_offset: off + 1,
            created_ns: 0,
            header_crc: 0,
        }
        .encode();
        std::fs::write(&next, &header[..header_bytes]).unwrap();
        let p = DurablePartition::open(dir.path(), gen())
            .unwrap_or_else(|e| panic!("{header_bytes} header bytes: {e}"));
        assert_eq!(
            p.store.committed_offset(),
            off,
            "{header_bytes} header bytes"
        );
        assert_eq!(p.state_digest(), digest);
        drop(p);
        assert_appends_survive(dir.path(), off);
        assert_eq!(
            header_first_offset(&next),
            off + 1,
            "{header_bytes} header bytes: the repaired segment names its first entry"
        );
    }
}

/// Checkpoint the way the broker does: a shadow store advanced from the WAL, then
/// compaction of the segments every retained checkpoint covers.
fn shadow_checkpoint(p: &mut DurablePartition, retain: usize) -> u64 {
    let cut = p.begin_shadow_checkpoint();
    let shadow = rebuild_shadow(&p.dir).unwrap();
    let job = shadow_checkpoint_job(shadow, cut).unwrap();
    let written = job.write().unwrap();
    let at = written.cut;
    p.finish_checkpoint(written, retain).unwrap();
    at
}

#[test]
#[serial]
fn interrupted_compaction_and_torn_newest_checkpoint_recover_exactly() {
    let dir = TempDir::new().unwrap();
    let mut p = small_segments(dir.path());
    p.set_wal_retention(5);
    write(&mut p, 60, 9);
    let first = shadow_checkpoint(&mut p, 2);
    write(&mut p, 60, 9);
    let before_second = segments(dir.path()).len();
    let second = shadow_checkpoint(&mut p, 2);
    assert!(second > first);
    assert!(
        segments(dir.path()).len() < before_second,
        "compaction deleted the segments behind the older checkpoint"
    );
    let off = write(&mut p, 25, 9);
    let digest = p.state_digest();
    drop(p);
    let (ref_off, ref_digest) = reference(off, 9);
    assert_eq!((off, digest.clone()), (ref_off, ref_digest));

    // Compaction interrupted midway: only some of the deletable segments are gone. The
    // oldest remaining segment is still covered by the oldest checkpoint.
    let partial = copy_dir(dir.path());
    let segs = segments(partial.path());
    std::fs::remove_file(&segs[0]).unwrap();
    let p = DurablePartition::open(partial.path(), gen()).unwrap();
    assert_eq!(p.store.committed_offset(), off);
    assert_eq!(p.state_digest(), digest);
    drop(p);
    assert_appends_survive(partial.path(), off);

    // The newest checkpoint torn in half (rename survived, data did not): recovery uses
    // the older checkpoint plus the WAL that compaction kept for it.
    for (case, damage) in [("payload", 0.5f64), ("footer", 0.999)] {
        let torn = copy_dir(dir.path());
        let cp = torn.path().join(format!("checkpoint-{second}.snap"));
        let len = std::fs::metadata(&cp).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&cp)
            .unwrap()
            .set_len((len as f64 * damage) as u64)
            .unwrap();
        let p = DurablePartition::open(torn.path(), gen()).unwrap();
        assert_eq!(
            p.recovery_status,
            format!("restored_older_checkpoint_{first}"),
            "{case}"
        );
        assert_eq!(p.store.committed_offset(), off, "{case}");
        assert_eq!(p.state_digest(), digest, "{case}");
        drop(p);
        assert_appends_survive(torn.path(), off);
    }
}

#[test]
#[serial]
fn checkpoint_with_a_tampered_body_digest_is_not_trusted() {
    let dir = TempDir::new().unwrap();
    let mut p = small_segments(dir.path());
    write(&mut p, 30, 4);
    let cut = shadow_checkpoint(&mut p, 2);
    let _off = write(&mut p, 5, 4);
    let digest = p.state_digest();
    drop(p);
    let cp = dir.path().join(format!("checkpoint-{cut}.snap"));
    let mut bytes = std::fs::read(&cp).unwrap();
    bytes[56] ^= 0x04;
    std::fs::write(&cp, bytes).unwrap();
    assert!(
        volts_storage::checkpoint::load_checkpoint(&cp).is_err(),
        "body tamper must fail digest validation"
    );
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(
        p.state_digest(),
        digest,
        "WAL must re-establish the true prefix"
    );
    assert_ne!(p.recovery_status, format!("restored_checkpoint_{cut}"));
}

#[test]
#[serial]
fn checkpoint_with_a_corrupt_footer_is_not_trusted() {
    let dir = TempDir::new().unwrap();
    let mut p = small_segments(dir.path());
    p.set_wal_retention(5);
    write(&mut p, 30, 4);
    let first = shadow_checkpoint(&mut p, 2);
    write(&mut p, 30, 4);
    let second = shadow_checkpoint(&mut p, 2);
    let off = write(&mut p, 5, 4);
    let digest = p.state_digest();
    drop(p);
    let cp = dir.path().join(format!("checkpoint-{second}.snap"));
    let mut bytes = std::fs::read(&cp).unwrap();
    let pos = bytes.len() - 3;
    bytes[pos] ^= 0x5a;
    std::fs::write(&cp, &bytes).unwrap();
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(
        p.recovery_status,
        format!("restored_older_checkpoint_{first}")
    );
    assert_eq!(p.store.committed_offset(), off);
    assert_eq!(p.state_digest(), digest);
}

#[test]
#[serial]
fn stale_checkpoint_temp_files_are_ignored_and_removed() {
    let dir = TempDir::new().unwrap();
    let mut p = small_segments(dir.path());
    p.set_wal_retention(5);
    write(&mut p, 30, 4);
    let cut = shadow_checkpoint(&mut p, 2);
    let off = write(&mut p, 5, 4);
    drop(p);
    // A crash between writing the temp file and renaming it, at a later cut.
    let tmp = dir.path().join(format!(".checkpoint-{}.tmp", off + 100));
    std::fs::write(&tmp, b"VSNPpartial").unwrap();
    std::fs::write(dir.path().join("manifest.json.tmp"), b"{").unwrap();
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(p.recovery_status, format!("restored_checkpoint_{cut}"));
    assert_eq!(p.store.committed_offset(), off);
    assert!(!tmp.exists(), "stale checkpoint temp file removed");
    assert!(!dir.path().join("manifest.json.tmp").exists());
}

/// A partition of small segments with one checkpoint behind a few more writes. Returns the
/// checkpoint's cut, the final offset and the state digest.
fn checkpointed(dir: &Path) -> (u64, u64, String) {
    let mut p = small_segments(dir);
    write(&mut p, 60, 9);
    let cut = shadow_checkpoint(&mut p, 2);
    let off = write(&mut p, 25, 9);
    (cut, off, p.state_digest())
}

/// The state replayed from the WAL alone, decoding every record.
fn replayed_from_start(dir: &Path) -> (u64, String) {
    let mut store = volts_model::OwnerStore::default();
    volts_storage::journal::replay_dir(dir, &mut store, 0).unwrap();
    (store.committed_offset(), store.state_digest())
}

#[test]
#[serial]
fn a_checkpoint_and_its_suffix_recover_what_the_whole_wal_holds() {
    let dir = TempDir::new().unwrap();
    let (cut, off, digest) = checkpointed(dir.path());
    assert_eq!(replayed_from_start(dir.path()), (off, digest.clone()));

    // The cut can fall anywhere in a segment, and covered segments may name their first
    // entry one low, as older builds wrote them.
    for path in segments(dir.path()) {
        let mut bytes = std::fs::read(&path).unwrap();
        let mut header = SegmentHeader::decode(&bytes[..48]).unwrap();
        header.first_offset -= 1;
        bytes[..48].copy_from_slice(&header.encode());
        std::fs::write(&path, bytes).unwrap();
    }
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(p.recovery_status, format!("restored_checkpoint_{cut}"));
    assert_eq!(
        (p.store.committed_offset(), p.state_digest()),
        (off, digest)
    );
    drop(p);
    assert_appends_survive(dir.path(), off);
}

#[test]
#[serial]
fn records_a_checkpoint_covers_are_still_checksummed_but_not_decoded() {
    let dir = TempDir::new().unwrap();
    let (cut, off, digest) = checkpointed(dir.path());

    let corrupt = copy_dir(dir.path());
    let first = segments(corrupt.path()).remove(0);
    let mut bytes = std::fs::read(&first).unwrap();
    bytes[48 + 20] ^= 0xff;
    std::fs::write(&first, &bytes).unwrap();
    let p = DurablePartition::open(corrupt.path(), gen()).unwrap();
    assert_eq!(p.recovery_status, "quarantined_interior");
    assert_eq!(p.store.committed_offset(), off);
    assert_eq!(p.state_digest(), digest, "the checkpoint covers the damage");

    let mut visited = Vec::new();
    let mut store = volts_storage::checkpoint::load_checkpoint(
        &dir.path().join(format!("checkpoint-{cut}.snap")),
    )
    .unwrap()
    .store;
    // A covered record that would not decode is never looked into.
    let mut segment = std::fs::read(segments(dir.path()).remove(0)).unwrap();
    segment.extend(volts_storage::format::wrap_record(
        br#"{"offset":1,"unreadable":true}"#,
    ));
    std::fs::write(segments(dir.path()).remove(0), segment).unwrap();
    let stats =
        volts_storage::journal::replay_dir_visit(dir.path(), &mut store, cut, |entry, _| {
            visited.push(entry.offset)
        })
        .unwrap()
        .stats;
    assert_eq!(visited, (cut + 1..=off).collect::<Vec<_>>());
    assert!(!stats.torn_tail && !stats.quarantined && stats.missing_after.is_none());
    assert_eq!(store.state_digest(), digest);
}

#[test]
#[serial]
fn a_missing_segment_is_reported_only_when_the_checkpoint_does_not_cover_it() {
    let dir = TempDir::new().unwrap();
    let (cut, off, digest) = checkpointed(dir.path());
    let segs = segments(dir.path());
    let suffix = segs
        .iter()
        .position(|s| header_first_offset(s) > cut)
        .unwrap();
    assert!(suffix > 2 && suffix + 2 < segs.len());

    let covered = copy_dir(dir.path());
    std::fs::remove_file(&segments(covered.path())[1]).unwrap();
    let p = DurablePartition::open(covered.path(), gen()).unwrap();
    assert_eq!(p.recovery_status, format!("restored_checkpoint_{cut}"));
    assert_eq!(
        (p.store.committed_offset(), p.state_digest()),
        (off, digest)
    );

    let lost = header_first_offset(&segs[suffix]);
    std::fs::remove_file(&segs[suffix]).unwrap();
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(
        p.recovery_status,
        format!("missing_entries_after_{}", lost - 1)
    );
}

#[test]
#[serial]
fn a_rejected_record_sharing_the_cut_offset_stays_behind_the_checkpoint() {
    let dir = TempDir::new().unwrap();
    let mut p = DurablePartition::open(dir.path(), gen()).unwrap();
    write(&mut p, 10, 3);
    // Deleting an absent key is journaled as a no-op at the next offset, which the next
    // applied record then takes.
    let absent = StateMutation::Delete {
        key: "absent".into(),
    };
    p.durable_write(absent, "other", 1, 1, 11, 11).unwrap();
    assert_eq!(write(&mut p, 1, 3), 11);
    shadow_checkpoint(&mut p, 2);
    let off = write(&mut p, 3, 3);
    let digest = p.state_digest();
    drop(p);
    let p = DurablePartition::open(dir.path(), gen()).unwrap();
    assert_eq!(p.recovery_status, "restored_checkpoint_11");
    assert_eq!(
        (p.store.committed_offset(), p.state_digest()),
        (off, digest)
    );
}

/// Q02-11. The uninstalled newer image contains one more row than the
/// recoverable log. Its intact footer must never make it authoritative.
#[test]
#[ignore = "nightly strict receipt crash matrix"]
#[serial]
fn q02_11_failed_replacement_and_torn_suffix_keep_the_older_cut() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let mut p = small_segments(root);
    write(&mut p, 5, 100);
    assert_eq!(p.checkpoint(2).unwrap(), 5);
    let older = root.join("checkpoint-5.snap");
    let original = std::fs::read(&older).unwrap();
    write(&mut p, 6, 100);
    // Force rotation before the last three records so that the damage
    // below is strictly after the installed cut.
    while header_first_offset(&newest_segment(root)) <= 5 {
        assert!(write(&mut p, 1, 100) < 30);
    }
    p.set_wal_segment_bytes(1 << 20);
    let suffix = newest_segment(root);
    let start = std::fs::metadata(&suffix).unwrap().len();
    let valid = write(&mut p, 2, 100);
    let last = std::fs::metadata(&suffix).unwrap().len();
    let lost = write(&mut p, 1, 100);
    assert_eq!(newest_segment(root), suffix);
    {
        let _guard = DisarmFailpointOnDrop;
        arm_failpoint(FailPoint::BeforeCheckpointRename.name());
        assert!(p.checkpoint(2).is_err());
    }
    drop(p);
    assert_eq!(std::fs::read(&older).unwrap(), original);
    assert!(!root.join(format!("checkpoint-{lost}.snap")).exists());
    let tmp = root.join(format!(".checkpoint-{lost}.tmp"));
    assert!(volts_storage::checkpoint::load_checkpoint(&tmp).is_ok());
    assert!(std::fs::metadata(&suffix).unwrap().len() > last + 6);
    OpenOptions::new()
        .write(true)
        .open(&suffix)
        .unwrap()
        .set_len(last + 6)
        .unwrap();

    let damaged = copy_dir(root);
    let bad = newest_segment(damaged.path());
    let mut bytes = std::fs::read(&bad).unwrap();
    bytes[start as usize + 8] ^= 1;
    std::fs::write(&bad, &bytes).unwrap();
    if let Ok(part) = DurablePartition::open(damaged.path(), gen()) {
        assert_eq!(part.recovery_status, "quarantined_interior");
        assert!(part.store.committed_offset() < valid);
    }
    assert_eq!(std::fs::read(bad).unwrap(), bytes);

    let p = DurablePartition::open(root, gen()).unwrap();
    assert_eq!(p.latest_checkpoint().unwrap().offset, 5);
    assert_eq!(p.store.committed_offset(), valid);
    assert!(!tmp.exists());
    for i in 1..=valid {
        assert_eq!(
            p.store.row(&format!("k{i}")).unwrap().filled,
            Some(i as i64)
        );
    }
    assert!(p.store.row(&format!("k{lost}")).is_none());
    drop(p);
    assert_appends_survive(root, valid);
}
