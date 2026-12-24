//! Check the durable tools against real journals in temporary directories.

use std::{collections::BTreeMap, fs, path::Path, process::Command};

use serde_json::{json, Value};
use tempfile::tempdir;
use volts_model::{OrderRow, StateMutation};
use volts_storage::{
    failpoint::{arm_failpoint, disarm_failpoint, FailPoint},
    format::{golden_segment_header_bytes, FormatError, SegmentHeader},
    journal::JournalError,
    partition::{generation_from_str, DurableError},
    recovery::{golden_append_noise, inject_interior_bad_checksum, recover_partition},
    replay::{rebuild_engine_at_path, synchronized_cut, ReplayCursor, ReplayEngine},
    DurablePartition,
};

const GENERATION: &str = "v17-subprocess";

fn replace(i: u64) -> StateMutation {
    StateMutation::Replace(OrderRow {
        key: format!("K{i}"),
        region: "APAC".into(),
        status: "WORKING".into(),
        filled: Some(i as i64),
    })
}

fn populate(dir: &Path) -> DurablePartition {
    let mut p = DurablePartition::open(dir, generation_from_str(GENERATION)).unwrap();
    for i in 1..=3 {
        let ack = p.durable_write(replace(i), "writer", 1, i, i, i).unwrap();
        assert_eq!(ack.offset, i);
    }
    p.flush_wal().unwrap();
    p
}

fn command(args: &[&str], code: i32) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_volts-durable-cli"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(code), "{args:?}: {out:?}");
    if code == 0 {
        assert!(out.stderr.is_empty());
        String::from_utf8(out.stdout).unwrap()
    } else {
        assert!(out.stdout.is_empty());
        String::from_utf8(out.stderr).unwrap()
    }
}

#[test]
fn cli_reopens_checkpoint_and_reports_data_or_manifest_errors() {
    let tmp = tempdir().unwrap();
    let path = tmp.path();
    let dir = path.to_str().unwrap();
    assert!(command(&["backup-meta", dir], 1).contains("missing manifest"));
    assert!(command(&["recover-verify", dir], 1).contains("read expected"));
    assert!(command(&["digest", dir], 2).contains("GENERATION"));
    let mut p = populate(path);
    p.checkpoint(1).unwrap();
    let digest = p.state_digest();
    drop(p);
    let out: Value = serde_json::from_str(&command(&["digest", dir, GENERATION], 0)).unwrap();
    assert_eq!(out, json!({"digest": digest, "offset": 3}));
    assert_eq!(
        command(&["backup-meta", dir], 0),
        format!("backup-ok {}\n", path.join("manifest.json").display())
    );
    let expected = path.join("expected.json");
    for (data, reason) in [
        (json!({"digest":"wrong", "offset":3}), "digest mismatch"),
        (json!({"digest":digest, "offset":2}), "offset mismatch"),
    ] {
        fs::write(&expected, data.to_string()).unwrap();
        assert!(command(&["recover-verify", dir], 1).contains(reason));
    }
    fs::write(expected, out.to_string()).unwrap();
    assert_eq!(
        command(&["recover-verify", dir], 0),
        "recover-verify PASS offset=3\n"
    );
}

#[test]
fn replay_seeks_before_tied_events_and_paces_batches_without_skipping() {
    let dir = tempdir().unwrap();
    let digest = populate(dir.path()).state_digest();
    let store = rebuild_engine_at_path(dir.path(), 0);
    assert_eq!(store.state_digest(), digest);
    let mut replay = ReplayEngine::load_from_store(&store, &BTreeMap::from([(2, 10), (3, 10)]));
    assert_eq!(synchronized_cut(&replay.events, 0)[&0], 0);
    assert_eq!(synchronized_cut(&replay.events, 10)[&0], 3);
    let mut cursor = ReplayCursor::default();
    assert_eq!(replay.seek_timestamp(&mut cursor, 11), 3);
    assert_eq!(replay.seek_timestamp(&mut cursor, 1), 0);
    assert_eq!(replay.seek_timestamp(&mut cursor, 10), 1);
    assert_eq!(cursor.ingest_ns, 1);
    let mut last = 0;
    cursor.speed = 2.0;
    assert!(replay
        .next_batch(&mut cursor, 2, 499_999, &mut last)
        .is_empty());
    assert_eq!((cursor.offset, last), (1, 0));
    assert_eq!(
        replay.next_batch(&mut cursor, 1, 500_000, &mut last)[0].offset,
        2
    );
    cursor.paused = true;
    cursor.pending_step = true;
    assert_eq!(
        replay.next_batch(&mut cursor, 1, 500_001, &mut last)[0].offset,
        3
    );
    assert!(!cursor.pending_step);
    assert!(replay
        .next_batch(&mut cursor, 1, 2_000_000, &mut last)
        .is_empty());
    assert_eq!(last, 500_001);
}

#[test]
fn checksum_fault_stops_before_the_bad_record_and_trailing_noise_retains_the_prefix() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    let digest = populate(dir).state_digest();
    let segment = dir.join("segment-00000000.log");
    let good = recover_partition(dir, 0);
    assert_eq!(good.status, "ok");
    assert_eq!(good.state_digest, digest);
    golden_append_noise(&segment, b"not a journal entry").unwrap();
    let noisy = recover_partition(dir, 0);
    assert!(noisy.torn_tail && !noisy.quarantined);
    assert_eq!(noisy.state_digest, digest);
    // Flip one payload byte in the second frame, leaving the third intact.
    let bytes = fs::read(&segment).unwrap();
    let header = golden_segment_header_bytes().len();
    let first_len = u32::from_le_bytes(bytes[header..header + 4].try_into().unwrap()) as usize;
    inject_interior_bad_checksum(&segment, header + first_len + 8 + 4).unwrap();
    let corrupt = recover_partition(dir, 0);
    assert_eq!(corrupt.status, "quarantined");
    assert_eq!(corrupt.committed_offset, 1);
    assert!(!corrupt.torn_tail);
}

#[test]
fn every_short_header_and_unknown_format_is_rejected() {
    let header = golden_segment_header_bytes();
    for len in 0..header.len() {
        assert!(matches!(
            SegmentHeader::decode(&header[..len]),
            Err(FormatError::Truncated)
        ));
    }
    for (at, error) in [
        (0, FormatError::Magic),
        (4, FormatError::Version),
        (8, FormatError::Checksum),
    ] {
        let mut bytes = header.clone();
        bytes[at] ^= 1;
        let actual = SegmentHeader::decode(&bytes).unwrap_err();
        assert_eq!(
            std::mem::discriminant(&actual),
            std::mem::discriminant(&error)
        );
    }
}

#[test]
fn recovery_preserves_durable_prefix_at_each_write_and_checkpoint_failpoint() {
    // A process can arm only one named failpoint. Isolate it from other tests.
    const CASE: &str = "VOLTS_TEST_STORAGE_FAULT";
    let Ok(name) = std::env::var(CASE) else {
        for point in FailPoint::all() {
            let child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "recovery_preserves_durable_prefix_at_each_write_and_checkpoint_failpoint",
                ])
                .env(CASE, point.name())
                .output()
                .unwrap();
            assert!(child.status.success(), "{point:?}: {child:?}");
        }
        return;
    };
    let tmp = tempdir().unwrap();
    let mut p = populate(tmp.path());
    p.configure_group_commit(1);
    p.set_wal_segment_bytes(1);
    arm_failpoint(&name);
    let result = if name.contains("checkpoint") {
        p.checkpoint(1)
    } else {
        p.durable_write(replace(4), "writer", 1, 4, 4, 4)
            .map(|ack| ack.offset)
    };
    disarm_failpoint();
    let crash = match result {
        Err(DurableError::Journal(JournalError::Failpoint(crash)))
        | Err(DurableError::Failpoint(crash)) => crash,
        other => panic!("expected {name}, got {other:?}"),
    };
    assert_eq!(crash.0.name(), name);
    drop(p);
    let reopened = DurablePartition::open(tmp.path(), generation_from_str(GENERATION)).unwrap();
    for i in 1..=3 {
        assert_eq!(
            reopened.store.row(&format!("K{i}")).unwrap().filled,
            Some(i as i64)
        );
    }
    let expected = if name.contains("checkpoint") || name == "before_append" {
        3
    } else {
        4
    };
    assert_eq!(reopened.committed_offset(), expected, "{name}");
}
