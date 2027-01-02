//! Compare each recovered log to the independently generated producer sequence.
use crate::{
    failpoint::FailPoint,
    faults::{arm, consumed, Action},
    journal::scan_entries_after,
    native::{NativeJournal, NativeRecord},
    partition::{DurableError, DurablePartition, ReceiptLevel},
};
use std::{path::Path, process::Command, sync::Arc, time::Duration};
use tempfile::tempdir;
use volts_model::{OrderRow, StateMutation};

fn wal(dir: &Path) -> DurablePartition {
    let mut p = DurablePartition::open(dir, [42; 16]).unwrap();
    p.configure_group_commit(1 << 20);
    p
}

fn put(p: &mut DurablePartition, i: u64) -> Result<(), DurableError> {
    let ack = p.durable_write(
        StateMutation::Replace(OrderRow {
            key: format!("id-{i}"),
            filled: Some(i as i64),
            ..Default::default()
        }),
        "w0",
        1,
        i,
        i,
        i,
    )?;
    assert_eq!(ack.offset, i);
    assert_eq!(
        ack.level,
        ReceiptLevel::for_wal_offset(&p.wal_sync_stats(), i)
    );
    Ok(())
}

fn record(i: u64) -> NativeRecord {
    NativeRecord {
        offset: i,
        version: i,
        previous_version: 0,
        ingest_ns: i,
        key: format!("id-{i}"),
        body: Some(Arc::from([i as u8])),
        previous: None,
        producer: Some(("w0".into(), i)),
        digest: [i as u8; 32],
    }
}

fn seed_wal(dir: &Path) -> DurablePartition {
    let mut p = wal(dir);
    for i in 1..=2 {
        put(&mut p, i).unwrap();
    }
    p.flush_wal().unwrap();
    assert_eq!(p.wal_sync_stats().synced_through, 2);
    p.checkpoint(2).unwrap();
    p
}

fn seed_native(dir: &Path) -> NativeJournal {
    let mut j = NativeJournal::open(dir, "w0", false).unwrap();
    for i in 1..=2 {
        j.append(&record(i), true).unwrap();
    }
    assert_eq!(j.synced(), 2);
    j.checkpoint().unwrap();
    j
}

fn check_wal(dir: &Path, min: u64, max: u64) {
    let mut p = wal(dir);
    let end = p.committed_offset();
    assert!(
        (min..=max).contains(&end),
        "recovered {end}, expected {min}..={max}"
    );
    put(&mut p, end + 1).unwrap();
    p.flush_wal().unwrap();
    drop(p);
    let p = wal(dir);
    assert_eq!(p.committed_offset(), end + 1);
    let expected = tempdir().unwrap();
    let mut reference = wal(expected.path());
    for i in 1..=end + 1 {
        put(&mut reference, i).unwrap();
    }
    assert_eq!(p.state_digest(), reference.state_digest());
    for after in 0..=end + 1 {
        let mut seen = vec![];
        scan_entries_after(dir, after, end + 1, |e| {
            seen.push((e.offset, e.producer_seq));
            true
        })
        .unwrap();
        assert_eq!(
            seen,
            (after + 1..=end + 1).map(|i| (i, i)).collect::<Vec<_>>()
        );
    }
}

fn check_native(dir: &Path, min: u64, max: u64) {
    let reader = NativeJournal::open(dir, "w0", true).unwrap();
    let end = reader.written();
    assert!((min..=max).contains(&end));
    assert!((min..=end).contains(&reader.synced()));
    let mut seen = vec![];
    reader
        .recover(|r| {
            seen.push(r);
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, (1..=end).map(record).collect::<Vec<_>>());
    drop(reader);
    let mut j = NativeJournal::open(dir, "w0", false).unwrap();
    assert_eq!(j.written(), end);
    j.append(&record(end + 1), true).unwrap();
    drop(j);
    let mut reader = NativeJournal::open(dir, "w0", true).unwrap();
    assert_eq!((reader.synced(), reader.written()), (end + 1, end + 1));
    assert!(reader.append(&record(end + 2), true).is_err());
    for after in 0..=end + 1 {
        let page = reader.scan(after, end + 1, 16, 65536);
        if after < reader.floor() {
            assert_eq!(page.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        } else {
            assert_eq!(
                page.unwrap(),
                (after + 1..=end + 1).map(record).collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn io_fences_and_restarts() {
    for action in [Action::Full, Action::Io, Action::Tear(1), Action::Tear(67)] {
        let legacy = tempdir().unwrap();
        let mut p = seed_wal(legacy.path());
        arm("wal.write", action);
        assert!(put(&mut p, 3).is_err());
        consumed();
        assert!(put(&mut p, 3).is_err());
        assert_eq!(p.wal_sync_stats().synced_through, 2);
        drop(p);
        check_wal(legacy.path(), 2, 2);

        let native = tempdir().unwrap();
        let mut j = seed_native(native.path());
        arm("native.write", action);
        assert!(j.append(&record(3), true).is_err());
        consumed();
        assert!(j.is_fenced());
        assert!(j.append(&record(3), true).is_err());
        assert_eq!((j.written(), j.synced()), (2, 2));
        drop(j);
        check_native(native.path(), 2, 2);
    }
}

#[test]
fn failed_barriers_preserve_prior_receipts() {
    for action in [Action::Full, Action::Io] {
        let legacy = tempdir().unwrap();
        let mut p = seed_wal(legacy.path());
        put(&mut p, 3).unwrap();
        arm("wal.sync", action);
        assert!(p.flush_wal().is_err());
        consumed();
        assert_eq!(p.wal_sync_stats().synced_through, 2);
        assert!(put(&mut p, 4).is_err());
        drop(p);
        check_wal(legacy.path(), 3, 3);

        for site in ["native.sync", "native.frontier", "directory"] {
            let native = tempdir().unwrap();
            let mut j = seed_native(native.path());
            arm(site, action);
            assert!(j.append(&record(3), true).is_err());
            consumed();
            assert!(j.is_fenced());
            assert_eq!((j.written(), j.synced()), (3, 2));
            drop(j);
            check_native(native.path(), 2, 3);
        }
    }
}

#[test]
fn older_job_cannot_cover_later_rotations() {
    for fail in [true, false] {
        let dir = tempdir().unwrap();
        let mut p = seed_wal(dir.path());
        p.set_background_wal_sync(true);
        p.set_wal_segment_bytes(1);
        put(&mut p, 3).unwrap();
        let job = p.take_idle_wal_sync(Duration::ZERO).unwrap().unwrap();
        assert!(job.files.len() >= 2);
        put(&mut p, 4).unwrap();
        assert!(p.flush_wal().is_err());
        assert_eq!(p.wal_sync_stats().synced_through, 2);
        arm(
            "wal.job",
            if fail {
                Action::Io
            } else {
                Action::Delay(Duration::from_millis(5))
            },
        );
        let result = job.run();
        consumed();
        assert_eq!(result.is_err(), fail);
        p.complete_wal_sync(job.through, result);
        assert_eq!(p.wal_sync_stats().synced_through, if fail { 2 } else { 3 });
        if fail {
            assert!(put(&mut p, 5).is_err());
        } else {
            p.flush_wal().unwrap();
            assert_eq!(p.wal_sync_stats().synced_through, 4);
        }
        drop(job);
        drop(p);
        check_wal(dir.path(), 4, 4);
    }
}

#[test]
fn crash_child() {
    let Some(root) = std::env::var_os("W0_CHILD_DIR") else {
        return;
    };
    let dir = Path::new(&root);
    let site = std::env::var("W0_SITE").unwrap();
    // The parent supplies only a fresh temporary directory. Arm after
    // seed sync so none of the first two receipts can be skipped.
    let point = FailPoint::all()
        .iter()
        .chain(FailPoint::native_only())
        .map(|p| p.name())
        .chain(["wal.job", "native.frontier", "directory"])
        .find(|&name| name == site)
        .unwrap();
    if std::env::var("W0_KIND").unwrap() == "native" {
        let mut j = seed_native(dir);
        arm(point, Action::Exit);
        j.append(&record(3), true).unwrap();
        j.checkpoint().unwrap();
    } else {
        let mut p = seed_wal(dir);
        if point == "directory" {
            put(&mut p, 3).unwrap();
            p.flush_wal().unwrap();
            arm(point, Action::Exit);
            p.checkpoint(2).unwrap();
            panic!("missed checkpoint directory barrier");
        }
        if point == "wal.job" {
            p.set_background_wal_sync(true);
        }
        p.set_wal_segment_bytes(1);
        arm(point, Action::Exit);
        put(&mut p, 3).unwrap();
        if point == "wal.job" {
            let job = p.take_idle_wal_sync(Duration::ZERO).unwrap().unwrap();
            assert!(job.files.len() > 1);
            job.run().unwrap();
        }
        p.flush_wal().unwrap();
        p.checkpoint(2).unwrap();
    }
    panic!("missed {site}");
}

fn kill_at(kind: &str, site: &str) -> tempfile::TempDir {
    let dir = tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "qualification::crash_child"])
        .env("W0_CHILD_DIR", dir.path())
        .env("W0_SITE", site)
        .env("W0_KIND", kind)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(91), "{kind} {site}: {output:?}");
    dir
}

fn crash(kind: &str, point: FailPoint) {
    let dir = kill_at(kind, point.name());
    let end = if point == FailPoint::BeforeAppend {
        2
    } else {
        3
    };
    if kind == "native" {
        let floor = if matches!(
            point,
            FailPoint::BeforeAppend
                | FailPoint::AfterAppend
                | FailPoint::BeforeSync
                | FailPoint::AfterNativeWrite
        ) {
            2
        } else {
            3
        };
        check_native(dir.path(), floor, end);
    } else {
        check_wal(dir.path(), end, end);
    }
}

#[test]
fn crash_smoke() {
    for kind in ["wal", "native"] {
        for point in [
            FailPoint::BeforeAppend,
            FailPoint::AfterSync,
            FailPoint::AfterCheckpointRename,
        ] {
            crash(kind, point);
        }
    }
}

#[test]
#[ignore = "nightly child process sweep"]
fn crash_sweep() {
    for point in FailPoint::all() {
        crash("wal", *point);
        crash("native", *point);
    }
    crash("native", FailPoint::AfterNativeWrite);
    for site in ["wal.job", "directory"] {
        let dir = kill_at("wal", site);
        check_wal(dir.path(), 3, 3);
    }
    for (site, synced) in [("native.frontier", 2), ("directory", 3)] {
        let dir = kill_at("native", site);
        let reader = NativeJournal::open(dir.path(), "w0", true).unwrap();
        assert_eq!((reader.written(), reader.synced()), (3, synced), "{site}");
        drop(reader);
        check_native(dir.path(), synced, 3);
    }
}
