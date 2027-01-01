//! Native journal fault tests including a second-process observer and restart.

use std::{
    collections::BTreeMap,
    fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use volts_storage::{
    extras::{ProducerCheck, ProducerWindow, PRODUCER_WINDOW},
    native::{NativeJournal, NativeRecord, NativeRoot},
    DurablePartition,
};

const ID: &str = "sbe-v1:quotes:1:42:1";
const WAL: &str = "native-00000000000000000001.wal";
const QUOTE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const SEQ: u64 = 1 << 53;

fn sample(offset: u64) -> NativeRecord {
    NativeRecord {
        offset,
        version: offset,
        previous_version: offset - 1,
        ingest_ns: 1_700_000_000_000_000_000 + offset,
        key: "ACME".into(),
        body: (offset % 2 == 1).then(|| Arc::from(QUOTE)),
        previous: (offset % 2 == 0).then(|| Arc::from(QUOTE)),
        producer: Some(("p1".into(), SEQ + offset)),
        digest: [offset as u8; 32],
    }
}

fn open(dir: &Path) -> NativeJournal {
    NativeJournal::open(dir, ID, false).unwrap()
}

fn replay(journal: &NativeJournal) -> Vec<NativeRecord> {
    let mut events = vec![];
    journal
        .recover(|r| {
            events.push(r);
            Ok(())
        })
        .unwrap();
    events
}

fn damage(path: &Path, index: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[index] ^= 1;
    fs::write(path, bytes).unwrap();
}

fn contents(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut snapshot = BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            snapshot.extend(contents(&path));
            snapshot.insert(path, vec![]);
        } else {
            snapshot.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    snapshot
}

#[test]
fn independent_wal_cut_and_frontier_vectors() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let mut journal = open(path);
    journal.append(&sample(1), false)?;
    assert_eq!((journal.written(), journal.synced()), (1, 0));
    journal.append(&sample(2), true)?;
    assert_eq!((journal.written(), journal.synced()), (2, 2));
    journal.checkpoint()?;
    assert_eq!(
        fs::read(path.join(WAL))?,
        include_bytes!("../../../spec/sbe/v1/vectors/native-wal.bin")
    );
    assert_eq!(
        fs::read(path.join("state-00000000000000000002.cut"))?,
        include_bytes!("../../../spec/sbe/v1/vectors/native-checkpoint.bin")
    );
    assert_eq!(
        fs::read(path.join("native.frontier"))?,
        include_bytes!("../../../spec/sbe/v1/vectors/native-frontier.bin")
    );
    drop(journal);
    assert_eq!(replay(&open(path)), vec![sample(1), sample(2)]);
    Ok(())
}

#[test]
fn refusal_before_append_does_not_consume_an_offset() -> io::Result<()> {
    let dir = TempDir::new()?;
    // Windows enforces the exclusive file lock even for test snapshots.
    drop(open(dir.path()));
    let before = contents(dir.path());
    let mut journal = open(dir.path());
    for bad in [
        sample(2),
        NativeRecord {
            producer: None,
            ..sample(1)
        },
        NativeRecord {
            producer: Some(("p1".to_string(), 0)),
            ..sample(1)
        },
        NativeRecord {
            previous_version: 1,
            ..sample(1)
        },
        NativeRecord {
            version: 0,
            ..sample(1)
        },
        NativeRecord {
            key: String::new(),
            ..sample(1)
        },
        NativeRecord {
            producer: Some(("p".repeat(1025), 1)),
            ..sample(1)
        },
        NativeRecord {
            body: Some(Arc::from([])),
            ..sample(1)
        },
        NativeRecord {
            body: Some(vec![0; (1 << 20) + 1].into()),
            ..sample(1)
        },
    ] {
        assert!(journal.append(&bad, true).is_err());
    }
    assert!(!journal.is_fenced());
    assert_eq!((journal.written(), journal.synced()), (0, 0));
    drop(journal);
    assert_eq!(contents(dir.path()), before);
    let mut journal = open(dir.path());
    journal.append(&sample(1), true)?;
    assert_eq!(replay(&journal), vec![sample(1)]);
    Ok(())
}

#[test]
fn identity_exclusivity_legacy_guard_and_reader_only() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let catalog = BTreeMap::from([
        ("quotes".to_string(), ID.to_string()),
        ("quotes2".into(), "p1".into()),
    ]);
    assert!(NativeRoot::open_existing(path, &catalog, true).is_err());
    assert!(contents(path).is_empty());
    assert!(NativeRoot::open_existing(path, &catalog, false).is_err());
    let root = NativeRoot::create(path, &catalog)?;
    assert!(NativeRoot::create(path, &catalog).is_err());
    let mut journal = root.journal("quotes")?;
    assert!(root.journal("quotes").is_err());
    assert!(root.journal("other").is_err());
    assert_eq!(root.journal("quotes2")?.written(), 0);
    drop(root);
    assert!(NativeRoot::open_existing(path, &catalog, false).is_err());
    journal.append(&sample(1), true)?;
    drop(journal);
    let before = contents(path);
    let mut wrong = catalog.clone();
    wrong.insert("quotes".into(), "different generation".into());
    assert!(NativeRoot::open_existing(path, &wrong, false).is_err());
    for p in [path.to_owned(), path.join("topic-00000")] {
        assert!(DurablePartition::open(&p, [0; 16]).is_err());
        assert!(fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(p.join("partition.lock"))
            .is_err());
    }
    let mut reader = NativeRoot::open_existing(path, &catalog, true)?.journal("quotes")?;
    assert_eq!(replay(&reader), vec![sample(1)]);
    assert_eq!(
        reader.append(&sample(2), true).unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert!(reader.sync().is_err());
    assert!(reader.checkpoint().is_err());
    drop(reader);
    assert_eq!(contents(path), before);
    let legacy = TempDir::new()?;
    drop(DurablePartition::open(legacy.path(), [0; 16]).unwrap());
    let old = contents(legacy.path());
    assert!(NativeRoot::open_existing(legacy.path(), &catalog, false).is_err());
    assert_eq!(contents(legacy.path()), old);
    Ok(())
}

#[cfg(unix)]
#[test]
fn links_and_wrong_stream_are_refused_before_repair() -> io::Result<()> {
    use std::os::unix::fs::symlink;
    let root = TempDir::new()?;
    let dir = root.path();
    let a = dir.join("a");
    let b = dir.join("b");
    open(&a).append(&sample(1), true)?;
    NativeJournal::open(&b, "other", false)?.append(&sample(1), true)?;
    symlink(&a, dir.join("linked"))?;
    assert!(NativeJournal::open(&dir.join("linked"), ID, false).is_err());
    fs::rename(a.join(WAL), dir.join("aside"))?;
    symlink(b.join(WAL), a.join(WAL))?;
    assert!(NativeJournal::open(&a, ID, false).is_err());
    fs::remove_file(a.join(WAL))?;
    fs::copy(b.join(WAL), a.join(WAL))?;
    assert!(NativeJournal::open(&a, ID, false).is_err());
    Ok(())
}

#[test]
fn strict_append_after_torn_tail_repair_preserves_both_records() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let wal = path.join(WAL);
    let mut writer = open(path);
    writer.append(&sample(1), true)?;
    writer.append(&sample(2), false)?;
    drop(writer);
    let complete = fs::read(&wal)?;
    fs::write(&wal, &complete[..complete.len() - 1])?;
    let mut repaired = NativeJournal::open(path, ID, false)?;
    assert_eq!((repaired.written(), repaired.synced()), (1, 1));
    repaired.append(&sample(2), true)?;
    drop(repaired);
    assert_eq!(fs::read(&wal)?, complete);
    let reader = NativeJournal::open(path, ID, true)?;
    assert_eq!(reader.synced(), 2);
    assert_eq!(replay(&reader), vec![sample(1), sample(2)]);
    Ok(())
}

#[test]
fn only_an_incomplete_unsynced_active_tail_can_be_repaired() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let wal = path.join(WAL);
    let mut journal = open(path);
    journal.append(&sample(1), true)?;
    let first = fs::read(&wal)?;
    journal.append(&sample(2), false)?;
    let both = fs::read(&wal)?;
    drop(journal);
    for end in first.len() + 1..both.len() {
        fs::write(&wal, &both[..end])?;
        assert_eq!(
            replay(&NativeJournal::open(path, ID, true)?),
            vec![sample(1)]
        );
        assert_eq!(fs::metadata(&wal)?.len(), end as u64);
        assert_eq!(replay(&open(path)), vec![sample(1)]);
        assert_eq!(fs::read(&wal)?, first);
    }
    fs::write(&wal, &both)?;
    // Damage to a complete but unsynced record still cannot be discarded.
    damage(&wal, both.len() - 1);
    assert!(NativeJournal::open(path, ID, false).is_err());
    fs::write(&wal, &both)?;
    open(path).sync()?;
    for pos in [0, 68, 72, 100, both.len() - 1] {
        fs::write(&wal, &both)?;
        damage(&wal, pos);
        let before = contents(path);
        assert!(NativeJournal::open(path, ID, false).is_err());
        assert_eq!(contents(path), before);
    }
    for end in [0, 68, first.len(), both.len() - 1] {
        fs::write(&wal, &both[..end])?;
        assert!(NativeJournal::open(path, ID, false).is_err());
        assert_eq!(fs::metadata(&wal)?.len(), end as u64);
    }
    Ok(())
}

fn refuse_without_repair(path: &Path) {
    let before = contents(path);
    for read_only in [true, false] {
        let error = NativeJournal::open(path, ID, read_only).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
        assert_eq!(contents(path), before);
    }
}

#[test]
fn impossible_partial_records_are_not_torn_appends() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let wal = path.join(WAL);
    let mut journal = open(path);
    journal.append(&sample(1), true)?;
    let first = fs::read(&wal)?;
    journal.append(&sample(2), false)?;
    drop(journal);
    let full = fs::read(&wal)?;
    let second = &full[first.len()..];
    let mut invalid_length = b"VNR2".to_vec();
    invalid_length.extend_from_slice(&0u32.to_le_bytes());
    fs::write(&wal, [first.as_slice(), &invalid_length].concat())?;
    refuse_without_repair(path);

    // Stop just after the corrupted byte. Each write ends before a complete
    // checksum, but the available bytes already rule out a valid append.
    let aux = 12 + 116 + 4 + 2;
    for index in [
        8,                // partial prefix checksum
        12,               // kind
        13,               // revision
        15,               // mandatory flags
        16,               // fixed size
        20,               // next offset
        12 + 32,          // descriptor
        12 + 68,          // tombstone with a body
        12 + 72,          // auxiliary length
        aux,              // preimage kind
        aux + 8,          // prior image
        second.len() - 4, // partial final checksum
    ] {
        let mut tail = second[..=index].to_vec();
        tail[index] ^= 0x80;
        fs::write(&wal, [first.as_slice(), &tail].concat())?;
        refuse_without_repair(path);
    }
    Ok(())
}

#[test]
fn genuine_replacement_prefixes_with_utf8_names_survive_tail_checks() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let wal = path.join(WAL);
    let mut journal = open(path);
    let mut row = sample(1);
    row.key = "é漢😀".into();
    row.producer = Some(("€β".into(), 1));
    journal.append(&row, false)?;
    drop(journal);
    let whole = fs::read(&wal)?;
    for end in 69..whole.len() {
        fs::write(&wal, &whole[..end])?;
        let reader = NativeJournal::open(path, ID, true)?;
        assert_eq!(reader.written(), 0);
        assert_eq!(fs::metadata(&wal)?.len(), end as u64);
    }
    fs::write(&wal, whole)?;
    assert_eq!(replay(&open(path)), vec![row]);
    Ok(())
}

#[test]
fn divergent_checked_wal_and_cut_are_refused_before_tail_repair() -> io::Result<()> {
    const SECOND: &str = "native-00000000000000000002.wal";
    const ACTIVE: &str = "native-00000000000000000005.wal";
    for with_producer in [false, true] {
        let dir = TempDir::new()?;
        let build = |name: &str, alternate: bool| -> io::Result<PathBuf> {
            let path = dir.path().join(name);
            let mut journal = open(&path);
            let mut other = QUOTE.to_vec();
            *other.last_mut().unwrap() = 2;
            for offset in 1..=4 {
                let mut row = sample(offset);
                if with_producer {
                    if alternate && offset == 2 {
                        row.digest = [0x77; 32];
                    }
                } else {
                    row.producer = None;
                    row.digest = [0; 32];
                    if alternate && offset == 3 {
                        row.body = Some(other.clone().into());
                    }
                    if alternate && offset == 4 {
                        row.previous = Some(other.clone().into());
                    }
                }
                journal.append(&row, false)?;
                if offset == 1 || offset == 4 {
                    journal.checkpoint()?;
                }
            }
            drop(journal);
            assert_eq!(open(&path).written(), 4);
            Ok(path)
        };
        let a = build("a", false)?;
        let b = build("b", true)?;
        let saved = fs::read(a.join(SECOND))?;
        // Entire valid stream, same descriptor and offsets, different
        // producer digest or retained tombstone preimage.
        fs::copy(b.join(SECOND), a.join(SECOND))?;
        let mut active = fs::read(a.join(ACTIVE))?;
        active.extend_from_slice(b"VNR");
        fs::write(a.join(ACTIVE), active)?;
        refuse_without_repair(&a);
        fs::remove_file(a.join("state-00000000000000000001.cut"))?;
        refuse_without_repair(&a);
        fs::write(a.join(SECOND), saved)?;
        // Even without the older cut, the current cut still suffices when
        // its visible rows agree with the entire surviving WAL interval.
        let restored = open(&a);
        assert_eq!(restored.written(), 4);
        assert_eq!(fs::metadata(a.join(ACTIVE))?.len(), 68);
    }
    Ok(())
}

#[test]
fn paged_exit_replay_rotation_checkpoint_and_cursor_expiry() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let mut journal = open(path);
    journal.set_segment_bytes(1);
    for i in 1..=4 {
        journal.append(&sample(i), false)?;
    }
    let size = sample(2).encoded_len();
    assert_eq!(journal.scan(1, 4, 4, size)?, vec![sample(2)]);
    assert!(journal.scan(1, 4, 4, size - 1).is_err());
    assert!(journal.scan(1, 5, 4, size).is_err());
    assert!(journal.scan(4, 3, 4, size).is_err());
    // The old cut remains fixed even as a new segment is published.
    journal.append(&sample(5), true)?;
    assert_eq!(journal.scan(2, 4, 5, 8192)?, vec![sample(3), sample(4)]);
    journal.checkpoint()?;
    assert_eq!(journal.floor(), 0);
    for i in 6..=9 {
        journal.append(&sample(i), false)?;
    }
    journal.checkpoint()?;
    assert_eq!(journal.floor(), 5);
    assert_eq!(
        journal.scan(4, 9, 1, size).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(!path.join(WAL).exists());
    // The preimage survives after the original entry has been pruned.
    assert_eq!(journal.scan(5, 9, 1, size)?, vec![sample(6)]);
    drop(journal);
    let mut restored = open(path);
    assert_eq!(
        restored.scan(5, 9, 9, 8192)?,
        (6..=9).map(sample).collect::<Vec<_>>()
    );
    restored.append(&sample(10), true)?;
    drop(restored);
    let head = path.join("state-00000000000000000009.cut");
    damage(&head, 90);
    // The prior cut and its complete suffix are still recoverable.
    let mut fallback = open(path);
    assert_eq!(replay(&fallback), (1..=10).map(sample).collect::<Vec<_>>());
    fallback.checkpoint()?;
    drop(fallback);
    assert_eq!(
        replay(&open(path)),
        (1..=10).map(sample).collect::<Vec<_>>()
    );
    damage(&path.join("state-00000000000000000010.cut"), 90);
    damage(&path.join("state-00000000000000000005.cut"), 90);
    assert!(NativeJournal::open(path, ID, false).is_err());
    Ok(())
}

#[test]
fn slow_paged_reader_keeps_filtered_cut_across_writer_rotation() -> io::Result<()> {
    use std::sync::{mpsc::channel, Mutex};

    let dir = TempDir::new()?;
    let mut journal = open(dir.path());
    let mut filled = QUOTE.to_vec();
    *filled.last_mut().unwrap() = 2;
    let body = |offset| match offset {
        0 | 5 => None,
        2 | 3 | 7 => Some(Arc::<[u8]>::from(filled.as_slice())),
        _ => Some(Arc::from(QUOTE)),
    };
    let row = |offset| NativeRecord {
        previous: body(offset - 1),
        body: body(offset),
        ..sample(offset)
    };
    for offset in 1..=6 {
        journal.append(&row(offset), false)?;
    }
    journal.set_segment_bytes(1);
    let owner = Arc::new(Mutex::new(journal));
    let reader = owner.clone();
    let (paused, start_writer) = channel();
    let (rotated, resume) = channel();
    let timeout = Duration::from_secs(15);
    let scan = std::thread::spawn(move || {
        let mut after = 1;
        let cut = reader.lock().unwrap().written();
        let mut changes = Vec::new();
        while after < cut {
            let page = reader.lock().unwrap().scan(after, cut, 1, 512).unwrap();
            let [r] = page.as_slice() else {
                panic!("expected one record")
            };
            assert_eq!(r.offset, after + 1);
            after = r.offset;
            if after == 2 {
                // A downstream reader can hold the page after releasing
                // ownership. Its preimage must survive a writer rotation.
                paused.send(()).unwrap();
                resume.recv_timeout(timeout).unwrap();
            }
            let before = r.previous.as_deref() == Some(QUOTE);
            let now = r.body.as_deref() == Some(QUOTE);
            match (before, now) {
                (false, true) => changes.push((after, "entry")),
                (true, false) if r.body.is_none() => changes.push((after, "delete")),
                (true, false) => changes.push((after, "exit")),
                _ => {}
            }
        }
        changes
    });
    start_writer.recv_timeout(timeout).unwrap();
    for offset in 7..=8 {
        owner.lock().unwrap().append(&row(offset), true)?;
    }
    assert!(dir.path().join("native-00000000000000000007.wal").exists());
    rotated.send(()).unwrap();
    assert_eq!(
        scan.join().unwrap(),
        [(2, "exit"), (4, "entry"), (5, "delete"), (6, "entry")]
    );
    Ok(())
}

#[test]
fn a_later_checkpoint_finishes_interrupted_retention() -> io::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path();
    let mut journal = open(path);
    journal.append(&sample(1), true)?;
    journal.checkpoint()?;
    let old_wal = fs::read(path.join(WAL))?;
    journal.append(&sample(2), true)?;
    journal.checkpoint()?;
    drop(journal);
    // Simulate an interrupted unlink after publication, and the loss of the
    // earlier fallback. The current cut is complete and still authoritative.
    fs::write(path.join(WAL), old_wal)?;
    fs::remove_file(path.join("state-00000000000000000001.cut"))?;
    fs::write(path.join("state-1.cut"), b"operator file")?;
    let mut journal = open(path);
    journal.append(&sample(3), true)?;
    journal.checkpoint()?;
    assert_eq!(journal.floor(), 2);
    assert!(!journal.is_fenced());
    assert!(!path.join(WAL).exists());
    assert_eq!(fs::read(path.join("state-1.cut"))?, b"operator file");
    drop(journal);
    // The new fallback is sufficient even if the latest checkpoint fails.
    damage(&path.join("state-00000000000000000003.cut"), 90);
    assert_eq!(replay(&open(path)), (1..=3).map(sample).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn checkpoint_restores_evicted_producer_high_water_and_tombstones() -> io::Result<()> {
    let dir = TempDir::new()?;
    let mut journal = open(dir.path());
    let mut ledger = ProducerWindow::default();
    let update = |ledger: &mut ProducerWindow, r: &NativeRecord| {
        if let Some((id, seq)) = &r.producer {
            ledger.record(id, *seq, r.offset, &r.key, &hex::encode(r.digest));
        }
    };
    let end = PRODUCER_WINDOW as u64 + 6;
    for i in 1..=end {
        let mut record = sample(i);
        if i == 1 {
            record.producer = Some(("old".into(), 500))
        }
        if i == end - 1 {
            record.producer = None;
            record.digest = [0; 32]
        }
        update(&mut ledger, &record);
        journal.append(&record, false)?;
    }
    journal.checkpoint()?;
    drop(journal);
    let mut restored = ProducerWindow::default();
    let mut state = None;
    let mut count = 0;
    open(dir.path()).recover(|r| {
        count += 1;
        update(&mut restored, &r);
        state = Some(r);
        Ok(())
    })?;
    assert_eq!(count, PRODUCER_WINDOW + 1);
    assert_eq!(state, Some(sample(end)));
    assert_eq!(ledger, restored);
    assert_eq!(
        restored.check("old", 500, "ACME", ""),
        ProducerCheck::OutcomeUnknown
    );
    assert_eq!(
        restored.check("p1", SEQ + end, "ACME", &hex::encode(sample(end).digest)),
        ProducerCheck::Duplicate(end)
    );
    assert_eq!(
        restored.check("p1", SEQ + end, "ACME", "other"),
        ProducerCheck::Conflict(end)
    );
    Ok(())
}

// Each failpoint is isolated in its own helper process. The observer file
// is outside the journal. The helper never drops the live journal normally.
#[test]
fn crash_child() {
    let Some(root) = std::env::var_os("VOLTS_NATIVE_CRASH_DIRECTORY") else {
        return;
    };
    let root = PathBuf::from(root);
    let mut j = open(&root.join("data"));
    let phase = std::env::var("VOLTS_FAILPOINT").unwrap();
    let trigger = match phase.as_str() {
        "before_append" | "after_native_write" | "after_append" | "before_sync" | "after_sync" => {
            j.append(&sample(2), true)
        }
        _ => {
            j.append(&sample(2), true).unwrap();
            j.checkpoint()
        }
    };
    let err = trigger.expect_err("requested failure was not reached");
    assert!(err.to_string().contains("failpoint simulated crash"));
    assert_eq!(j.is_fenced(), phase != "before_append");
    if j.is_fenced() {
        assert!(j.sync().is_err());
        assert!(j.append(&sample(3), true).is_err());
    }
    let proof = format!(
        "{phase} written={} synced={} fenced={}",
        j.written(),
        j.synced(),
        j.is_fenced()
    );
    fs::write(root.join("pending"), proof).unwrap();
    fs::rename(root.join("pending"), root.join("observer")).unwrap();
    loop {
        std::thread::park()
    }
}

#[test]
fn process_kill_and_restart_reconcile_every_published_floor() -> io::Result<()> {
    for phase in [
        "before_append",
        "after_native_write",
        "after_append",
        "before_sync",
        "after_sync",
        "before_checkpoint",
        "before_checkpoint_rename",
        "after_checkpoint_rename",
        "before_segment_rotate",
        "after_segment_rotate",
        "before_publish",
        "after_publish",
        "after_checkpoint",
    ] {
        let outer = TempDir::new()?;
        let path = outer.path().join("data");
        let mut journal = open(&path);
        journal.append(&sample(1), true)?;
        journal.checkpoint()?;
        drop(journal);
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "crash_child"])
            .env("VOLTS_NATIVE_CRASH_DIRECTORY", outer.path())
            .env("VOLTS_FAILPOINT", phase)
            .spawn()?;
        let proof = outer.path().join("observer");
        let deadline = Instant::now() + Duration::from_secs(15);
        while !proof.try_exists()? {
            if child.try_wait()?.is_some() {
                panic!("child failed before reaching {phase}");
            }
            if Instant::now() > deadline {
                child.kill()?;
                child.wait()?;
                panic!("timeout waiting for {phase}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        child.kill()?;
        assert!(!child.wait()?.success());
        let proof = fs::read_to_string(proof)?;
        let expected = if phase == "before_append" { 1 } else { 2 };
        let written = if phase == "after_native_write" {
            1
        } else {
            expected
        };
        let synced = if matches!(
            phase,
            "before_append" | "after_native_write" | "after_append" | "before_sync"
        ) {
            1
        } else {
            2
        };
        assert_eq!(
            proof,
            format!(
                "{phase} written={written} synced={synced} fenced={}",
                phase != "before_append"
            )
        );
        let mut restored = open(&path);
        assert_eq!(restored.synced(), synced);
        assert_eq!(
            replay(&restored),
            (1..=expected).map(sample).collect::<Vec<_>>()
        );
        println!("{proof} recovered={expected}");
        restored.append(&sample(expected + 1), true)?;
        restored.checkpoint()?;
        drop(restored);
        assert_eq!(
            replay(&open(&path)),
            (1..=expected + 1).map(sample).collect::<Vec<_>>()
        );
    }
    Ok(())
}

// Run manually with the *unchanged* broker and CLI from the control checkout.
#[test]
#[ignore = "requires independently built VOLTS_LEGACY_BIN_DIR"]
fn unchanged_legacy_executables_refuse_before_modification() -> io::Result<()> {
    let bins =
        PathBuf::from(std::env::var_os("VOLTS_LEGACY_BIN_DIR").expect("legacy binary directory"));
    let dir = TempDir::new()?;
    let path = dir.path();
    let catalog = BTreeMap::from([("quotes".to_string(), ID.to_string())]);
    NativeRoot::create(path, &catalog)?;
    for populated in [false, true] {
        if populated {
            NativeRoot::open_existing(path, &catalog, false)?
                .journal("quotes")?
                .append(&sample(1), true)?;
        }
        let before = contents(path);
        for p in [path.to_owned(), path.join("topic-00000")] {
            let result = Command::new(bins.join("volts-broker"))
                .args([
                    "--ws-bind",
                    "127.0.0.1:0",
                    "--admin-bind",
                    "127.0.0.1:0",
                    "--data-dir",
                ])
                .arg(&p)
                .output()?;
            let why = String::from_utf8_lossy(&result.stderr);
            println!("legacy broker {} {why}", result.status);
            assert!(!result.status.success() && why.contains("Is a directory"));
            assert_eq!(contents(path), before);
            let result = Command::new(bins.join("volts-durable-cli"))
                .arg("digest")
                .arg(&p)
                .arg("legacy")
                .output()?;
            let why = String::from_utf8_lossy(&result.stderr);
            println!("legacy partition reader {} {why}", result.status);
            assert!(!result.status.success() && why.contains("unsupported format version"));
            assert_eq!(contents(path), before);
        }
        let restored = NativeRoot::open_existing(path, &catalog, true)?.journal("quotes")?;
        assert_eq!(
            replay(&restored),
            if populated { vec![sample(1)] } else { vec![] }
        );
        assert_eq!(contents(path), before);
    }
    Ok(())
}

#[test]
fn root_preserves_auth_state_and_rejects_redirected_auth_files() -> io::Result<()> {
    let temp = TempDir::new()?;
    let path = temp.path().join("root");
    let catalog = BTreeMap::from([("quotes".into(), ID.into())]);
    NativeRoot::create(&path, &catalog)?
        .journal("quotes")?
        .append(&sample(1), true)?;
    let state = path.join("auth_state.json");
    let staged = path.join("auth_state.json.tmp");
    fs::write(&staged, br#"{"revision":2}"#)?;
    fs::rename(&staged, &state)?;
    fs::write(&staged, br#"{"revision":3}"#)?;
    let before = contents(&path);
    for read_only in [false, true] {
        let journal = NativeRoot::open_existing(&path, &catalog, read_only)?.journal("quotes")?;
        assert_eq!(replay(&journal), vec![sample(1)]);
    }
    assert_eq!(contents(&path), before);
    for item in [state, staged] {
        fs::remove_file(&item)?;
        fs::create_dir(&item)?;
        assert!(NativeRoot::open_existing(&path, &catalog, false).is_err());
        fs::remove_dir(&item)?;
        #[cfg(unix)]
        {
            let external = temp.path().join("private");
            fs::write(&external, b"untouched")?;
            std::os::unix::fs::symlink(&external, &item)?;
            assert!(NativeRoot::open_existing(&path, &catalog, false).is_err());
            assert_eq!(fs::read(external)?, b"untouched");
            fs::remove_file(&item)?;
        }
    }
    Ok(())
}

#[test]
fn checksum_valid_incompatible_or_unlinked_records_are_refused() -> io::Result<()> {
    let root = TempDir::new()?;
    let path = root.path();
    let mut j = open(path);
    j.append(&sample(1), true)?;
    j.append(&sample(2), true)?;
    drop(j);
    let wal = path.join(WAL);
    let start = 68 + sample(1).encoded_len();
    let original = fs::read(&wal)?;
    let end = original.len() - 4;
    // Exercise discriminator, flags, fixed length, prior version, descriptor,
    // auxiliary tag and preimage, even with a recalculated outer CRC.
    for index in [0, 1, 2, 4, 16, 32, 116 + 6, 116 + 6 + 8] {
        let mut raw = original.clone();
        raw[start + 12 + index] ^= 1;
        let crc = crc32c::crc32c(&raw[start..end]);
        raw[end..].copy_from_slice(&crc.to_le_bytes());
        fs::write(&wal, &raw)?;
        assert!(NativeJournal::open(path, ID, false).is_err());
        assert_eq!(fs::read(&wal)?, raw);
    }
    fs::write(&wal, &original)?;
    open(path).checkpoint()?;
    let cut = path.join("state-00000000000000000002.cut");
    let mut data = fs::read(&cut)?;
    // An unsupported auxiliary tag, revision or mandatory flag cannot be
    // bypassed by falling back to the older cut plus the WAL.
    for index in 0..4 {
        let mut future = data.clone();
        future[start + 12 + 116 + 6 + index] ^= 2;
        let crc = crc32c::crc32c(&future[start..end]);
        future[end..].copy_from_slice(&crc.to_le_bytes());
        fs::write(&cut, &future)?;
        assert_eq!(
            NativeJournal::open(path, ID, false).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(fs::read(&cut)?, future);
    }
    data[4] ^= 1;
    let crc = crc32c::crc32c(&data[..64]);
    data[64..68].copy_from_slice(&crc.to_le_bytes());
    fs::write(&cut, data)?;
    assert_eq!(
        NativeJournal::open(path, ID, false).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    Ok(())
}
