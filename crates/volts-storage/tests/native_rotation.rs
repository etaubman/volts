//! P12-A02. Pin a memory suffix and replay its disk prefix while another
//! thread rotates the active WAL and evicts that suffix from the live ring.

use std::{
    collections::{BTreeSet, VecDeque},
    io,
    sync::{Arc, Mutex},
};
use volts_storage::native::{NativeJournal, NativeRecord};

const ID: &str = "sbe-v1:quotes:1:42:1";
const QUOTE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const OPEN: u8 = 1;
const FILLED: u8 = 2;
const DELETE: u8 = 0;
const BOOKMARK: u64 = 1;
const CAPACITY: usize = 3;

// Logical request, status and previous key version. The latter is used only
// to construct the writer's records. The oracle ignores all prior versions.
const TRACE: [(&str, u8, u64); 14] = [
    ("ACME", OPEN, 0),
    ("BETA", FILLED, 0), // No delivery, but the cursor must advance.
    ("ACME", FILLED, 1), // Filter exit whose original segment is gone.
    ("BETA", OPEN, 2),
    ("ACME", OPEN, 3),
    ("BETA", DELETE, 4),
    ("BETA", OPEN, 6),
    ("ACME", FILLED, 5), // Last disk row before the in-memory suffix.
    ("ACME", OPEN, 8),
    ("ACME", DELETE, 9),
    ("ACME", OPEN, 10), // Pinned cut.
    ("BETA", FILLED, 7),
    ("BETA", DELETE, 12),
    ("BETA", OPEN, 13),
];

type Step = (u64, String, Option<&'static str>, BTreeSet<String>);

// Sequential reference from business operations alone. It never reads a
// NativeRecord, decodes bytes, consults the ring or calls a replay scanner.
fn oracle(cut: u64) -> Vec<Step> {
    let mut visible = BTreeSet::new();
    let mut trace = Vec::new();
    for (offset, &(key, state, _)) in (1..=cut).zip(&TRACE) {
        let reason = if state == OPEN {
            visible.insert(key.to_owned());
            Some("UPSERT")
        } else if visible.remove(key) {
            Some(if state == DELETE {
                "DELETE"
            } else {
                "FILTER_EXIT"
            })
        } else {
            None
        };
        if offset > BOOKMARK {
            trace.push((offset, key.to_owned(), reason, visible.clone()));
        }
    }
    trace
}

fn image(offset: u64) -> Option<Arc<[u8]>> {
    let &(key, status, _) = TRACE.get(offset.checked_sub(1)? as usize)?;
    if status == DELETE {
        return None;
    }
    let mut bytes = QUOTE.to_vec();
    bytes[8..12].copy_from_slice(key.as_bytes());
    *bytes.last_mut().unwrap() = status;
    Some(bytes.into())
}

fn append(journal: &mut NativeJournal, offset: u64) -> io::Result<NativeRecord> {
    let (key, _, previous_version) = TRACE[offset as usize - 1];
    let record = NativeRecord {
        offset,
        version: offset,
        previous_version,
        ingest_ns: 1_700_000_000_000_000_000 + offset,
        key: key.to_owned(),
        body: image(offset),
        previous: image(previous_version),
        producer: None,
        digest: [0; 32],
    };
    journal.append(&record, false)?;
    Ok(record)
}

fn push(ring: &mut VecDeque<NativeRecord>, row: NativeRecord) {
    if ring.len() == CAPACITY {
        ring.pop_front();
    }
    ring.push_back(row);
}

#[test]
fn filtered_exit_crosses_memory_floor_during_segment_rotation() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    {
        let mut writer = NativeJournal::open(root, ID, false)?;
        for offset in 1..=6 {
            append(&mut writer, offset)?;
            if offset == BOOKMARK || offset == 6 {
                writer.checkpoint()?;
            }
        }
    }
    assert!(!root.join("native-00000000000000000001.wal").exists());
    let mut journal = NativeJournal::open(root, ID, false)?;
    assert_eq!(journal.floor(), BOOKMARK);
    let mut ring = VecDeque::new();
    for offset in 7..=11 {
        push(&mut ring, append(&mut journal, offset)?);
    }
    journal.sync()?;
    let cut = journal.written();
    let pinned = ring.clone();
    let floor = pinned[0].offset;
    assert_eq!((floor, cut), (9, 11));
    let owner = Arc::new(Mutex::new((journal, ring)));
    let mut visible = BTreeSet::from(["ACME".to_owned()]);
    let mut observed = Vec::new();
    let mut consume = |record: NativeRecord| {
        let matches = |body: Option<&[u8]>| {
            body.is_some_and(|bytes| {
                assert_eq!(&bytes[8..12], record.key.as_bytes());
                bytes.last() == Some(&OPEN)
            })
        };
        let before = matches(record.previous.as_deref());
        let after = matches(record.body.as_deref());
        assert_eq!(before, visible.contains(&record.key));
        let change = match (before, after, record.body.is_none()) {
            (_, true, _) => {
                visible.insert(record.key.clone());
                Some("UPSERT")
            }
            (true, false, deleted) => {
                visible.remove(&record.key);
                Some(if deleted { "DELETE" } else { "FILTER_EXIT" })
            }
            _ => None,
        };
        observed.push((record.offset, record.key, change, visible.clone()));
    };

    let mut cursor = BOOKMARK;
    while cursor < floor - 1 {
        let page = owner.lock().unwrap().0.scan(cursor, floor - 1, 1, 512)?;
        assert_eq!(page.len(), 1);
        let row = page.into_iter().next().unwrap();
        assert_eq!(row.offset, cursor + 1);
        cursor = row.offset;
        if cursor == 3 {
            assert_eq!(row.previous_version, BOOKMARK);
            assert!(row.previous_version < floor);
            // Keep this page alive through rotation, before applying its exit.
            let shared = owner.clone();
            std::thread::spawn(move || -> io::Result<()> {
                let mut guard = shared.lock().unwrap();
                let (journal, live) = &mut *guard;
                journal.set_segment_bytes(1);
                for offset in 12..=14 {
                    push(live, append(journal, offset)?);
                }
                journal.sync()?;
                assert_eq!((journal.synced(), live[0].offset), (14, 12));
                Ok(())
            })
            .join()
            .unwrap()?;
            assert!(root.join("native-00000000000000000012.wal").is_file());
        }
        consume(row);
    }
    for row in pinned {
        consume(row);
    }
    assert_eq!(observed, oracle(cut));
    println!("bookmark={BOOKMARK} memory_floor={floor} cut={cut} rotated_at=12 trace={observed:?}");

    // Once pruning overtakes the original cursor the same request must fail
    // explicitly, without stitching together a shorter replacement history.
    let mut guard = owner.lock().unwrap();
    let journal = &mut guard.0;
    journal.checkpoint()?;
    assert_eq!(journal.floor(), 6);
    let error = journal.scan(3, cut, 1, 512).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    println!("retained_after={} expired={error}", journal.floor());
    Ok(())
}
