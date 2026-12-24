//! Finding the first journal entry committed at or after a time.

use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::format::{unwrap_record, FormatError, JournalEntry, SegmentHeader};
use crate::journal::{sorted_segments, take_number, JournalError};

/// The newest commit time in each sealed segment, so a lookup reads only segments that can
/// answer it. A segment is entered the first time a lookup reads to its end. Commit times
/// may go backwards (the clock was set, a replica was promoted), which is why the newest
/// time is kept and not the last. One value serves one open journal, which never uses a
/// segment name twice.
#[derive(Debug, Default)]
pub struct SegmentTimes {
    sealed: HashMap<PathBuf, u64>,
    segments_read: u64,
}

impl SegmentTimes {
    /// Segments read by every lookup so far.
    pub fn segments_read(&self) -> u64 {
        self.segments_read
    }

    /// The first offset, up to `through`, whose entry was committed at or after `ts_ns`
    /// (blocking). Does not take the writer lock.
    pub fn first_at_or_after(
        &mut self,
        dir: &Path,
        ts_ns: u64,
        through: u64,
    ) -> Result<Option<u64>, JournalError> {
        let segments = sorted_segments(dir)?;
        self.sealed.retain(|path, _| segments.contains(path));
        for (i, path) in segments.iter().enumerate() {
            if self.sealed.get(path).is_some_and(|newest| *newest < ts_ns) {
                continue;
            }
            let mut file = match std::fs::File::open(path) {
                Ok(file) => file,
                // Retention removed it after the listing.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let mut header = [0u8; 48];
            if file.read_exact(&mut header).is_err() {
                continue;
            }
            if SegmentHeader::decode(&header)?.first_offset > through {
                return Ok(None);
            }
            self.segments_read += 1;
            let mut records = Vec::new();
            file.read_to_end(&mut records)?;
            let sealed = i + 1 < segments.len();
            let mut newest_ns = 0;
            for record in Records(&records) {
                let (offset, ingest_ns) = match record.and_then(commit_time) {
                    Ok(at) => at,
                    // The writer may be in the middle of this record.
                    Err(_) if !sealed => return Ok(None),
                    Err(e) => return Err(e.into()),
                };
                if offset > through {
                    return Ok(None);
                }
                if ingest_ns >= ts_ns {
                    return Ok(Some(offset));
                }
                newest_ns = newest_ns.max(ingest_ns);
            }
            if sealed {
                self.sealed.insert(path.clone(), newest_ns);
            }
        }
        Ok(None)
    }
}

/// The checksummed payload of each complete record in a segment's bytes.
struct Records<'a>(&'a [u8]);

impl<'a> Iterator for Records<'a> {
    type Item = Result<&'a [u8], FormatError>;

    fn next(&mut self) -> Option<Self::Item> {
        let len = u32::from_le_bytes(self.0.get(..4)?.try_into().unwrap()) as usize;
        let (frame, rest) = self.0.split_at_checked(4 + len + 4)?;
        self.0 = rest;
        Some(unwrap_record(frame))
    }
}

/// `offset` and `ingest_ns` lead every entry, so the rest is decoded only when they do not.
fn commit_time(payload: &[u8]) -> Result<(u64, u64), FormatError> {
    let peek = || {
        let (offset, rest) = take_number(payload, b"{\"offset\":")?;
        Some((offset, take_number(rest, b",\"ingest_ns\":")?.0))
    };
    match peek() {
        Some(at) => Ok(at),
        None => serde_json::from_slice::<JournalEntry>(payload)
            .map(|e| (e.offset, e.ingest_ns))
            .map_err(|_| FormatError::Checksum),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::JournalOutcome;
    use crate::journal::{compact_sealed_segments, scan_entries_after, JournalWriter};
    use volts_model::StateMutation;

    fn entry(offset: u64, ingest_ns: u64) -> JournalEntry {
        JournalEntry {
            offset,
            ingest_ns,
            event_ns: 0,
            producer_id: "p".into(),
            producer_seq: offset,
            request_digest: "d".into(),
            mutation: StateMutation::Delete { key: "k".into() },
            outcome: JournalOutcome::Applied { row: None },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        }
    }

    /// Times climb, jump back twice and repeat.
    fn time_of(offset: u64) -> u64 {
        1_000 + offset * 10 - 400 * u64::from(offset > 90) - 700 * u64::from(offset > 150)
            + offset % 3
    }

    fn journal(dir: &Path, entries: u64) -> JournalWriter {
        let mut wal = JournalWriter::open_or_create(dir, [0; 16], 0, 1).unwrap();
        wal.set_max_segment_bytes(2_000);
        for offset in 1..=entries {
            wal.append_entry(&entry(offset, time_of(offset))).unwrap();
        }
        wal
    }

    fn scanned(dir: &Path, ts_ns: u64, through: u64) -> Option<u64> {
        let mut first = None;
        scan_entries_after(dir, 0, through, |e| {
            first = (e.ingest_ns >= ts_ns).then_some(e.offset);
            first.is_none()
        })
        .unwrap();
        first
    }

    #[test]
    fn lookups_match_a_full_scan_when_times_go_backwards() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut wal = journal(dir.path(), 200);
        let mut times = SegmentTimes::default();
        // In an order that finds some segments known and some not.
        for i in 0..260 {
            let ts = 900 + (i * 37 % 260) * 10;
            for through in [200, 120] {
                let want = scanned(dir.path(), ts, through);
                let got = times.first_at_or_after(dir.path(), ts, through).unwrap();
                assert_eq!(got, want, "ts {ts} through {through}");
            }
        }
        // The segment that was still open at the last lookup has grown and been sealed.
        for offset in 201..=260 {
            wal.append_entry(&entry(offset, 9_000 + offset)).unwrap();
        }
        let found = times.first_at_or_after(dir.path(), 9_000, 260);
        assert_eq!(found.unwrap(), Some(201));
        let active = wal.active_segment_path();
        compact_sealed_segments(dir.path(), active, 100).unwrap();
        let want = scanned(dir.path(), 1, 260);
        assert!(want > Some(1), "the first segments are gone");
        assert_eq!(times.first_at_or_after(dir.path(), 1, 260).unwrap(), want);
    }

    #[test]
    fn a_repeated_lookup_reads_only_the_segments_that_can_answer_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let _wal = journal(dir.path(), 80);
        let segments = sorted_segments(dir.path()).unwrap().len() as u64;
        assert!(segments > 4);
        let mut times = SegmentTimes::default();
        let last = time_of(80);
        for (lookup, want) in [(last, Some(80)), (last + 1, None), (last, Some(80))] {
            assert_eq!(
                times.first_at_or_after(dir.path(), lookup, 80).unwrap(),
                want
            );
        }
        assert_eq!(times.segments_read(), segments + 2);
    }

    #[test]
    fn damage_in_a_sealed_segment_is_an_error_and_a_torn_tail_is_not() {
        let dir = tempfile::TempDir::new().unwrap();
        let wal = journal(dir.path(), 80);
        let active = wal.active_segment_path().to_path_buf();
        drop(wal);
        let mut torn = std::fs::read(&active).unwrap();
        *torn.last_mut().unwrap() ^= 1;
        std::fs::write(&active, &torn).unwrap();
        let find = || SegmentTimes::default().first_at_or_after(dir.path(), u64::MAX, 80);
        assert_eq!(find().unwrap(), None);
        let first = &sorted_segments(dir.path()).unwrap()[0];
        let mut damaged = std::fs::read(first).unwrap();
        damaged[80] ^= 1;
        std::fs::write(first, &damaged).unwrap();
        assert!(matches!(
            find(),
            Err(JournalError::Format(FormatError::Checksum))
        ));
    }
}
