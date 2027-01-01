//! Keep the latest event for every key (including tombstones), the retry
//! window, and each producer's high-water event. The ordered union can be fed
//! straight to the live row installer and ProducerWindow on recovery.

use super::{
    fail, header, invalid, read_header, root, wal_start, History, NativeJournal, NativeRecord,
};
use crate::{checkpoint::sync_dir, extras::PRODUCER_WINDOW, failpoint::FailPoint};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fs,
    io::{self, BufReader, BufWriter, Read, Write},
    sync::Arc,
};
use tempfile::NamedTempFile;

fn cut_name(cut: u64) -> String {
    format!("state-{cut:020}.cut")
}

type Event<T> = (u64, T);

// Use the same sparse selection for checkpoint publication and verification.
// During recovery retain only a digest per selected event, not every body.
struct Shadow<T> {
    keys: HashMap<String, Event<T>>,
    watermarks: HashMap<String, (u64, Event<T>)>,
    producers: VecDeque<Event<T>>,
}

impl<T> Default for Shadow<T> {
    fn default() -> Self {
        Self {
            keys: HashMap::new(),
            watermarks: HashMap::new(),
            producers: VecDeque::new(),
        }
    }
}

impl<T: Clone> Shadow<T> {
    fn apply(&mut self, record: &NativeRecord, value: T) {
        let event = (record.offset, value);
        self.keys.insert(record.key.clone(), event.clone());
        if let Some((id, seq)) = &record.producer {
            let high = self
                .watermarks
                .entry(id.clone())
                .or_insert_with(|| (*seq, event.clone()));
            if high.0 < *seq {
                *high = (*seq, event.clone());
            }
            if self.producers.len() == PRODUCER_WINDOW {
                self.producers.pop_front();
            }
            self.producers.push_back(event);
        }
    }

    fn ordered(self) -> BTreeMap<u64, T> {
        self.keys
            .into_values()
            .chain(self.watermarks.into_values().map(|(_, event)| event))
            .chain(self.producers)
            .collect()
    }
}

#[derive(Default)]
pub(super) struct Recovery {
    pub(super) history: History,
    overlap: Shadow<[u8; 32]>,
    missing_base: bool,
}

fn recoverable_cut(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
    )
}

impl Recovery {
    fn fingerprint(journal: &NativeJournal, row: &NativeRecord) -> io::Result<[u8; 32]> {
        let mut hash = Sha256::new();
        row.write(&mut hash, &journal.id)?;
        Ok(hash.finalize().into())
    }

    pub(super) fn accept(&mut self, journal: &NativeJournal, row: NativeRecord) -> io::Result<()> {
        let covered = row.offset <= journal.checkpoint_cut;
        if covered && journal.checkpoint_cut > journal.floor {
            self.overlap.apply(&row, Self::fingerprint(journal, &row)?);
        }
        // Sparse cuts can omit versions through the floor. During WAL replay
        // only a missing base can leave an unknown predecessor in that range.
        let sparse_through = if row.offset <= journal.floor || (covered && self.missing_base) {
            journal.floor
        } else {
            0
        };
        self.history.check(row, sparse_through)
    }
}

impl NativeJournal {
    pub(super) fn recovery_base(&self) -> io::Result<Recovery> {
        let mut state = Recovery::default();
        if let Err(error) = self.read_cut(self.floor, |row| state.accept(self, row)) {
            if self.checkpoint_cut == self.floor || !recoverable_cut(&error) {
                return Err(error);
            }
            // The current cut can stand alone. Seed only the old rows it
            // retained, then reconstruct its newer rows from the live WAL.
            state = Recovery {
                missing_base: true,
                ..Recovery::default()
            };
            self.read_cut(self.checkpoint_cut, |row| {
                if row.offset <= self.floor {
                    state.accept(self, row)?;
                }
                Ok(())
            })?;
        }
        Ok(state)
    }

    pub(super) fn verify_overlap(&mut self, state: Recovery) -> io::Result<()> {
        if self.checkpoint_cut == self.floor {
            return Ok(());
        }
        let mut expected = state.overlap.ordered();
        let mut disagrees = false;
        let result = self.read_cut(self.checkpoint_cut, |row| {
            if expected.remove(&row.offset) != Some(Recovery::fingerprint(self, &row)?) {
                disagrees = true;
            }
            Ok(())
        });
        if let Err(error) = result {
            if state.missing_base || !recoverable_cut(&error) {
                return Err(error);
            }
            // The earlier cut and the entire suffix have already validated.
            self.checkpoint_cut = self.floor;
        } else if disagrees || !expected.is_empty() {
            // Two independently valid histories disagree. Neither wins.
            return Err(invalid("native checkpoint and retained WAL disagree"));
        }
        Ok(())
    }

    pub(super) fn read_cut(
        &self,
        cut: u64,
        mut emit: impl FnMut(NativeRecord) -> io::Result<()>,
    ) -> io::Result<()> {
        if cut == 0 {
            return Ok(());
        }
        let mut input = BufReader::new(root::regular(&self.dir.join(cut_name(cut)))?);
        let [saved, count, window] = read_header(&mut input, b"VNCP", &self.id)?;
        if saved != cut || count > cut || window != PRODUCER_WINDOW as u64 {
            return Err(invalid("incompatible native checkpoint"));
        }
        let mut seen = 0;
        for _ in 0..count {
            let record = NativeRecord::read(&mut input, &self.id)?;
            if record.offset <= seen || record.offset > cut {
                return Err(invalid("invalid native checkpoint order"));
            }
            seen = record.offset;
            emit(record)?;
        }
        if seen != cut || input.read(&mut [0])? != 0 {
            return Err(invalid("incomplete native checkpoint or extra bytes"));
        }
        Ok(())
    }

    /// Publish a complete cut and retire history only through the previous
    /// verified checkpoint. The owner serializes this operation with appends.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.require_writer()?;
        if self.written == self.checkpoint_cut {
            return Ok(());
        }
        let result = self.install_cut();
        self.fenced |= result.is_err();
        result
    }

    fn install_cut(&mut self) -> io::Result<()> {
        fail(FailPoint::BeforeCheckpoint)?;
        self.sync()?;
        let cut = self.written;
        let mut shadow = Shadow::default();
        self.recover(|record| {
            let record = Arc::new(record);
            shadow.apply(&record, record.clone());
            Ok(())
        })?;
        let ordered = shadow.ordered();
        let mut temp = NamedTempFile::new_in(&self.dir)?;
        {
            let mut out = BufWriter::new(&mut temp);
            out.write_all(&header(
                b"VNCP",
                &self.id,
                [cut, ordered.len() as u64, PRODUCER_WINDOW as u64],
            ))?;
            for record in ordered.values() {
                record.write(&mut out, &self.id)?;
            }
            out.flush()?;
        }
        temp.as_file().sync_all()?;
        fail(FailPoint::BeforeCheckpointRename)?;
        temp.persist(self.dir.join(cut_name(cut)))?;
        fail(FailPoint::AfterCheckpointRename)?;
        sync_dir(&self.dir)?;
        self.read_cut(cut, |record| {
            if ordered.get(&record.offset).map(Arc::as_ref) != Some(&record) {
                return Err(invalid("native checkpoint did not round trip"));
            }
            Ok(())
        })?;
        // Force a segment boundary at every checkpoint, so advancing the
        // replay floor never removes a partially covered segment.
        self.rotate()?;
        let previous = self.checkpoint_cut;
        fail(FailPoint::BeforePublish)?;
        self.publish_progress(cut, previous)?;
        fail(FailPoint::AfterPublish)?;
        self.floor = previous;
        self.checkpoint_cut = cut;
        self.segments.retain(|&start, _| start > self.floor);
        self.prune_retired()?;
        sync_dir(&self.dir)?;
        fail(FailPoint::AfterCheckpoint)
    }

    // An earlier process may have died after publishing its frontier but
    // before retiring any or all of its files. Reconcile from canonical
    // names, never requiring an obsolete file to exist.
    fn prune_retired(&self) -> io::Result<()> {
        for entry in self.dir.read_dir()? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let retired_wal = wal_start(name).is_some_and(|first| first <= self.floor);
            let retired_cut = name
                .strip_prefix("state-")
                .and_then(|v| v.strip_suffix(".cut"))
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|v| v > 0 && v < self.floor && name == cut_name(v));
            if retired_wal || retired_cut {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
}
