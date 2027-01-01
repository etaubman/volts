//! Keep the latest event for every key (including tombstones), the retry
//! window, and each producer's high-water event. The ordered union can be fed
//! straight to the live row installer and ProducerWindow on recovery.

use super::{fail, header, invalid, read_header, root, wal_start, NativeJournal, NativeRecord};
use crate::{checkpoint::sync_dir, extras::PRODUCER_WINDOW, failpoint::FailPoint};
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

#[derive(Default)]
struct Shadow {
    keys: HashMap<String, Arc<NativeRecord>>,
    watermarks: HashMap<String, Arc<NativeRecord>>,
    producers: VecDeque<Arc<NativeRecord>>,
}

impl Shadow {
    fn apply(&mut self, record: NativeRecord) {
        let record = Arc::new(record);
        self.keys.insert(record.key.clone(), record.clone());
        if let Some((id, seq)) = &record.producer {
            let high = self
                .watermarks
                .entry(id.clone())
                .or_insert_with(|| record.clone());
            if high.producer.as_ref().is_some_and(|(_, n)| n < seq) {
                *high = record.clone();
            }
            if self.producers.len() == PRODUCER_WINDOW {
                self.producers.pop_front();
            }
            self.producers.push_back(record);
        }
    }

    fn ordered(self) -> BTreeMap<u64, Arc<NativeRecord>> {
        self.keys
            .into_values()
            .chain(self.watermarks.into_values())
            .chain(self.producers)
            .map(|record| (record.offset, record))
            .collect()
    }
}

impl NativeJournal {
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
            shadow.apply(record);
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
