//! Standalone native WAL. Identity is fixed before opening a writer. The
//! broker owns mutation decisions and installs state only after [NativeJournal::append].
//! All readers (recovery, checkpoint, replay) use the same checked record decoder.
//! See `docs/native-storage.md` for the on-disk contract and rollback procedure.

mod checkpoint;
mod record;
mod root;

use crate::{
    checkpoint::sync_dir,
    failpoint::{self, FailPoint},
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{File, OpenOptions},
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::NamedTempFile;

pub use record::NativeRecord;
pub use root::NativeRoot;

/// Distinct from both R2 and the transaction reader floor.
pub const FORMAT_VERSION: u32 = 0x0002_0002;
const HEADER: usize = 68;
const FRONTIER: &str = "native.frontier";

// Transient startup state. A sparse cut can omit intermediate versions. The
// contiguous suffix must link exactly, including tombstones and preimages.
#[derive(Default)]
struct History(HashMap<String, Prior>);

struct Prior {
    version: u64,
    body: Option<Arc<[u8]>>,
}

impl History {
    fn check(&mut self, row: NativeRecord, sparse_through: u64) -> io::Result<()> {
        let previous = self.0.get(&row.key);
        let version = previous.map_or(0, |r| r.version);
        if row.previous_version < version
            || (row.previous_version > sparse_through && row.previous_version != version)
            || (row.previous_version == version
                && previous.and_then(|r| r.body.as_deref()) != row.previous.as_deref())
        {
            return Err(invalid("native prior version or preimage mismatch"));
        }
        self.0.insert(
            row.key,
            Prior {
                version: row.version,
                body: row.body,
            },
        );
        Ok(())
    }
}

#[derive(Debug)]
struct Segment {
    // Byte position of each record relative to this file. Removed as a unit
    // on retention, so seeking a page never scans the prefix of the log.
    positions: Vec<u64>,
    len: u64,
}

impl Default for Segment {
    fn default() -> Self {
        Self {
            positions: Vec::new(),
            len: HEADER as u64,
        }
    }
}

/// One owned journal for a fixed catalog entry. Errors after a write may
/// indicate an unknown outcome. If fenced, reconcile by producer identity
/// after reopening and never acknowledge the failed operation as durable.
#[derive(Debug)]
pub struct NativeJournal {
    dir: PathBuf,
    id: [u8; 32],
    segments: BTreeMap<u64, Segment>,
    segment_bytes: u64,
    writer: Option<BufWriter<File>>,
    written: u64,
    synced: u64,
    checkpoint_cut: u64,
    floor: u64,
    fenced: bool,
    _lock: root::Guard,
    _root: Option<Arc<root::Guard>>,
}

fn invalid(why: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

fn fail(at: FailPoint) -> io::Result<()> {
    failpoint::check(at).map_err(io::Error::other)
}

fn wal_name(start: u64) -> String {
    format!("native-{start:020}.wal")
}

fn wal_start(name: &str) -> Option<u64> {
    name.strip_suffix(".wal")?
        .strip_prefix("native-")?
        .parse::<u64>()
        .ok()
        .filter(|&v| v > 0 && name == wal_name(v))
}

// The same versioned, identity-bound header is used for segments, cuts,
// durable progress and old-reader guards. The magic separates the domains.
fn header(magic: &[u8; 4], id: &[u8; 32], values: [u64; 3]) -> [u8; HEADER] {
    let mut bytes = [0; HEADER];
    bytes[..4].copy_from_slice(magic);
    bytes[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    bytes[8..40].copy_from_slice(id);
    for (chunk, value) in bytes[40..64].chunks_exact_mut(8).zip(values) {
        chunk.copy_from_slice(&value.to_le_bytes());
    }
    let crc = crc32c::crc32c(&bytes[..64]);
    bytes[64..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

fn read_header(input: &mut impl Read, magic: &[u8; 4], id: &[u8; 32]) -> io::Result<[u64; 3]> {
    let mut bytes = [0; HEADER];
    input.read_exact(&mut bytes)?;
    let mut values = [0; 3];
    for (value, chunk) in values.iter_mut().zip(bytes[40..64].chunks_exact(8)) {
        *value = u64::from_le_bytes(chunk.try_into().unwrap());
    }
    if crc32c::crc32c(&bytes[..64]).to_le_bytes() != bytes[64..] {
        return Err(invalid("native header checksum mismatch"));
    }
    if bytes != header(magic, id, values) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "native header version or identity mismatch",
        ));
    }
    Ok(values)
}

fn active_file(path: &Path) -> io::Result<File> {
    root::regular(path)?;
    OpenOptions::new().append(true).open(path)
}

impl NativeJournal {
    fn load(
        dir: &Path,
        manifest: &[u8],
        read_only: bool,
        root_lock: Option<Arc<root::Guard>>,
    ) -> io::Result<Self> {
        let lock = root::verify(dir, manifest)?;
        let id = Sha256::digest(manifest).into();
        let mut progress = root::regular(&dir.join(FRONTIER))?;
        let [synced, head, floor] = read_header(&mut progress, b"VNFR", &id)?;
        if progress.metadata()?.len() != HEADER as u64 || head > synced || floor > head {
            return Err(invalid("invalid durable frontier"));
        }
        let mut journal = Self {
            dir: dir.into(),
            id,
            segments: BTreeMap::new(),
            segment_bytes: 8 * 1024 * 1024,
            writer: None,
            written: floor,
            synced,
            checkpoint_cut: head,
            floor,
            fenced: false,
            _lock: lock,
            _root: root_lock,
        };
        let mut recovery = journal.recovery_base()?;
        let mut starts = Vec::new();
        for entry in dir.read_dir()? {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            if name.ends_with(".wal") {
                let first =
                    wal_start(&name).ok_or_else(|| invalid("unrecognized native segment name"))?;
                if first > floor {
                    starts.push(first);
                }
            }
        }
        starts.sort_unstable();
        let &last = starts.last().ok_or_else(|| invalid("missing native WAL"))?;
        for start in starts {
            let segment = journal.inspect(start, start == last, &mut recovery)?;
            journal.segments.insert(start, segment);
        }
        if journal.written < synced {
            return Err(invalid("missing durable native records"));
        }
        journal.verify_overlap(recovery)?;
        if !read_only {
            let path = dir.join(wal_name(last));
            let file = active_file(&path)?;
            let end = journal.segments[&last].len;
            if file.metadata()?.len() != end {
                // inspect proved this is an incomplete, unsynced active tail.
                // Windows denies SetEndOfFile on an append-only handle.
                // Keep the live writer append-only and grant write access
                // solely for this validated repair under the journal lock.
                #[cfg(windows)]
                let file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(end)?;
                file.sync_all()?;
            }
            journal.writer = Some(BufWriter::new(file));
        }
        Ok(journal)
    }

    fn inspect(
        &mut self,
        first: u64,
        active: bool,
        recovery: &mut checkpoint::Recovery,
    ) -> io::Result<Segment> {
        if self.written.checked_add(1) != Some(first) {
            return Err(invalid("native WAL segment gap"));
        }
        let file = root::regular(&self.dir.join(wal_name(first)))?;
        let len = file.metadata()?.len();
        let mut input = BufReader::new(file);
        if read_header(&mut input, b"VNWL", &self.id)? != [first, 0, 0] {
            return Err(invalid("native segment starts at wrong offset"));
        }
        let mut segment = Segment::default();
        while segment.len < len {
            match NativeRecord::read(&mut input, &self.id) {
                Ok(record) => {
                    if self.written.checked_add(1) != Some(record.offset) {
                        return Err(invalid("native WAL record gap"));
                    }
                    segment.positions.push(segment.len);
                    segment.len += record.encoded_len() as u64;
                    self.written = record.offset;
                    recovery.accept(self, record)?;
                }
                Err(e)
                    if active
                        && self.written >= self.synced
                        && e.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    let next = self
                        .written
                        .checked_add(1)
                        .ok_or_else(|| invalid("native offset exhausted"))?;
                    input.seek(SeekFrom::Start(segment.len))?;
                    NativeRecord::check_tail(
                        &mut input,
                        len - segment.len,
                        &self.id,
                        next,
                        &recovery.history,
                    )?;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(segment)
    }

    /// Last complete record handed to the OS.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Last record whose segment and durable frontier have both been synced.
    pub fn synced(&self) -> u64 {
        self.synced
    }

    /// Earliest accepted exclusive replay cursor.
    pub fn floor(&self) -> u64 {
        self.floor
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced
    }

    /// Stop this stream after an owner failure between journal handoff and
    /// publication of the receipt. Only checked restart can clear the fence.
    pub fn fence(&mut self) {
        self.fenced = true;
    }

    pub fn set_segment_bytes(&mut self, size: u64) {
        self.segment_bytes = size.max(HEADER as u64);
    }

    fn require_writer(&self) -> io::Result<()> {
        if self.fenced {
            return Err(io::Error::other("native journal fenced, outcome unknown"));
        }
        if self.writer.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "native reader only",
            ));
        }
        Ok(())
    }

    /// Admission rejection happens before touching the file. Any later I/O
    /// error fences this stream until recovery, including a failed fsync.
    pub fn append(&mut self, record: &NativeRecord, strict: bool) -> io::Result<()> {
        self.require_writer()?;
        record.validate()?;
        if self.written.checked_add(1) != Some(record.offset) {
            return Err(invalid("non-contiguous native offset"));
        }
        fail(FailPoint::BeforeAppend)?;
        let result = self.write(record, strict);
        self.fenced |= result.is_err();
        result
    }

    fn write(&mut self, record: &NativeRecord, strict: bool) -> io::Result<()> {
        let size = record.encoded_len() as u64;
        let (_, current) = self.segments.last_key_value().unwrap();
        if !current.positions.is_empty() && current.len.saturating_add(size) > self.segment_bytes {
            self.rotate()?;
        }
        let out = self.writer.as_mut().unwrap();
        #[cfg(test)]
        if let Some(action) = crate::faults::take("native.write") {
            let mut frame = Vec::new();
            record.write(&mut frame, &self.id)?;
            crate::faults::inject_write(action, out, &frame)?;
            // Only a delay can succeed. Continue with the normal encoder.
        }
        record.write(out, &self.id)?;
        out.flush()?;
        fail(FailPoint::AfterNativeWrite)?;
        let mut last = self.segments.last_entry().unwrap();
        let current = last.get_mut();
        current.positions.push(current.len);
        current.len += size;
        self.written = record.offset;
        fail(FailPoint::AfterAppend)?;
        if strict {
            self.sync()?;
        }
        Ok(())
    }

    /// Group barrier for the current journal. A duplicate retry requesting
    /// DURABLE must also call this if its offset is above [Self::synced].
    pub fn sync(&mut self) -> io::Result<()> {
        self.require_writer()?;
        if self.synced == self.written {
            return Ok(());
        }
        let result = (|| {
            fail(FailPoint::BeforeSync)?;
            #[cfg(test)]
            tests::before_sync(self.written, self.synced)?;
            #[cfg(test)]
            crate::faults::hit("native.sync")?;
            self.writer.as_ref().unwrap().get_ref().sync_all()?;
            self.publish_progress(self.checkpoint_cut, self.floor)?;
            self.synced = self.written;
            fail(FailPoint::AfterSync)
        })();
        self.fenced |= result.is_err();
        result
    }

    fn publish_progress(&self, head: u64, floor: u64) -> io::Result<()> {
        let mut file = NamedTempFile::new_in(&self.dir)?;
        file.write_all(&header(b"VNFR", &self.id, [self.written, head, floor]))?;
        file.as_file().sync_all()?;
        #[cfg(test)]
        crate::faults::hit("native.frontier")?;
        file.persist(self.dir.join(FRONTIER))?;
        sync_dir(&self.dir)
    }

    fn rotate(&mut self) -> io::Result<()> {
        if self
            .segments
            .last_key_value()
            .unwrap()
            .1
            .positions
            .is_empty()
        {
            return Ok(());
        }
        fail(FailPoint::BeforeSegmentRotate)?;
        self.sync()?;
        let start = self
            .written
            .checked_add(1)
            .ok_or_else(|| invalid("native offset exhausted"))?;
        let path = self.dir.join(wal_name(start));
        let mut file = NamedTempFile::new_in(&self.dir)?;
        file.write_all(&header(b"VNWL", &self.id, [start, 0, 0]))?;
        file.as_file().sync_all()?;
        file.persist_noclobber(&path)?;
        sync_dir(&self.dir)?;
        self.writer = Some(BufWriter::new(active_file(&path)?));
        self.segments.insert(start, Segment::default());
        fail(FailPoint::AfterSegmentRotate)
    }

    /// Restore sparse checkpoint decisions in original offset order followed
    /// by the contiguous tail. Assign rows/tombstones unconditionally and
    /// record all producer outcomes. This is not a replay stream.
    pub fn recover(&self, mut emit: impl FnMut(NativeRecord) -> io::Result<()>) -> io::Result<()> {
        self.read_cut(self.checkpoint_cut, &mut emit)?;
        self.visit(self.checkpoint_cut, self.written, |r| {
            emit(r)?;
            Ok(true)
        })
    }

    /// Read (after, through] under both a byte and count budget. A caller
    /// continuing an old scan after retention advances receives NotFound.
    pub fn scan(
        &self,
        after: u64,
        through: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> io::Result<Vec<NativeRecord>> {
        if max_records == 0 || max_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty native scan budget",
            ));
        }
        let mut records = Vec::new();
        let mut remaining = max_bytes;
        self.visit(after, through, |record| {
            let Some(next) = remaining.checked_sub(record.encoded_len()) else {
                if records.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "native row exceeds scan budget",
                    ));
                }
                return Ok(false);
            };
            remaining = next;
            records.push(record);
            Ok(records.len() < max_records && remaining > 0)
        })?;
        Ok(records)
    }

    fn visit(
        &self,
        after: u64,
        through: u64,
        mut emit: impl FnMut(NativeRecord) -> io::Result<bool>,
    ) -> io::Result<()> {
        if after < self.floor {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "expired native replay cursor",
            ));
        }
        if through > self.written || after > through {
            return Err(invalid("native cursor outside committed range"));
        }
        if after == through {
            return Ok(());
        }
        let start = *self
            .segments
            .range(..=after + 1)
            .next_back()
            .ok_or_else(|| invalid("missing replay segment"))?
            .0;
        let mut seen = after;
        for (&first, segment) in self.segments.range(start..) {
            let mut file = BufReader::new(root::regular(&self.dir.join(wal_name(first)))?);
            if read_header(&mut file, b"VNWL", &self.id)? != [first, 0, 0] {
                return Err(invalid("replay segment identity changed"));
            }
            let index =
                usize::try_from(seen + 1 - first).map_err(|_| invalid("replay index overflow"))?;
            let &position = segment
                .positions
                .get(index)
                .ok_or_else(|| invalid("missing native offset"))?;
            file.seek(SeekFrom::Start(position))?;
            for _ in index..segment.positions.len() {
                let record = NativeRecord::read(&mut file, &self.id)?;
                if seen.checked_add(1) != Some(record.offset) {
                    return Err(invalid("replay offset discontinuity"));
                }
                seen = record.offset;
                if !emit(record)? || seen == through {
                    return Ok(());
                }
            }
        }
        Err(invalid("missing native replay tail"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, sync::mpsc, time::Duration};

    type SyncHook = Box<dyn FnOnce(u64, u64) -> io::Result<()>>;
    thread_local! {
        static HOOK: RefCell<Option<SyncHook>> = const { RefCell::new(None) };
    }

    pub(super) fn before_sync(written: u64, synced: u64) -> io::Result<()> {
        if let Some(hook) = HOOK.take() {
            hook(written, synced)?;
        }
        Ok(())
    }

    #[test]
    fn strict_barrier_waits_for_this_stream_and_fences_sync_errors() {
        let root = tempfile::tempdir().unwrap();
        let mut journal = NativeJournal::open(root.path(), "one", false).unwrap();
        let sample = |offset| NativeRecord {
            offset,
            version: offset,
            previous_version: offset - 1,
            ingest_ns: 1_700_000_000_000_000_000 + offset,
            key: "A".into(),
            body: Some(Arc::from([1])),
            previous: None,
            producer: None,
            digest: [0; 32],
        };
        journal.append(&sample(1), false).unwrap();
        assert_eq!((journal.written(), journal.synced()), (1, 0));
        let (entered, blocked) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let timeout = Duration::from_secs(10);
        let worker = std::thread::spawn(move || {
            HOOK.replace(Some(Box::new(move |written, synced| {
                entered.send((written, synced)).unwrap();
                wait.recv_timeout(timeout).unwrap();
                Ok(())
            })));
            journal.append(&sample(2), true).unwrap();
            journal
        });
        assert_eq!(blocked.recv_timeout(timeout).unwrap(), (2, 0));
        let other = tempfile::tempdir().unwrap();
        let mut second = NativeJournal::open(other.path(), "two", false).unwrap();
        second.append(&sample(1), false).unwrap();
        second.append(&sample(2), true).unwrap();
        assert_eq!(second.synced(), 2);
        assert!(!worker.is_finished());
        release.send(()).unwrap();
        let mut journal = worker.join().unwrap();
        assert_eq!(journal.synced(), 2);
        HOOK.replace(Some(Box::new(|_, _| {
            Err(io::Error::other("sync I/O error"))
        })));
        assert!(journal.append(&sample(3), true).is_err());
        assert!(journal.is_fenced());
        assert_eq!((journal.written(), journal.synced()), (3, 2));
        assert!(journal.sync().is_err());
    }
}
