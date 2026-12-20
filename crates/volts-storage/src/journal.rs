//! Append-only segment writer with group commit batching.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use volts_model::OwnerStore;

use crate::failpoint::{check, FailPoint};
use crate::format::{
    unwrap_record, wrap_record, FormatError, JournalEntry, JournalOutcome, SegmentHeader,
    DEFAULT_GROUP_COMMIT_BYTES, DEFAULT_SEEK_EVERY, FORMAT_VERSION, MAGIC_SEGMENT,
};

#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error(transparent)]
    Failpoint(#[from] crate::failpoint::FailPointCrash),
    #[error("journal full / enospc simulated")]
    NoSpace,
    #[error("{0}")]
    Other(String),
}

pub struct JournalWriter {
    dir: PathBuf,
    generation: [u8; 16],
    partition: u32,
    segment_id: u32,
    segment_path: PathBuf,
    file: File,
    next_offset: u64,
    pending_bytes: u64,
    last_flush: Instant,
    group_commit_bytes: u64,
    seek_every: u32,
    records_in_segment: u32,
    max_segment_bytes: u64,
    sparse_index: Vec<(u64, u64)>,
}

impl JournalWriter {
    pub fn open_or_create(
        dir: impl AsRef<Path>,
        generation: [u8; 16],
        partition: u32,
        start_offset: u64,
    ) -> Result<Self, JournalError> {
        std::fs::create_dir_all(&dir)?;
        let dir = dir.as_ref().to_path_buf();
        let segment_id = 0u32;
        let segment_path = dir.join(format!("segment-{segment_id:08}.log"));
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&segment_path)?;
        let len = file.metadata()?.len();
        let mut next_offset = start_offset;
        if len == 0 {
            let hdr = SegmentHeader {
                magic: MAGIC_SEGMENT,
                format_version: FORMAT_VERSION,
                generation,
                partition,
                first_offset: start_offset.max(1),
                created_ns: 0,
                header_crc: 0,
            };
            file.write_all(&hdr.encode())?;
        } else {
            next_offset = scan_segment_last_offset(&mut file)? + 1;
        }
        Ok(Self {
            dir,
            generation,
            partition,
            segment_id,
            segment_path,
            file,
            next_offset,
            pending_bytes: 0,
            last_flush: Instant::now(),
            group_commit_bytes: DEFAULT_GROUP_COMMIT_BYTES,
            seek_every: DEFAULT_SEEK_EVERY,
            records_in_segment: 0,
            max_segment_bytes: 8 * 1024 * 1024,
            sparse_index: Vec::new(),
        })
    }

    pub fn append_entry(&mut self, entry: &JournalEntry) -> Result<(), JournalError> {
        check(FailPoint::BeforeAppend)?;
        let payload = serde_json::to_vec(entry).map_err(|e| JournalError::Other(e.to_string()))?;
        let frame = wrap_record(&payload);
        self.file.write_all(&frame)?;
        self.pending_bytes += frame.len() as u64;
        self.records_in_segment += 1;
        if self.records_in_segment % self.seek_every == 0 {
            let pos = self.file.stream_position()?;
            self.sparse_index.push((entry.offset, pos));
        }
        check(FailPoint::AfterAppend)?;
        if self.pending_bytes >= self.group_commit_bytes {
            self.sync()?;
        }
        if self.file.metadata()?.len() >= self.max_segment_bytes {
            self.rotate_segment()?;
        }
        self.next_offset = entry.offset + 1;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<(), JournalError> {
        check(FailPoint::BeforeSync)?;
        self.file.sync_all()?;
        self.pending_bytes = 0;
        self.last_flush = Instant::now();
        check(FailPoint::AfterSync)?;
        Ok(())
    }

    pub fn maybe_sync_idle(&mut self, max_wait: Duration) -> Result<(), JournalError> {
        if self.pending_bytes > 0 && self.last_flush.elapsed() >= max_wait {
            self.sync()?;
        }
        Ok(())
    }

    fn rotate_segment(&mut self) -> Result<(), JournalError> {
        check(FailPoint::BeforeSegmentRotate)?;
        self.sync()?;
        self.segment_id += 1;
        self.segment_path = self.dir.join(format!("segment-{:08}.log", self.segment_id));
        self.file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&self.segment_path)?;
        let hdr = SegmentHeader {
            magic: MAGIC_SEGMENT,
            format_version: FORMAT_VERSION,
            generation: self.generation,
            partition: self.partition,
            first_offset: self.next_offset,
            created_ns: 0,
            header_crc: 0,
        };
        self.file.write_all(&hdr.encode())?;
        self.records_in_segment = 0;
        self.sparse_index.clear();
        check(FailPoint::AfterSegmentRotate)?;
        Ok(())
    }

    pub fn segment_refs(&self) -> Vec<crate::format::SegmentRef> {
        vec![crate::format::SegmentRef {
            path: self
                .segment_path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            first_offset: self.next_offset.saturating_sub(1),
            last_offset: self.next_offset.saturating_sub(1),
        }]
    }
}

fn scan_segment_last_offset(file: &mut File) -> Result<u64, JournalError> {
    file.seek(SeekFrom::Start(48))?;
    let mut last = 0u64;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    let mut off = 0usize;
    while off + 8 <= buf.len() {
        let len = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
        if off + 4 + len + 4 > buf.len() {
            break;
        }
        let payload = unwrap_record(&buf[off..off + 4 + len + 4])?;
        if let Ok(entry) = serde_json::from_slice::<JournalEntry>(payload) {
            last = entry.offset;
        }
        off += 4 + len + 4;
    }
    Ok(last)
}

pub fn apply_entry_to_store(store: &mut OwnerStore, entry: &JournalEntry) {
    match &entry.outcome {
        JournalOutcome::Applied { .. } => {
            if let Ok(Some(prepared)) = store.try_prepare(&entry.mutation) {
                store.apply_prepared(entry.offset, prepared);
            }
        }
        JournalOutcome::NoOp | JournalOutcome::Rejected { .. } => {}
    }
}

pub fn replay_dir(
    dir: &Path,
    store: &mut OwnerStore,
    min_offset_exclusive: u64,
) -> Result<ReplayStats, JournalError> {
    let mut stats = ReplayStats::default();
    let mut paths: Vec<_> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "log"))
        .collect();
    paths.sort();
    for path in paths {
        let mut file = File::open(path)?;
        let mut header_buf = [0u8; 48];
        if file.read_exact(&mut header_buf).is_err() {
            continue;
        }
        let _hdr = SegmentHeader::decode(&header_buf)?;
        let mut rest = Vec::new();
        file.read_to_end(&mut rest)?;
        let mut off = 0usize;
        while off + 8 <= rest.len() {
            let len = u32::from_le_bytes(rest[off..off + 4].try_into().unwrap()) as usize;
            if off + 4 + len + 4 > rest.len() {
                stats.torn_tail = true;
                break;
            }
            let frame = &rest[off..off + 4 + len + 4];
            match unwrap_record(frame) {
                Ok(payload) => match serde_json::from_slice::<JournalEntry>(payload) {
                    Ok(entry) => {
                        if entry.offset <= min_offset_exclusive {
                            off += 4 + len + 4;
                            continue;
                        }
                        apply_entry_to_store(store, &entry);
                        stats.entries += 1;
                        stats.last_offset = entry.offset;
                    }
                    Err(_) => {
                        stats.torn_tail = true;
                        break;
                    }
                },
                Err(FormatError::Checksum) => {
                    stats.quarantined = true;
                    break;
                }
                Err(FormatError::Truncated) => {
                    stats.torn_tail = true;
                    break;
                }
                Err(e) => return Err(e.into()),
            }
            off += 4 + len + 4;
        }
    }
    Ok(stats)
}

#[derive(Debug, Default, Clone)]
pub struct ReplayStats {
    pub entries: u64,
    pub last_offset: u64,
    pub torn_tail: bool,
    pub quarantined: bool,
}
