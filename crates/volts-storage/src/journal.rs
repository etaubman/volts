//! Append-only WAL segments and readers for recovery, range scans and live tailing.
//!
//! A segment starts with a 48-byte [`SegmentHeader`]. Each following record
//! has its own length and checksum. Readers can encounter an incomplete record
//! while the writer is appending. Only recovery with exclusive ownership may
//! truncate the active segment.

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::value::RawValue;
use volts_model::OwnerStore;

use crate::failpoint::{check, FailPoint};
use crate::format::{
    unwrap_record, FormatError, JournalEntry, JournalEntryRaw, JournalEntryRef, JournalOutcome,
    SegmentHeader, DEFAULT_GROUP_COMMIT_BYTES, DEFAULT_SEEK_EVERY, FORMAT_VERSION, MAGIC_SEGMENT,
};
use volts_model::StateMutation;

/// How [`encode_wal_entry_ref`] serializes the JSON body of a WAL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WalEntryEncoding {
    #[default]
    Reference,
    /// Fixed-layout encoder for [`StateMutation::Replace`] with [`JournalOutcome::Applied`]
    /// and no applied row; falls back to the reference path for all other shapes.
    Specialized,
}

/// Resolve `VOLTS_T09` once (`off` or unset = reference, `on` = specialized; malformed = reference).
pub fn wal_entry_encoding_from_env() -> WalEntryEncoding {
    use std::sync::OnceLock;
    static MODE: OnceLock<WalEntryEncoding> = OnceLock::new();
    *MODE.get_or_init(|| match std::env::var("VOLTS_T09").as_deref() {
        Ok("on") => WalEntryEncoding::Specialized,
        Ok("off") | Err(_) => WalEntryEncoding::Reference,
        _ => WalEntryEncoding::Reference,
    })
}

fn strict_sync_batch_from_env() -> u64 {
    std::env::var("VOLTS_WAL_STRICT_SYNC_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(256)
}

fn strict_sync_max_wait_from_env() -> Duration {
    let us = std::env::var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    Duration::from_micros(us.max(1))
}

/// Serde-backed reference encoding (oracle for byte identity).
fn encode_wal_entry_reference(
    entry: &JournalEntryRef<'_>,
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    serde_json::to_writer(&mut *out, &entry.head)?;
    out.pop();
    if let Some(doc) = entry.payload {
        out.extend_from_slice(b",\"payload\":");
        out.extend_from_slice(doc.as_str().as_bytes());
    }
    for (name, n) in [
        (",\"prev_version\":", entry.prev_version),
        (",\"expire_at_ns\":", entry.expire_at_ns),
    ] {
        if let Some(n) = n {
            out.extend_from_slice(name.as_bytes());
            serde_json::to_writer(&mut *out, &n)?;
        }
    }
    out.push(b'}');
    Ok(())
}

fn wal_entry_specialized_eligible(entry: &JournalEntryRef<'_>) -> bool {
    matches!(
        (entry.head.mutation, entry.head.outcome),
        (
            StateMutation::Replace(_),
            JournalOutcome::Applied { row: None }
        )
    )
}

fn write_json_string_value(out: &mut Vec<u8>, value: &str) -> serde_json::Result<()> {
    serde_json::to_writer(&mut *out, value)
}

fn write_json_number_u64(out: &mut Vec<u8>, value: u64) -> serde_json::Result<()> {
    serde_json::to_writer(&mut *out, &value)
}

fn write_json_number_i64(out: &mut Vec<u8>, value: i64) -> serde_json::Result<()> {
    serde_json::to_writer(&mut *out, &value)
}

/// Fixed-layout encoder for the common replace / applied-without-row record header.
fn encode_wal_entry_specialized(
    entry: &JournalEntryRef<'_>,
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    let StateMutation::Replace(row) = entry.head.mutation else {
        debug_assert!(false, "specialized encoder called for ineligible mutation");
        return entry.encode_into(out);
    };
    let JournalOutcome::Applied { row: None } = entry.head.outcome else {
        debug_assert!(false, "specialized encoder called for ineligible outcome");
        return entry.encode_into(out);
    };

    out.push(b'{');
    out.extend_from_slice(b"\"offset\":");
    write_json_number_u64(out, entry.head.offset)?;
    out.extend_from_slice(b",\"ingest_ns\":");
    write_json_number_u64(out, entry.head.ingest_ns)?;
    out.extend_from_slice(b",\"event_ns\":");
    write_json_number_u64(out, entry.head.event_ns)?;
    out.extend_from_slice(b",\"producer_id\":");
    write_json_string_value(out, entry.head.producer_id)?;
    out.extend_from_slice(b",\"producer_seq\":");
    write_json_number_u64(out, entry.head.producer_seq)?;
    out.extend_from_slice(b",\"request_digest\":");
    write_json_string_value(out, entry.head.request_digest)?;
    out.extend_from_slice(b",\"mutation\":{\"Replace\":{");
    out.extend_from_slice(b"\"key\":");
    write_json_string_value(out, &row.key)?;
    out.extend_from_slice(b",\"region\":");
    write_json_string_value(out, &row.region)?;
    out.extend_from_slice(b",\"status\":");
    write_json_string_value(out, &row.status)?;
    if let Some(filled) = row.filled {
        out.extend_from_slice(b",\"filled\":");
        write_json_number_i64(out, filled)?;
    }
    out.extend_from_slice(b"}},\"outcome\":{\"applied\":{\"row\":null}}");
    if let Some(doc) = entry.payload {
        out.extend_from_slice(b",\"payload\":");
        out.extend_from_slice(doc.as_str().as_bytes());
    }
    for (name, n) in [
        (",\"prev_version\":", entry.prev_version),
        (",\"expire_at_ns\":", entry.expire_at_ns),
    ] {
        if let Some(n) = n {
            out.extend_from_slice(name.as_bytes());
            write_json_number_u64(out, n)?;
        }
    }
    out.push(b'}');
    Ok(())
}

/// Serialize a borrowed journal entry to JSON bytes appended to `out`.
pub fn encode_wal_entry_ref(
    entry: &JournalEntryRef<'_>,
    mode: WalEntryEncoding,
    out: &mut Vec<u8>,
) -> serde_json::Result<()> {
    match mode {
        WalEntryEncoding::Reference => encode_wal_entry_reference(entry, out),
        WalEntryEncoding::Specialized if wal_entry_specialized_eligible(entry) => {
            encode_wal_entry_specialized(entry, out)
        }
        WalEntryEncoding::Specialized => encode_wal_entry_reference(entry, out),
    }
}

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

/// Single writer for a partition directory.
///
/// Appending, writing buffered bytes to the file and syncing the file are
/// separate steps. Inspect [`Self::sync_stats`] when reporting progress.
/// Drop attempts a buffered write and discards errors. Call [`Self::sync`]
/// explicitly when the caller needs to observe a final flush failure.
pub struct JournalWriter {
    segment_version: u32,
    dir: PathBuf,
    generation: [u8; 16],
    partition: u32,
    segment_id: u32,
    segment_path: PathBuf,
    file: File,
    segment_bytes: u64,
    next_offset: u64,
    pending_bytes: u64,
    last_flush: Instant,
    group_commit_bytes: u64,
    seek_every: u32,
    records_in_segment: u32,
    max_segment_bytes: u64,
    sparse_index: Vec<(u64, u64)>,
    /// Hand threshold and rotation fsyncs to [`Self::take_idle_sync`] instead of running
    /// them inline under the caller's lock.
    background_sync: bool,
    sync_requested: bool,
    /// Rotated-out segments whose fsync is still owed, oldest first.
    retired: Vec<File>,
    /// Encoded records not yet written to `file` (deferred mode only).
    buffer: Vec<u8>,
    /// Offset of the last record in `buffer`, or last written from it.
    buffered_offset: u64,
    /// Highest offset written to `file`.
    written_offset: u64,
    /// Hold appended records in `buffer` until [`Self::write_buffered`] (or a sync,
    /// rotation, or [`DEFERRED_WRITE_BYTES`]) so a batch of entries costs one `write`.
    deferred: bool,
    /// Set when a buffered write failed: the file may end in a torn record and memory is
    /// ahead of it, so every later append fails until the partition is reopened.
    poisoned: Option<String>,
    /// Highest offset handed to a background sync job (`synced_offset` when none).
    submitted_offset: u64,
    /// Highest offset known to be on stable storage.
    synced_offset: u64,
    /// The background job in flight, if any: offsets through `.0`, first appended at `.1`.
    in_flight: Option<(u64, Instant)>,
    /// First append not yet handed to a sync job.
    pending_since: Option<Instant>,
    inline_syncs: u64,
    background_syncs: u64,
    sync_failures: u64,
    /// Hidden successor segment (`.log.part`), excluded from discovery until rotation.
    prepared_successor: Option<PreparedSegment>,
    /// Prepare the next segment's empty `.part` file on a worker thread when enabled.
    async_successor_prepare: bool,
    async_prepare: Option<AsyncPrepareHandle>,
    #[cfg(test)]
    prepare_delay: Duration,
    /// After ENOSPC (or equivalent) on prepare, stop retrying until rotation clears this.
    prepare_fail_closed: bool,
    rotation_stall: WalRotationStallStats,
    wal_entry_encoding: WalEntryEncoding,
    /// Bumped when synced or written watermarks may have changed; pair with acquire loads.
    progress_version: u64,
    /// Highest offset a strict durable receipt still needs synced (above [`Self::strict_sync_frontier`]).
    strict_demand_high: u64,
    /// Uncovered strict offsets above the synced/in-flight frontier.
    strict_demand_uncovered: u64,
    /// When the oldest uncovered strict demand was recorded.
    strict_demand_since: Option<Instant>,
    strict_sync_batch: u64,
    strict_sync_max_wait: Duration,
}

#[derive(Debug)]
struct PreparedSegment {
    id: u32,
    path: PathBuf,
    file: File,
}

struct AsyncPrepareHandle {
    next_id: u32,
    path: PathBuf,
    join: JoinHandle<std::io::Result<()>>,
}

/// Rotation-conditioned stall components, split by sync handoff mode.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalRotationStallStats {
    pub inline: RotationStallLaneStats,
    pub background: RotationStallLaneStats,
}

/// Counters for successor preparation on one sync handoff lane.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationStallLaneStats {
    pub prepare_attempts: u64,
    pub async_hits: u64,
    pub sync_fallbacks: u64,
    pub prepare_failures: u64,
}

/// A background fsync handed off by [`JournalWriter::take_idle_sync`]: sync `files` in
/// order, then report the result with [`JournalWriter::complete_sync`].
#[derive(Debug)]
pub struct SyncJob {
    pub files: Vec<File>,
    /// Every offset `<= through` is durable once the job succeeds.
    pub through: u64,
}

impl SyncJob {
    /// `fsync` every file in order, stopping at the first failure.
    pub fn run(&self) -> std::io::Result<()> {
        for f in &self.files {
            #[cfg(test)]
            crate::faults::hit("wal.job")?;
            f.sync_data()?;
        }
        Ok(())
    }
}

/// Write and sync watermarks captured under the journal writer lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalReceiptProgress {
    pub stats: WalSyncStats,
    pub version: u64,
}

/// One journal's write and sync progress.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalSyncStats {
    pub appended_through: u64,
    /// Handed to the operating system; survives a crash of the process, not of the machine.
    pub written_through: u64,
    pub submitted_through: u64,
    pub synced_through: u64,
    pub in_flight: bool,
    /// How long the oldest entry not yet on stable storage has waited.
    pub oldest_unsynced_ms: Option<u64>,
    /// Syncs run under the writer (no flusher, or the backstop was crossed).
    pub inline_syncs: u64,
    pub background_syncs: u64,
    pub sync_failures: u64,
    /// Why the journal refuses appends, when it does.
    pub fenced: Option<String>,
}

/// In deferred mode, buffered records are written once they reach this size.
pub const DEFERRED_WRITE_BYTES: usize = 256 * 1024;

/// With background sync, unsynced bytes beyond this many group-commit batches are
/// synced inline anyway (the flusher is missing or behind).
const BACKGROUND_SYNC_BACKSTOP: u64 = 4;
/// Group-commit batches of unsynced bytes after which a writer that can wait without
/// holding its topic should ([`JournalWriter::sync_behind`]), one batch short of the
/// backstop.
const SYNC_BEHIND_BATCHES: u64 = BACKGROUND_SYNC_BACKSTOP - 1;

impl JournalWriter {
    pub fn configure_group_commit(&mut self, bytes: u64) {
        if bytes > 0 {
            self.group_commit_bytes = bytes;
        }
    }

    /// Opt in when a flusher calls [`Self::take_idle_sync`] at least every flush interval.
    pub fn set_background_sync(&mut self, on: bool) {
        self.background_sync = on;
    }

    /// When enabled, empty successor `.part` files are created off the append critical path.
    pub fn set_async_successor_prepare(&mut self, on: bool) {
        self.async_successor_prepare = on;
    }

    pub fn rotation_stall_stats(&self) -> WalRotationStallStats {
        self.rotation_stall.clone()
    }

    #[cfg(test)]
    pub(crate) fn test_set_prepare_fail_closed(&mut self, on: bool) {
        self.prepare_fail_closed = on;
    }

    #[cfg(test)]
    pub(crate) fn test_set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes;
    }

    #[cfg(test)]
    pub(crate) fn test_retired_segment_count(&self) -> usize {
        self.retired.len()
    }

    /// Open the newest segment for append, repairing an incomplete tail.
    ///
    /// Supply the last recovered offset as `start_offset`. A new segment
    /// starts one offset later. An existing segment is scanned to establish
    /// its own append position. This call can truncate files, so exclude
    /// other writers and run the recovery scan first for diagnostics.
    pub fn open_or_create(
        dir: impl AsRef<Path>,
        generation: [u8; 16],
        partition: u32,
        start_offset: u64,
    ) -> Result<Self, JournalError> {
        Self::open_with_resume(dir, generation, partition, start_offset, None)
    }

    /// Like [`Self::open_or_create`], reusing a recovery-validated tail when it still
    /// matches the on-disk segment (full rescan on mismatch).
    pub fn open_with_resume(
        dir: impl AsRef<Path>,
        generation: [u8; 16],
        partition: u32,
        start_offset: u64,
        resume: Option<WalResume>,
    ) -> Result<Self, JournalError> {
        std::fs::create_dir_all(&dir)?;
        let dir = dir.as_ref().to_path_buf();
        remove_stale_segment_parts(&dir);
        // Reopen the newest segment: appending to an older one after rotation would
        // interleave offsets across segments and break ordered replay.
        let existing = sorted_segments(&dir)?;
        let segment_id = existing.last().and_then(|p| segment_id_of(p)).unwrap_or(0);
        let segment_path = dir.join(format!("segment-{segment_id:08}.log"));
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&segment_path)?;
        let mut len = file.metadata()?.len();
        if len > 0 && len <= 48 && !segment_header_valid(&mut file)? {
            // A rotation interrupted before its header reached the disk; the segment holds
            // no records yet.
            truncate(&segment_path, 0)?;
            len = 0;
        }
        let segment_version = if len == 0 && segment_id > 0 {
            let prior = dir.join(format!("segment-{:08}.log", segment_id - 1));
            if prior.is_file() {
                read_segment_version(&mut File::open(prior)?)?
            } else {
                FORMAT_VERSION
            }
        } else if len >= 48 {
            read_segment_version(&mut file)?
        } else {
            FORMAT_VERSION
        };
        let mut next_offset = start_offset + 1;
        if len == 0 {
            let hdr = SegmentHeader {
                magic: MAGIC_SEGMENT,
                format_version: segment_version,
                generation,
                partition,
                first_offset: start_offset + 1,
                created_ns: 0,
                header_crc: 0,
            };
            file.write_all(&hdr.encode())?;
            file.sync_all()?;
        } else if resume.as_ref().is_some_and(|r| {
            r.generation == generation
                && r.last_offset == start_offset
                && r.segment_path == segment_path
                && r.valid_end == len
        }) {
            next_offset = start_offset.saturating_add(1);
        } else {
            next_offset = scan_segment_last_offset(&mut file, &segment_path)? + 1;
        }
        // Replay sees the OS page cache after process loss. With no
        // persisted sync frontier, even sealed segments can still belong
        // to a background job that never ran. Establish the watermark
        // before accepting strict retries, one file handle at a time.
        for path in existing {
            if path != segment_path && segment_id_of(&path).is_some() {
                let sealed = OpenOptions::new().write(true).open(path)?;
                #[cfg(test)]
                crate::faults::hit("recovery.sealed")?;
                sealed.sync_all()?;
            }
        }
        if len != 0 {
            Self::fsync_file(&file)?;
        }
        // A prior open or rollover may have failed after creating the
        // name. Retry the directory barrier even for an existing segment.
        crate::checkpoint::sync_dir(&dir)?;
        let segment_bytes = file.metadata()?.len();
        Ok(Self {
            dir,
            generation,
            partition,
            segment_id,
            segment_path,
            file,
            segment_version,
            segment_bytes,
            next_offset,
            pending_bytes: 0,
            last_flush: Instant::now(),
            group_commit_bytes: DEFAULT_GROUP_COMMIT_BYTES,
            seek_every: DEFAULT_SEEK_EVERY,
            records_in_segment: 0,
            max_segment_bytes: 8 * 1024 * 1024,
            sparse_index: Vec::new(),
            background_sync: false,
            sync_requested: false,
            retired: Vec::new(),
            buffer: Vec::new(),
            buffered_offset: next_offset - 1,
            written_offset: next_offset - 1,
            deferred: false,
            poisoned: None,
            submitted_offset: next_offset - 1,
            synced_offset: next_offset - 1,
            in_flight: None,
            pending_since: None,
            inline_syncs: 0,
            background_syncs: 0,
            sync_failures: 0,
            prepared_successor: None,
            async_successor_prepare: true,
            async_prepare: None,
            #[cfg(test)]
            prepare_delay: Duration::ZERO,
            prepare_fail_closed: false,
            rotation_stall: WalRotationStallStats::default(),
            progress_version: 1,
            wal_entry_encoding: wal_entry_encoding_from_env(),
            strict_demand_high: 0,
            strict_demand_uncovered: 0,
            strict_demand_since: None,
            strict_sync_batch: strict_sync_batch_from_env(),
            strict_sync_max_wait: strict_sync_max_wait_from_env(),
        })
    }

    fn strict_sync_frontier(&self) -> u64 {
        match self.in_flight {
            Some((through, _)) => self.synced_offset.max(through),
            None => self.synced_offset,
        }
    }

    /// Record strict durable demand through `max_offset` for `count` journal entries.
    /// Returns whether the lane should wake the background flusher immediately.
    pub fn note_strict_demand(&mut self, max_offset: u64, count: u64) -> bool {
        if !self.background_sync || count == 0 || max_offset == 0 {
            return false;
        }
        let frontier = self.strict_sync_frontier();
        if max_offset <= frontier {
            return false;
        }
        self.strict_demand_high = self.strict_demand_high.max(max_offset);
        self.strict_demand_uncovered = self.strict_demand_uncovered.saturating_add(count.max(1));
        self.strict_demand_since.get_or_insert_with(Instant::now);
        if self.in_flight.is_some() {
            return false;
        }
        let batch = self.strict_sync_batch;
        let max_wait = self.strict_sync_max_wait;
        let due = self.strict_demand_uncovered >= batch
            || self
                .strict_demand_since
                .is_some_and(|t| t.elapsed() >= max_wait);
        if due {
            self.sync_requested = true;
        }
        due
    }

    fn reconcile_strict_demand(&mut self) {
        let frontier = self.strict_sync_frontier();
        if self.strict_demand_high <= frontier {
            self.strict_demand_high = 0;
            self.strict_demand_uncovered = 0;
            self.strict_demand_since = None;
        }
    }

    /// Select reference (Serde) or specialized header encoding for [`Self::append_borrowed_entry`].
    pub fn set_wal_entry_encoding(&mut self, mode: WalEntryEncoding) {
        self.wal_entry_encoding = mode;
    }

    /// Append a borrowed entry using [`encode_wal_entry_ref`] and this writer's encoding mode.
    pub fn append_borrowed_entry(
        &mut self,
        entry: &JournalEntryRef<'_>,
    ) -> Result<(), JournalError> {
        let offset = entry.head.offset;
        let mode = self.wal_entry_encoding;
        self.append_with(offset, |out| encode_wal_entry_ref(entry, mode, out))
    }

    fn bump_progress(&mut self) {
        self.progress_version = self.progress_version.wrapping_add(1);
    }

    /// Token only. Reading this does not prove any receipt level.
    pub(crate) fn receipt_progress_version(&self) -> u64 {
        self.progress_version
    }

    /// Coherent WAL watermarks for receipt classification while the writer is held.
    pub fn receipt_progress_snapshot(&self) -> WalReceiptProgress {
        WalReceiptProgress {
            stats: self.sync_stats(),
            version: self.progress_version,
        }
    }

    /// Deferred mode holds appended records in memory until [`Self::write_buffered`] (or a
    /// sync, rotation, or [`DEFERRED_WRITE_BYTES`]) so a batch of entries costs one
    /// `write`. Turning it off writes anything buffered.
    pub fn set_deferred_writes(&mut self, on: bool) -> Result<(), JournalError> {
        self.deferred = on;
        if !on {
            self.write_buffered()?;
        }
        Ok(())
    }

    /// Submit all buffered records to the file without requesting a sync.
    /// A failed write may have transferred a prefix. The writer fences itself
    /// because retrying the whole buffer could repeat bytes inside a record.
    pub fn write_buffered(&mut self) -> Result<(), JournalError> {
        if let Some(why) = &self.poisoned {
            return Err(JournalError::Other(format!("journal poisoned: {why}")));
        }
        if self.buffer.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        let result = crate::faults::write("wal.write", &mut self.file, &self.buffer);
        #[cfg(not(test))]
        let result = self.file.write_all(&self.buffer);
        self.buffer.clear();
        if let Err(e) = result {
            self.poisoned = Some(e.to_string());
            return Err(e.into());
        }
        self.written_offset = self.buffered_offset;
        self.bump_progress();
        Ok(())
    }

    /// Bytes appended but not yet written to the segment file.
    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    /// Append an entry at its caller-assigned offset. In deferred mode a
    /// successful append can leave the entire record in memory. Use
    /// [`Self::write_buffered`] before another reader needs to see it.
    pub fn append_entry(&mut self, entry: &JournalEntry) -> Result<(), JournalError> {
        self.append_with(entry.offset, |out| serde_json::to_writer(out, entry))
    }

    /// Append exactly one physical record for a prepared owner transaction.
    /// This path is synchronous and cannot run alongside a background fsync.
    pub(crate) fn append_transaction(
        &mut self,
        entries: &[JournalEntry],
    ) -> Result<(), JournalError> {
        if self.in_flight.is_some() || self.poisoned.is_some() {
            return Err(JournalError::Other("transaction writer unavailable".into()));
        }
        let payload = crate::transaction::encode(entries)?;
        if entries[0].offset != self.next_offset {
            return Err(JournalError::Other("transaction offset gap".into()));
        }
        let end = entries.last().unwrap().offset;
        let mut install = || -> Result<(), JournalError> {
            if self.segment_version != crate::format::TRANSACTION_VERSION {
                self.segment_version = crate::format::TRANSACTION_VERSION;
                self.rotate_segment()?;
                self.file.sync_all()?;
            }
            self.append_with(end, |out| {
                out.extend_from_slice(&payload);
                Ok(())
            })?;
            self.sync()
        };
        if let Err(error) = install() {
            self.fence(error.to_string());
            return Err(error);
        }
        Ok(())
    }

    /// Append the [`JournalEntry`] encoding that `encode` writes.
    pub(crate) fn append_with(
        &mut self,
        offset: u64,
        encode: impl FnOnce(&mut Vec<u8>) -> serde_json::Result<()>,
    ) -> Result<(), JournalError> {
        if let Some(why) = &self.poisoned {
            return Err(JournalError::Other(format!("journal poisoned: {why}")));
        }
        check(FailPoint::BeforeAppend)?;
        // Reserve the length in place. A failed encoder can roll back to
        // this boundary without discarding earlier records in the batch.
        let start = self.buffer.len();
        self.buffer.extend_from_slice(&[0u8; 4]);
        if let Err(e) = encode(&mut self.buffer) {
            self.buffer.truncate(start);
            return Err(JournalError::Other(e.to_string()));
        }
        let len = self.buffer.len() - start - 4;
        let crc = crate::format::crc32c(&self.buffer[start + 4..]);
        self.buffer[start..start + 4].copy_from_slice(&(len as u32).to_le_bytes());
        self.buffer.extend_from_slice(&crc.to_le_bytes());
        let frame_len = (self.buffer.len() - start) as u64;
        self.buffered_offset = offset;
        #[cfg(feature = "strict-crash-tests")]
        if offset == 1 {
            crate::failpoint::crash_boundary(&self.dir, "buffered");
        }
        #[cfg(feature = "route-counters")]
        crate::routes::DEFERRED_WAL
            .record(self.deferred && self.buffer.len() < DEFERRED_WRITE_BYTES);
        if !self.deferred || self.buffer.len() >= DEFERRED_WRITE_BYTES {
            self.write_buffered()?;
        }
        self.segment_bytes += frame_len;
        self.pending_bytes += frame_len;
        self.pending_since.get_or_insert_with(Instant::now);
        self.records_in_segment += 1;
        if self.records_in_segment % self.seek_every == 0 {
            self.sparse_index.push((offset, self.segment_bytes));
        }
        check(FailPoint::AfterAppend)?;
        if self.pending_bytes >= self.group_commit_bytes {
            self.next_offset = offset + 1;
            if self.background_sync && !self.unsynced_batches(BACKGROUND_SYNC_BACKSTOP) {
                self.sync_requested = true;
            } else if self.in_flight.is_some() {
                // Inline backstop must not overtake a background job holding retired segments.
                self.sync_requested = true;
            } else {
                self.inline_syncs += 1;
                self.sync()?;
            }
        }
        self.next_offset = offset + 1;
        self.maybe_prepare_successor()?;
        if self.segment_bytes >= self.max_segment_bytes {
            self.rotate_segment()?;
        }
        Ok(())
    }

    /// Drain buffered bytes and sync retired segments before the active file.
    /// Return an error on the first failure so the owner can stop publishing.
    pub fn sync(&mut self) -> Result<(), JournalError> {
        self.write_buffered()?;
        if self.in_flight.is_some() {
            return Err(JournalError::Other(
                "inline wal sync blocked while background job is in flight".into(),
            ));
        }
        check(FailPoint::BeforeSync)?;
        let through = self.appended_through();
        let mut retired = std::mem::take(&mut self.retired);
        if let Err(e) = Self::fsync_retired_then_active(&retired, &self.file) {
            self.retired = retired;
            self.record_inline_sync_failure(&e, through);
            return Err(e.into());
        }
        retired.clear();
        self.pending_bytes = 0;
        self.sync_requested = false;
        self.last_flush = Instant::now();
        self.pending_since = None;
        self.synced_offset = through;
        self.submitted_offset = self.submitted_offset.max(self.synced_offset);
        self.bump_progress();
        check(FailPoint::AfterSync)?;
        Ok(())
    }

    fn fsync_file(file: &File) -> std::io::Result<()> {
        #[cfg(test)]
        crate::faults::hit("wal.sync")?;
        file.sync_all()
    }

    fn fsync_retired_then_active(retired: &[File], active: &File) -> std::io::Result<()> {
        for old in retired {
            Self::fsync_file(old)?;
        }
        Self::fsync_file(active)
    }

    fn try_clone_active_file(&self) -> Result<File, JournalError> {
        #[cfg(test)]
        crate::faults::hit("wal.clone")?;
        self.file.try_clone().map_err(JournalError::from)
    }

    fn record_inline_sync_failure(&mut self, e: &std::io::Error, through: u64) {
        self.sync_failures += 1;
        self.poisoned
            .get_or_insert_with(|| format!("wal fsync through {through} failed: {e}"));
    }

    fn unsynced_batches(&self, n: u64) -> bool {
        self.pending_bytes >= self.group_commit_bytes.saturating_mul(n)
    }

    /// A group-commit batch filled or a segment rotated since the last sync job.
    pub fn sync_requested(&self) -> bool {
        self.sync_requested
    }

    /// Anything appended or rotated is not yet known to be on stable storage.
    pub fn owes_sync(&self) -> bool {
        self.in_flight.is_some()
            || !self.retired.is_empty()
            || self.appended_through() > self.synced_offset
    }

    /// True when [`Self::take_idle_sync`] could hand out a job (without claiming one).
    pub fn idle_sync_due(&self, max_wait: Duration) -> bool {
        if self.in_flight.is_some() || self.poisoned.is_some() {
            return false;
        }
        let strict_wait = self.strict_sync_max_wait;
        let strict_due = self.strict_demand_uncovered > 0
            && (self.strict_demand_uncovered >= self.strict_sync_batch
                || self
                    .strict_demand_since
                    .is_some_and(|t| t.elapsed() >= strict_wait));
        let due = self.sync_requested
            || !self.retired.is_empty()
            || self.last_flush.elapsed() >= max_wait
            || strict_due;
        let owed = self.appended_through() > self.synced_offset || !self.retired.is_empty();
        due && owed
    }

    /// Unsynced bytes are close to where the next append syncs inline. Clears when the
    /// flusher takes the next job; never set once the journal is fenced.
    pub fn sync_behind(&self) -> bool {
        self.background_sync
            && self.poisoned.is_none()
            && self.unsynced_batches(SYNC_BEHIND_BATCHES)
    }

    fn appended_through(&self) -> u64 {
        self.next_offset.saturating_sub(1)
    }

    /// Settle the job [`Self::take_idle_sync`] handed out. A failed fsync fences the
    /// journal: the kernel may have dropped the dirty pages, so nothing after
    /// `synced_through` can be trusted and every later append fails until the partition
    /// is reopened (and recovers from what is on disk).
    pub fn complete_sync(&mut self, through: u64, result: std::io::Result<()>) {
        if self.in_flight.is_some_and(|(t, _)| t == through) {
            self.in_flight = None;
        }
        match result {
            Ok(()) => {
                self.background_syncs += 1;
                // An inline sync can overtake a queued background job.
                // A late completion must never move the durable offset back.
                self.synced_offset = self.synced_offset.max(through);
                self.reconcile_strict_demand();
                self.bump_progress();
            }
            Err(e) => {
                self.sync_failures += 1;
                self.poisoned
                    .get_or_insert_with(|| format!("wal fsync through {through} failed: {e}"));
            }
        }
    }

    /// Fence the journal so every later append fails (see [`Self::complete_sync`]).
    pub fn fence(&mut self, why: String) {
        self.poisoned.get_or_insert(why);
    }

    pub fn sync_stats(&self) -> WalSyncStats {
        let oldest = match self.in_flight {
            Some((_, at)) => Some(at),
            None => self.pending_since,
        };
        let oldest = oldest.filter(|_| self.synced_offset < self.appended_through());
        WalSyncStats {
            appended_through: self.appended_through(),
            written_through: self.written_offset,
            submitted_through: self.submitted_offset,
            synced_through: self.synced_offset,
            in_flight: self.in_flight.is_some(),
            oldest_unsynced_ms: oldest.map(|t| t.elapsed().as_millis() as u64),
            inline_syncs: self.inline_syncs,
            background_syncs: self.background_syncs,
            sync_failures: self.sync_failures,
            fenced: self.poisoned.clone(),
        }
    }

    /// Claim the pending bytes for a [`SyncJob`] the caller runs after releasing the
    /// writer, so publishers are not blocked behind the disk. Due when `max_wait` has
    /// passed since the last flush, a group-commit batch filled, or a segment rotated.
    /// `None` when nothing is owed or a job is still in flight (one job per journal keeps
    /// its syncs in order); while one is in flight, unsynced bytes keep counting toward
    /// the inline backstop.
    pub fn take_idle_sync(&mut self, max_wait: Duration) -> Result<Option<SyncJob>, JournalError> {
        if let Some(why) = &self.poisoned {
            return Err(JournalError::Other(format!("journal poisoned: {why}")));
        }
        if self.in_flight.is_some() {
            return Ok(None);
        }
        self.write_buffered()?;
        let strict_wait = self.strict_sync_max_wait;
        let strict_due = self.strict_demand_uncovered > 0
            && (self.strict_demand_uncovered >= self.strict_sync_batch
                || self
                    .strict_demand_since
                    .is_some_and(|t| t.elapsed() >= strict_wait));
        let due = self.sync_requested
            || !self.retired.is_empty()
            || self.last_flush.elapsed() >= max_wait
            || strict_due;
        let owed = self.appended_through() > self.synced_offset || !self.retired.is_empty();
        if !due || !owed {
            return Ok(None);
        }
        let active = self.try_clone_active_file()?;
        let mut files = std::mem::take(&mut self.retired);
        files.push(active);
        let through = self.appended_through();
        self.in_flight = Some((through, self.pending_since.unwrap_or_else(Instant::now)));
        self.pending_since = None;
        self.submitted_offset = through;
        self.pending_bytes = 0;
        self.sync_requested = false;
        self.last_flush = Instant::now();
        self.bump_progress();
        Ok(Some(SyncJob { files, through }))
    }

    pub fn maybe_sync_idle(&mut self, max_wait: Duration) -> Result<(), JournalError> {
        if self.pending_bytes > 0 && self.last_flush.elapsed() >= max_wait {
            self.inline_syncs += 1;
            self.sync()?;
        }
        Ok(())
    }

    fn rotation_lane_mut(&mut self) -> &mut RotationStallLaneStats {
        if self.background_sync {
            &mut self.rotation_stall.background
        } else {
            &mut self.rotation_stall.inline
        }
    }

    fn poll_async_prepare(&mut self) {
        let Some(handle) = self.async_prepare.take() else {
            return;
        };
        if !handle.join.is_finished() {
            self.async_prepare = Some(handle);
            return;
        }
        match handle.join.join() {
            Ok(Ok(())) => {
                self.async_prepare = None;
                if self.prepared_successor.is_none() {
                    if successor_log_path_from_part(&handle.path).is_some_and(|p| p.is_file()) {
                        cleanup_unused_successor_part(&handle.path);
                    } else {
                        match OpenOptions::new().write(true).open(&handle.path) {
                            Ok(file) => {
                                self.prepared_successor = Some(PreparedSegment {
                                    id: handle.next_id,
                                    path: handle.path,
                                    file,
                                });
                            }
                            Err(e) => self.record_prepare_failure(&e),
                        }
                    }
                }
            }
            Ok(Err(e)) => self.record_prepare_failure(&e),
            Err(_) => self.record_prepare_failure(&std::io::Error::other(
                "successor prepare worker panicked",
            )),
        }
    }

    fn record_prepare_failure(&mut self, err: &std::io::Error) {
        self.rotation_lane_mut().prepare_failures += 1;
        if err.kind() == std::io::ErrorKind::StorageFull {
            self.prepare_fail_closed = true;
        }
    }

    fn kick_async_prepare(&mut self, next_id: u32) {
        if self.async_prepare.is_some() || self.prepared_successor.is_some() {
            return;
        }
        let path = self.dir.join(format!("segment-{next_id:08}.log.part"));
        if path.is_file() {
            return;
        }
        self.rotation_lane_mut().prepare_attempts += 1;
        let path_worker = path.clone();
        #[cfg(test)]
        let delay = self.prepare_delay;
        let join = std::thread::spawn(move || {
            #[cfg(test)]
            if !delay.is_zero() {
                std::thread::sleep(delay);
            }
            run_async_successor_prepare(path_worker)
        });
        self.async_prepare = Some(AsyncPrepareHandle {
            next_id,
            path,
            join,
        });
    }

    fn prepare_successor_sync(&mut self) -> Result<(), JournalError> {
        if self.prepared_successor.is_some() {
            return Ok(());
        }
        let next_id = self.segment_id + 1;
        let path = self.dir.join(format!("segment-{next_id:08}.log.part"));
        self.rotation_lane_mut().prepare_attempts += 1;
        let file = match OpenOptions::new().create_new(true).write(true).open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Ok(());
            }
            Err(e) => {
                self.record_prepare_failure(&e);
                return Ok(());
            }
        };
        self.prepared_successor = Some(PreparedSegment {
            id: next_id,
            path,
            file,
        });
        Ok(())
    }

    fn maybe_prepare_successor(&mut self) -> Result<(), JournalError> {
        self.poll_async_prepare();
        if self.prepared_successor.is_some() {
            return Ok(());
        }
        if self.prepare_fail_closed {
            return Ok(());
        }
        let threshold = self.max_segment_bytes.saturating_mul(9) / 10;
        if self.segment_bytes < threshold.max(1) {
            return Ok(());
        }
        let next_id = self.segment_id + 1;
        if self.async_successor_prepare {
            self.kick_async_prepare(next_id);
            return Ok(());
        }
        self.prepare_successor_sync()
    }

    fn open_rotated_segment(&mut self) -> Result<File, JournalError> {
        self.poll_async_prepare();
        let used_async = self
            .prepared_successor
            .as_ref()
            .is_some_and(|p| p.id == self.segment_id);
        let next = match self.prepared_successor.take() {
            Some(prepared) if prepared.id == self.segment_id => {
                let PreparedSegment { path, file, .. } = prepared;
                drop(file);
                if path != self.segment_path {
                    std::fs::rename(&path, &self.segment_path)?;
                }
                OpenOptions::new().append(true).open(&self.segment_path)?
            }
            Some(prepared) => {
                self.prepared_successor = Some(prepared);
                self.rotation_lane_mut().sync_fallbacks += 1;
                self.create_segment_file()?
            }
            None => {
                self.rotation_lane_mut().sync_fallbacks += 1;
                self.create_segment_file()?
            }
        };
        if used_async && self.async_successor_prepare {
            self.rotation_lane_mut().async_hits += 1;
        }
        Ok(next)
    }

    fn create_segment_file(&self) -> Result<File, JournalError> {
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&self.segment_path)
        {
            Ok(f) => Ok(f),
            Err(e) if self.prepare_fail_closed || e.kind() == std::io::ErrorKind::StorageFull => {
                Err(JournalError::NoSpace)
            }
            Err(e) => Err(e.into()),
        }
    }

    fn rotate_segment(&mut self) -> Result<(), JournalError> {
        self.write_buffered()?;
        check(FailPoint::BeforeSegmentRotate)?;
        if !self.background_sync {
            self.sync()?;
        }
        self.segment_id += 1;
        self.segment_path = self.dir.join(format!("segment-{:08}.log", self.segment_id));
        // Once the name advances, even a partial header or a failed
        // directory barrier requires recovery before another append.
        let next = self
            .open_rotated_segment()
            .inspect_err(|e| self.fence(e.to_string()))?;
        // Rotation only changes the destination of future appends. In
        // background mode the next sync still owes the old segment's bytes.
        let old = std::mem::replace(&mut self.file, next);
        self.prepare_fail_closed = false;
        if let Some(handle) = self.async_prepare.take() {
            if handle.next_id == self.segment_id + 1 {
                self.async_prepare = Some(handle);
            } else {
                release_async_prepare(handle);
            }
        }
        self.poll_async_prepare();
        if self.background_sync {
            self.retired.push(old);
            self.sync_requested = true;
        }
        let hdr = SegmentHeader {
            magic: MAGIC_SEGMENT,
            format_version: self.segment_version,
            generation: self.generation,
            partition: self.partition,
            first_offset: self.next_offset,
            created_ns: 0,
            header_crc: 0,
        };
        let header = hdr.encode();
        self.file
            .write_all(&header)
            .and_then(|()| crate::checkpoint::sync_dir(&self.dir))
            .inspect_err(|e| self.fence(e.to_string()))?;
        self.segment_bytes = header.len() as u64;
        self.records_in_segment = 0;
        self.sparse_index.clear();
        self.prepared_successor = None;
        check(FailPoint::AfterSegmentRotate)?;
        Ok(())
    }

    pub fn set_max_segment_bytes(&mut self, bytes: u64) {
        self.max_segment_bytes = bytes.max(1);
    }

    /// Delete sealed segments whose entries all have offsets `<= floor`, oldest first.
    /// The active segment is never deleted. Returns how many were removed.
    pub fn compact_through(&mut self, floor: u64) -> Result<usize, JournalError> {
        if let Some(why) = &self.poisoned {
            return Err(JournalError::Other(format!("journal poisoned: {why}")));
        }
        let segments = segment_heads(&self.dir)?;
        let deletable = segments
            .windows(2)
            .any(|p| p[0].0 != self.segment_path && p[1].1 <= floor);
        if deletable && !self.retired.is_empty() {
            // Retired segments are still open for their owed fsync; Windows refuses to
            // delete an open file, so settle and close them first.
            // Draining before the barrier would drop all remaining handles
            // on the first error and let a later sync skip those segments.
            if let Err(error) = self.retired.iter().try_for_each(Self::fsync_file) {
                self.record_inline_sync_failure(&error, self.appended_through());
                return Err(error.into());
            }
            self.retired.clear();
        }
        Ok(remove_sealed_prefix(&segments, &self.segment_path, floor))
    }

    /// The segment new entries are appended to.
    pub fn active_segment_path(&self) -> &Path {
        &self.segment_path
    }

    pub(crate) fn require_transaction_reader(&mut self) {
        self.segment_version = crate::format::TRANSACTION_VERSION;
    }

    /// Start a fresh segment whose first entry is `start + 1` and delete every older one
    /// (installing a snapshot received from a replication primary).
    pub fn restart_at(&mut self, start: u64) -> Result<(), JournalError> {
        self.sync()?;
        self.next_offset = start + 1;
        self.buffered_offset = start;
        self.written_offset = start;
        self.rotate_segment()?;
        self.sync()?;
        for path in sorted_segments(&self.dir)? {
            if path != self.segment_path {
                std::fs::remove_file(&path)?;
            }
        }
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

fn read_segment_version(file: &mut File) -> Result<u32, JournalError> {
    Ok(read_segment_header(file)?.format_version)
}
fn read_segment_header(file: &mut File) -> Result<SegmentHeader, JournalError> {
    file.seek(SeekFrom::Start(0))?;
    let mut header = [0; 48];
    file.read_exact(&mut header)?;
    Ok(SegmentHeader::decode(&header)?)
}

fn segment_header_valid(file: &mut File) -> Result<bool, JournalError> {
    let mut header = [0u8; 48];
    file.seek(SeekFrom::Start(0))?;
    let ok = file.read_exact(&mut header).is_ok() && SegmentHeader::decode(&header).is_ok();
    Ok(ok)
}

/// Whether a bad record at `off` is the torn end of the segment rather than interior
/// damage: it is the last frame, or only zeros follow (a size extended before its data
/// blocks reached the disk).
fn is_torn_tail(buf: &[u8], off: usize, frame_end: usize) -> bool {
    frame_end >= buf.len() || buf[off..].iter().all(|b| *b == 0)
}

/// Cut `path` to `len` bytes and sync it. Uses its own write handle: on Windows an
/// append-mode handle has no `FILE_WRITE_DATA` access, so `set_len` on it is denied.
fn truncate(path: &Path, len: u64) -> Result<(), JournalError> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.sync_all()?;
    Ok(())
}

fn scan_segment_last_offset(file: &mut File, path: &Path) -> Result<u64, JournalError> {
    let header = read_segment_header(file)?;
    let version = header.format_version;
    let mut last = header.first_offset.saturating_sub(1);
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    let mut off = 0usize;
    let mut torn = false;
    while off < buf.len() {
        if off + 8 > buf.len() {
            torn = true;
            break;
        }
        let len = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
        if off + 4 + len + 4 > buf.len() {
            torn = true;
            break;
        }
        let end = off + 4 + len + 4;
        let offset = match unwrap_record(&buf[off..end]) {
            Ok(payload) if payload.starts_with(crate::transaction::TAG) => {
                if version != crate::format::TRANSACTION_VERSION {
                    return Err(FormatError::Version.into());
                }
                let records = crate::transaction::members(payload)?;
                Some(
                    decode_entry_text(records.last().unwrap())
                        .ok_or(FormatError::Truncated)?
                        .0
                        .offset,
                )
            }
            Ok(payload) => peek_offset(payload).or_else(|| {
                serde_json::from_slice::<JournalEntry>(payload)
                    .ok()
                    .map(|e| e.offset)
            }),
            Err(FormatError::Checksum)
                if version == FORMAT_VERSION && is_torn_tail(&buf, off, end) =>
            {
                None
            }
            Err(e) => return Err(e.into()),
        };
        match offset {
            Some(o) => last = o,
            // Replay stops at the first record it cannot decode, so anything appended
            // behind one would be invisible after the next restart.
            None if is_torn_tail(&buf, off, end) => {
                torn = true;
                break;
            }
            None => {
                return Err(JournalError::Other(format!(
                    "undecodable record at byte {} followed by more data",
                    48 + off
                )))
            }
        }
        off = end;
    }
    if torn {
        // Drop a torn tail so records appended after recovery stay readable.
        truncate(path, 48 + off as u64)?;
    }
    Ok(last)
}

impl Drop for JournalWriter {
    fn drop(&mut self) {
        let _ = self.write_buffered();
        if let Some(handle) = self.async_prepare.take() {
            release_async_prepare(handle);
        }
    }
}

/// Apply a recorded state transition if the store can prepare it. Rejected
/// and no-op records leave the store's committed offset unchanged.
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

/// Replay records strictly after the cut represented by `store`.
///
/// A successful scan can still report a missing range or checksum failure
/// in [`ReplayStats`]. The store is mutated during the scan and can contain
/// entries from later segments after a gap. Inspect the report before
/// making the reconstructed state visible.
pub fn replay_dir(
    dir: &Path,
    store: &mut OwnerStore,
    min_offset_exclusive: u64,
) -> Result<ReplayStats, JournalError> {
    replay_dir_visit(dir, store, min_offset_exclusive, |_, _| {}).map(|o| o.stats)
}

/// [`replay_dir`], also handing each replayed entry to `visit` after it is applied, with
/// its payload as the journaled JSON text (the entry's own `payload` is left `None`).
///
/// Check the frame checksum before using the offset to skip a record
/// covered by a checkpoint. The visitor also sees no-op records, so check
/// [`JournalEntry::outcome`] before treating a record as a new revision.
/// Validated append position on the active segment after recovery replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalResume {
    pub generation: [u8; 16],
    pub segment_id: u32,
    pub segment_path: PathBuf,
    /// File byte offset after the last valid frame (exclusive end of prefix).
    pub valid_end: u64,
    pub last_offset: u64,
}

/// Byte position in the WAL for resuming a bounded scan (for example shadow checkpoints).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalScanCursor {
    pub segment: PathBuf,
    pub byte_pos: u64,
    pub last_offset: u64,
    /// Generation stamped on the segment header when the cursor was written.
    pub generation: [u8; 16],
}

fn segment_generation_at(path: &Path) -> Option<[u8; 16]> {
    let mut file = File::open(path).ok()?;
    let mut buf = [0u8; 48];
    file.read_exact(&mut buf).ok()?;
    SegmentHeader::decode(&buf).ok().map(|h| h.generation)
}

fn wal_scan_cursor_valid(dir: &Path, cur: &WalScanCursor, after: u64) -> bool {
    cur.last_offset == after
        && cur.segment.is_file()
        && cur.byte_pos >= 48
        && (cur.generation == [0; 16]
            || segment_generation_at(&cur.segment).is_some_and(|g| g == cur.generation))
        && segment_heads(dir)
            .ok()
            .is_some_and(|heads| heads.iter().any(|(p, _)| p == &cur.segment))
}

/// Replay observations plus a reusable journal tail when recovery completes cleanly.
#[derive(Debug, Clone)]
pub struct ReplayOutcome {
    pub stats: ReplayStats,
    pub resume: Option<WalResume>,
}

pub fn replay_dir_visit(
    dir: &Path,
    store: &mut OwnerStore,
    min_offset_exclusive: u64,
    mut visit: impl FnMut(&JournalEntry, Option<&str>),
) -> Result<ReplayOutcome, JournalError> {
    let mut stats = ReplayStats::default();
    let mut reached = min_offset_exclusive;
    let mut rest = Vec::new();
    let segments = sorted_segments(dir)?;
    let mut resume = None;
    for (idx, path) in segments.iter().enumerate() {
        let mut file = File::open(path)?;
        let mut header_buf = [0u8; 48];
        if file.read_exact(&mut header_buf).is_err() {
            continue;
        }
        rest.clear();
        file.read_to_end(&mut rest)?;
        let hdr = match SegmentHeader::decode(&header_buf) {
            Ok(h) => h,
            Err(e) => {
                if rest.is_empty() {
                    continue;
                }
                return Err(e.into());
            }
        };
        let mut off = 0usize;
        while off + 8 <= rest.len() {
            let len = u32::from_le_bytes(rest[off..off + 4].try_into().unwrap()) as usize;
            if off + 4 + len + 4 > rest.len() {
                stats.torn_tail = true;
                break;
            }
            let frame = &rest[off..off + 4 + len + 4];
            match unwrap_record(frame) {
                Ok(payload) if payload.starts_with(crate::transaction::TAG) => {
                    if hdr.format_version != crate::format::TRANSACTION_VERSION {
                        return Err(FormatError::Version.into());
                    }
                    let entries = crate::transaction::members(payload)?
                        .into_iter()
                        .map(|body| decode_entry_text(body).ok_or(FormatError::Truncated))
                        .collect::<Result<Vec<_>, _>>()?;
                    let first = entries[0].0.offset;
                    let last = entries.last().unwrap().0.offset;
                    if last > min_offset_exclusive {
                        if reached.checked_add(1) != Some(first)
                            || store.committed_offset() != reached
                        {
                            return Err(JournalError::Other(
                                "transaction cut is discontinuous".into(),
                            ));
                        }
                        let mut prepared = Vec::with_capacity(entries.len());
                        for (entry, _) in &entries {
                            let decision = store
                                .try_prepare(&entry.mutation)
                                .ok()
                                .flatten()
                                .ok_or_else(|| {
                                    JournalError::Other("invalid transaction decision".into())
                                })?;
                            prepared.push(decision);
                        }
                        for ((entry, _), decision) in entries.iter().zip(prepared) {
                            store.apply_prepared(entry.offset, decision);
                        }
                        for (entry, doc) in &entries {
                            visit(entry, *doc);
                        }
                        reached = last;
                        stats.entries += entries.len() as u64;
                        stats.last_offset = last;
                    }
                }
                Ok(payload) if peek_offset(payload).is_some_and(|o| o <= min_offset_exclusive) => {}
                Ok(payload) => match serde_json::from_slice::<JournalEntryRaw>(payload) {
                    Ok(raw) => {
                        let (entry, doc) = raw.split();
                        if entry.offset <= min_offset_exclusive {
                            off += 4 + len + 4;
                            continue;
                        }
                        if entry.offset > reached + 1 {
                            stats.missing_after.get_or_insert(reached);
                        }
                        reached = reached.max(entry.offset);
                        apply_entry_to_store(store, &entry);
                        visit(&entry, doc);
                        stats.entries += 1;
                        stats.last_offset = entry.offset;
                    }
                    Err(_) => {
                        stats.torn_tail = true;
                        break;
                    }
                },
                Err(FormatError::Checksum)
                    if hdr.format_version == crate::format::TRANSACTION_VERSION =>
                {
                    return Err(FormatError::Checksum.into())
                }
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
        if hdr.format_version == crate::format::TRANSACTION_VERSION
            && idx + 1 < segments.len()
            && off != rest.len()
        {
            return Err(FormatError::Truncated.into());
        }
        if idx + 1 == segments.len() && !stats.quarantined && stats.missing_after.is_none() {
            resume = Some(WalResume {
                generation: hdr.generation,
                segment_id: segment_id_of(path).unwrap_or(0),
                segment_path: path.clone(),
                valid_end: 48 + off as u64,
                last_offset: stats.last_offset.max(min_offset_exclusive),
            });
        }
    }
    Ok(ReplayOutcome { stats, resume })
}

fn successor_log_path_from_part(part: &Path) -> Option<PathBuf> {
    let name = part.file_name()?.to_str()?;
    let log_name = name.strip_suffix(".part")?;
    Some(part.with_file_name(log_name))
}

/// Drop a hidden `.part` sibling when the live `.log` segment already exists.
fn cleanup_unused_successor_part(part: &Path) {
    let Some(log_path) = successor_log_path_from_part(part) else {
        return;
    };
    if log_path.is_file() && part.is_file() {
        let _ = std::fs::remove_file(part);
    }
}

fn run_async_successor_prepare(path_worker: PathBuf) -> std::io::Result<()> {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path_worker)
        .map(drop)?;
    cleanup_unused_successor_part(&path_worker);
    Ok(())
}

/// Join a stale or abandoned prepare off the append/rotation path; remove an unused `.part`.
fn release_async_prepare(handle: AsyncPrepareHandle) {
    let AsyncPrepareHandle { path, join, .. } = handle;
    if join.is_finished() {
        let _ = join.join();
        cleanup_unused_successor_part(&path);
    } else {
        std::thread::spawn(move || {
            let _ = join.join();
            cleanup_unused_successor_part(&path);
        });
    }
}

fn remove_stale_segment_parts(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for ent in entries.flatten() {
        let name = ent.file_name();
        let name = name.to_string_lossy();
        if name.ends_with(".log.part") {
            let _ = std::fs::remove_file(ent.path());
        }
    }
}

pub(crate) fn sorted_segments(dir: &Path) -> Result<Vec<PathBuf>, std::io::Error> {
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|x| x == "log") {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

/// Segment paths in order with the first offset from each header (unreadable headers
/// are skipped).
pub(crate) fn segment_heads(dir: &Path) -> Result<Vec<(PathBuf, u64)>, std::io::Error> {
    let mut out = Vec::new();
    for path in sorted_segments(dir)? {
        let mut header = [0u8; 48];
        let ok = File::open(&path).and_then(|mut f| f.read_exact(&mut header));
        if ok.is_err() {
            continue;
        }
        if let Ok(hdr) = SegmentHeader::decode(&header) {
            out.push((path, hdr.first_offset));
        }
    }
    Ok(out)
}

/// Delete sealed segments whose entries all have offsets `<= floor`, oldest first, keeping
/// `active` and every segment after it. Runs without the journal writer: sealed segments
/// are immutable, and a delete that fails (a reader or an owed fsync holds the file open on
/// Windows) stops the pass until the next compaction. Returns how many were removed.
pub fn compact_sealed_segments(
    dir: &Path,
    active: &Path,
    floor: u64,
) -> Result<usize, JournalError> {
    let segments = segment_heads(dir)?;
    let through_active: Vec<(PathBuf, u64)> = segments
        .into_iter()
        .take_while(|(p, _)| p.as_path() <= active)
        .collect();
    Ok(remove_sealed_prefix(&through_active, active, floor))
}

fn remove_sealed_prefix(segments: &[(PathBuf, u64)], active: &Path, floor: u64) -> usize {
    let mut removed = 0;
    for pair in segments.windows(2) {
        let (path, _) = &pair[0];
        let next_first = pair[1].1;
        // `next_first <= floor` leaves one entry of slack: segments rotated by older
        // builds record a first offset one below their real first entry.
        if path == active || next_first > floor {
            break;
        }
        // A reader may hold the file open (Windows refuses the delete); retry next time.
        if std::fs::remove_file(path).is_err() {
            break;
        }
        removed += 1;
    }
    removed
}

/// Oldest offset still present in the WAL, from the first segment's header.
pub fn earliest_offset(dir: &Path) -> Option<u64> {
    segment_heads(dir).ok()?.first().map(|(_, first)| *first)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct WalStats {
    pub segments: usize,
    pub bytes: u64,
    pub earliest_offset: Option<u64>,
}

/// Segment count, total bytes and earliest offset of the WAL in `dir`.
pub fn wal_stats(dir: &Path) -> WalStats {
    let heads = segment_heads(dir).unwrap_or_default();
    WalStats {
        segments: heads.len(),
        bytes: heads
            .iter()
            .filter_map(|(p, _)| std::fs::metadata(p).ok())
            .map(|m| m.len())
            .sum(),
        earliest_offset: heads.first().map(|(_, f)| *f),
    }
}

fn segment_id_of(path: &Path) -> Option<u32> {
    path.file_stem()?
        .to_str()?
        .strip_prefix("segment-")?
        .parse()
        .ok()
}

/// Cheap offset peek: serde writes `offset` first, so skipped records are not fully decoded.
fn peek_offset(payload: &[u8]) -> Option<u64> {
    take_number(payload, b"{\"offset\":").map(|(offset, _)| offset)
}

/// The number after `prefix`, and what follows it.
pub(crate) fn take_number<'a>(bytes: &'a [u8], prefix: &[u8]) -> Option<(u64, &'a [u8])> {
    let rest = bytes.strip_prefix(prefix)?;
    let end = rest.iter().position(|b| !b.is_ascii_digit())?;
    let number = std::str::from_utf8(&rest[..end]).ok()?.parse().ok()?;
    Some((number, &rest[end..]))
}

/// Scan records with `after < offset <= through` without taking the writer lock.
///
/// The returned offset is the furthest record offered to `visit`, including
/// the record for which it returned `false`, or `after` if none was offered.
/// A partial or damaged frame can end a scan early. Compaction can also
/// remove segments while the scan runs. A caller needing a complete range
/// must check continuity and the final offset. Look at each record's
/// outcome because a no-op can share an offset with a later applied write.
pub fn scan_entries_after(
    dir: &Path,
    after: u64,
    through: u64,
    visit: impl FnMut(JournalEntry) -> bool,
) -> Result<u64, JournalError> {
    scan_entries_after_cursor(dir, None, after, through, visit).map(|(last, _)| last)
}

/// [`scan_entries_after`], updating a byte cursor for the next bounded scan. When the
/// cursor is still contiguous, scanning resumes at its byte position with chunked reads.
pub fn scan_entries_after_cursor(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    visit: impl FnMut(JournalEntry) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_cursor_chunk(dir, cursor, after, through, 256 * 1024, visit)
}

#[cfg(test)]
pub(crate) fn scan_entries_after_cursor_chunk(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    visit: impl FnMut(JournalEntry) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_cursor_chunk_impl(dir, cursor, after, through, read_chunk, visit)
}

#[cfg(not(test))]
fn scan_entries_after_cursor_chunk(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    visit: impl FnMut(JournalEntry) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_cursor_chunk_impl(dir, cursor, after, through, read_chunk, visit)
}

fn scan_entries_after_cursor_chunk_impl(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    mut visit: impl FnMut(JournalEntry) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    if through <= after {
        let cur = cursor.unwrap_or(WalScanCursor {
            segment: PathBuf::new(),
            byte_pos: 48,
            last_offset: after,
            generation: [0; 16],
        });
        return Ok((after, cur));
    }
    if let Some(cur) = cursor.filter(|c| wal_scan_cursor_valid(dir, c, after)) {
        let outcome = scan_wal_bounded(
            dir,
            Some(&cur),
            after,
            through,
            read_chunk,
            |_| true,
            decode_entry,
            &mut |entry, _, _| visit(entry),
        )?;
        // The visitor can mutate caller state. Replaying the same prefix after
        // a torn tail would offer those records twice. Return verified progress.
        if outcome.stop != WalScanStop::TornTail || outcome.last > after {
            return Ok((outcome.last, wal_cursor_from_outcome(&outcome, after)));
        }
    }
    let outcome = scan_wal_bounded(
        dir,
        None,
        after,
        through,
        usize::MAX,
        |_| true,
        decode_entry,
        &mut |entry, _, _| visit(entry),
    )?;
    Ok((outcome.last, wal_cursor_from_outcome(&outcome, after)))
}

fn wal_cursor_from_outcome(outcome: &WalScanOutcome, after: u64) -> WalScanCursor {
    let generation = segment_generation_at(&outcome.segment).unwrap_or([0; 16]);
    WalScanCursor {
        segment: outcome.segment.clone(),
        byte_pos: outcome.byte_pos,
        last_offset: outcome.last.max(after),
        generation,
    }
}

/// Why a bounded WAL frame scan stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalScanStop {
    Exhausted,
    BeyondThrough,
    VisitStopped,
    TornTail,
}

struct WalScanOutcome {
    last: u64,
    segment: PathBuf,
    byte_pos: u64,
    stop: WalScanStop,
}

fn frame_total_len(buf: &[u8], off: usize) -> Option<std::result::Result<usize, ()>> {
    if off + 8 > buf.len() {
        return None;
    }
    let len = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
    let end = off.checked_add(4)?.checked_add(len)?.checked_add(4)?;
    if end > buf.len() {
        return None;
    }
    Some(Ok(end - off))
}

#[allow(clippy::too_many_arguments)]
fn scan_wal_bounded(
    dir: &Path,
    start: Option<&WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    wanted: impl Fn(u64) -> bool,
    decode: Decode,
    visit: &mut impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<WalScanOutcome, JournalError> {
    let heads = segment_heads(dir)?;
    let mut last = after;
    let mut segment = PathBuf::new();
    let mut byte_pos = 48u64;
    let mut stop = WalScanStop::Exhausted;
    let mut seen_start = start.is_none();
    let chunk_size = read_chunk.clamp(1, usize::MAX);
    for (i, (path, _)) in heads.iter().enumerate() {
        if let Some(cur) = start {
            if !seen_start {
                if *path != cur.segment {
                    if heads.get(i + 1).is_some_and(|(_, next)| *next <= after) {
                        continue;
                    }
                    if path < &cur.segment {
                        continue;
                    }
                }
                seen_start = true;
            }
        }
        if heads.get(i + 1).is_some_and(|(_, next)| *next <= after) {
            continue;
        }
        let Ok(mut file) = File::open(path) else {
            continue;
        };
        let mut header_buf = [0u8; 48];
        if file.read_exact(&mut header_buf).is_err() {
            continue;
        }
        let hdr = SegmentHeader::decode(&header_buf)?;
        if hdr.first_offset > through {
            break;
        }
        segment = path.clone();
        let file_start = if start.is_some_and(|c| c.segment == *path) {
            start.unwrap().byte_pos.max(48)
        } else {
            48
        };
        file.seek(SeekFrom::Start(file_start))?;
        byte_pos = file_start;
        let mut window_start = file_start;
        let mut pending = Vec::new();
        let mut scratch = vec![
            0u8;
            if read_chunk == usize::MAX {
                0
            } else {
                chunk_size
            }
        ];
        loop {
            let mut buf = std::mem::take(&mut pending);
            let mut eof = false;
            if read_chunk == usize::MAX {
                if buf.is_empty() {
                    file.read_to_end(&mut buf)?;
                    eof = true;
                }
            } else {
                let read = file.read(&mut scratch)?;
                eof = read == 0;
                if eof && buf.is_empty() {
                    break;
                }
                buf.extend_from_slice(&scratch[..read]);
            }
            match scan_wal_buffer(
                &buf,
                window_start,
                after,
                through,
                &wanted,
                decode,
                visit,
                &mut last,
                &mut byte_pos,
            )? {
                BufferScan::Drained => {
                    window_start += buf.len() as u64;
                }
                BufferScan::Halt { reason } => {
                    stop = reason;
                    return Ok(WalScanOutcome {
                        last,
                        segment,
                        byte_pos,
                        stop,
                    });
                }
                BufferScan::Partial { consumed } => {
                    pending.extend_from_slice(&buf[consumed..]);
                    window_start += consumed as u64;
                    if eof {
                        stop = WalScanStop::TornTail;
                        return Ok(WalScanOutcome {
                            last,
                            segment,
                            byte_pos,
                            stop,
                        });
                    }
                    if read_chunk == usize::MAX {
                        stop = WalScanStop::TornTail;
                        return Ok(WalScanOutcome {
                            last,
                            segment,
                            byte_pos,
                            stop,
                        });
                    }
                }
            }
            if eof || read_chunk == usize::MAX {
                break;
            }
        }
        if stop != WalScanStop::Exhausted {
            return Ok(WalScanOutcome {
                last,
                segment,
                byte_pos,
                stop,
            });
        }
    }
    Ok(WalScanOutcome {
        last,
        segment,
        byte_pos,
        stop,
    })
}

enum BufferScan {
    Drained,
    Halt { reason: WalScanStop },
    Partial { consumed: usize },
}

/// Decode frames in `buf` whose first byte lives at `window_start` in the segment file.
#[allow(clippy::too_many_arguments)]
fn scan_wal_buffer(
    buf: &[u8],
    window_start: u64,
    after: u64,
    through: u64,
    wanted: &impl Fn(u64) -> bool,
    decode: Decode,
    visit: &mut impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
    last: &mut u64,
    byte_pos: &mut u64,
) -> Result<BufferScan, JournalError> {
    let mut off = 0usize;
    while off + 8 <= buf.len() {
        let frame_len = match frame_total_len(buf, off) {
            Some(Ok(len)) => len,
            Some(Err(())) => {
                return Ok(BufferScan::Halt {
                    reason: WalScanStop::TornTail,
                });
            }
            None => {
                return Ok(BufferScan::Partial { consumed: off });
            }
        };
        let frame_start = window_start + off as u64;
        let frame = &buf[off..off + frame_len];
        let Ok(payload) = unwrap_record(frame) else {
            return Ok(BufferScan::Halt {
                reason: WalScanStop::TornTail,
            });
        };
        off += frame_len;
        if payload.starts_with(crate::transaction::TAG) {
            *byte_pos = frame_start;
            for body in crate::transaction::members(payload)? {
                let (entry, doc) = decode(body).ok_or(FormatError::Truncated)?;
                if entry.offset <= after {
                    continue;
                }
                if entry.offset > through {
                    return Ok(BufferScan::Halt {
                        reason: WalScanStop::BeyondThrough,
                    });
                }
                if !wanted(entry.offset) {
                    continue;
                }
                *last = (*last).max(entry.offset);
                if !visit(entry, doc, body.len() + 8) {
                    return Ok(BufferScan::Halt {
                        reason: WalScanStop::VisitStopped,
                    });
                }
            }
            *byte_pos = frame_start + frame_len as u64;
            continue;
        }
        if let Some(o) = peek_offset(payload) {
            if o > through.max(*last) {
                *byte_pos = frame_start;
                return Ok(BufferScan::Halt {
                    reason: WalScanStop::BeyondThrough,
                });
            }
            if o <= after {
                *byte_pos = frame_start + frame_len as u64;
                continue;
            }
        }
        if let Some(o) = peek_offset(payload) {
            if !wanted(o) {
                continue;
            }
        }
        let Some((entry, doc)) = decode(payload) else {
            return Ok(BufferScan::Halt {
                reason: WalScanStop::TornTail,
            });
        };
        if entry.offset <= after {
            *byte_pos = frame_start + frame_len as u64;
            continue;
        }
        if entry.offset > through {
            *byte_pos = frame_start;
            return Ok(BufferScan::Halt {
                reason: WalScanStop::BeyondThrough,
            });
        }
        *last = (*last).max(entry.offset);
        *byte_pos = frame_start + frame_len as u64;
        if !visit(entry, doc, frame.len()) {
            *byte_pos = frame_start;
            return Ok(BufferScan::Halt {
                reason: WalScanStop::VisitStopped,
            });
        }
    }
    // A short prefix of the next frame belongs to the next read window.
    if off < buf.len() {
        return Ok(BufferScan::Partial { consumed: off });
    }
    Ok(BufferScan::Drained)
}

/// The committed entries at `offsets`, in offset order. The entries between them are not
/// decoded.
pub fn read_entries_at(
    dir: &Path,
    offsets: &BTreeSet<u64>,
    mut visit: impl FnMut(JournalEntry),
) -> Result<(), JournalError> {
    let (Some(first), Some(last)) = (offsets.first(), offsets.last()) else {
        return Ok(());
    };
    let wanted = |offset| offsets.contains(&offset);
    scan_with(
        dir,
        first.saturating_sub(1),
        *last,
        wanted,
        decode_entry,
        |entry, _, _| {
            if wanted(entry.offset) {
                visit(entry);
            }
            true
        },
    )?;
    Ok(())
}

/// [`scan_entries_after`], with each payload handed over as its journaled JSON text (the
/// entry's own `payload` is left `None`). The third callback argument is the on-disk frame
/// size (length prefix, payload and trailer).
pub fn scan_entries_after_text(
    dir: &Path,
    after: u64,
    through: u64,
    visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<u64, JournalError> {
    scan_entries_after_text_cursor(dir, None, after, through, visit).map(|(last, _)| last)
}

/// [`scan_entries_after_text`], updating a byte cursor for the next bounded scan.
pub fn scan_entries_after_text_cursor(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_text_cursor_chunk(dir, cursor, after, through, 256 * 1024, visit)
}

#[cfg(test)]
pub(crate) fn scan_entries_after_text_cursor_chunk(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_text_cursor_chunk_impl(dir, cursor, after, through, read_chunk, visit)
}

#[cfg(not(test))]
fn scan_entries_after_text_cursor_chunk(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    scan_entries_after_text_cursor_chunk_impl(dir, cursor, after, through, read_chunk, visit)
}

fn scan_entries_after_text_cursor_chunk_impl(
    dir: &Path,
    cursor: Option<WalScanCursor>,
    after: u64,
    through: u64,
    read_chunk: usize,
    mut visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<(u64, WalScanCursor), JournalError> {
    if through <= after {
        let cur = cursor.unwrap_or(WalScanCursor {
            segment: PathBuf::new(),
            byte_pos: 48,
            last_offset: after,
            generation: [0; 16],
        });
        return Ok((after, cur));
    }
    if let Some(cur) = cursor.filter(|c| wal_scan_cursor_valid(dir, c, after)) {
        let outcome = scan_wal_bounded(
            dir,
            Some(&cur),
            after,
            through,
            read_chunk,
            |_| true,
            decode_entry_text,
            &mut visit,
        )?;
        // The visitor can mutate caller state. Replaying the same prefix after
        // a torn tail would offer those records twice. Return verified progress.
        if outcome.stop != WalScanStop::TornTail || outcome.last > after {
            return Ok((outcome.last, wal_cursor_from_outcome(&outcome, after)));
        }
    }
    let outcome = scan_wal_bounded(
        dir,
        None,
        after,
        through,
        usize::MAX,
        |_| true,
        decode_entry_text,
        &mut visit,
    )?;
    Ok((outcome.last, wal_cursor_from_outcome(&outcome, after)))
}

type Decode = for<'a> fn(&'a [u8]) -> Option<(JournalEntry, Option<&'a str>)>;

fn decode_entry(bytes: &[u8]) -> Option<(JournalEntry, Option<&str>)> {
    serde_json::from_slice(bytes)
        .ok()
        .map(|entry| (entry, None))
}

fn decode_entry_text(bytes: &[u8]) -> Option<(JournalEntry, Option<&str>)> {
    serde_json::from_slice::<JournalEntryRaw>(bytes)
        .ok()
        .map(JournalEntryRaw::split)
}

fn scan_with(
    dir: &Path,
    after: u64,
    through: u64,
    wanted: impl Fn(u64) -> bool,
    decode: Decode,
    mut visit: impl FnMut(JournalEntry, Option<&str>, usize) -> bool,
) -> Result<u64, JournalError> {
    let outcome = scan_wal_bounded(
        dir,
        None,
        after,
        through,
        usize::MAX,
        wanted,
        decode,
        &mut visit,
    )?;
    Ok(outcome.last)
}

/// The WAL no longer reaches back to the offset a [`WalTailer`] needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalGap {
    pub needed: u64,
    pub earliest: u64,
}

/// Follows a live WAL directory from an offset, yielding each applied entry once and
/// following segment rotation without re-reading consumed bytes.
#[derive(Debug)]
pub struct WalTailer {
    dir: PathBuf,
    segment: Option<PathBuf>,
    pos: u64,
    last: u64,
    /// Prefix of an in-flight frame kept across polls (avoids rereading from disk).
    pending: Vec<u8>,
    scratch: Vec<u8>,
    file: Option<File>,
    repl_topic: Option<(String, String)>,
    #[cfg(test)]
    io: WalTailerIoStats,
}

#[cfg(test)]
#[derive(Debug, Default, Clone, Copy)]
pub struct WalTailerIoStats {
    pub opens: u64,
    pub seeks: u64,
}

impl WalTailer {
    /// Start after the last applied offset held by the consumer. The first
    /// poll resolves the segment so retention can move between construction
    /// and the first read.
    pub fn new(dir: impl Into<PathBuf>, after: u64) -> Self {
        Self {
            dir: dir.into(),
            segment: None,
            pos: 0,
            last: after,
            pending: Vec::new(),
            scratch: Vec::with_capacity(256 * 1024),
            file: None,
            repl_topic: None,
            #[cfg(test)]
            io: WalTailerIoStats::default(),
        }
    }

    /// Whether the reader holds a validated on-disk segment lease (no open/seek on next poll).
    pub fn segment_lease_valid(&self) -> bool {
        self.segment.is_some() && self.file.is_some()
    }

    #[cfg(test)]
    pub fn io_stats(&self) -> WalTailerIoStats {
        self.io
    }

    /// Drop cached segment state (generation replacement, compaction, reconnect).
    pub fn invalidate_lease(&mut self) {
        self.pending.clear();
        self.segment = None;
        self.file = None;
        self.pos = 48;
    }

    /// Offset of the newest entry yielded (or the starting offset).
    pub fn last_offset(&self) -> u64 {
        self.last
    }

    /// Return up to `max` applied entries after [`Self::last_offset`].
    /// An empty batch is a reason to poll again. It can also mean the reader
    /// reached its byte budget while skipping older records. On [`WalGap`],
    /// restore the missing history or restart from a newer snapshot.
    pub fn poll(&mut self, max: usize) -> Result<Vec<JournalEntry>, WalGap> {
        let mut out = Vec::new();
        self.advance(4 << 20, |last, payload| {
            if out.len() >= max {
                return Next::Full;
            }
            match serde_json::from_slice::<JournalEntry>(payload) {
                Ok(e) if e.offset > last && matches!(e.outcome, JournalOutcome::Applied { .. }) => {
                    out.push(e);
                    Next::Taken(out[out.len() - 1].offset)
                }
                _ => Next::Skipped,
            }
        })?;
        Ok(out)
    }

    /// [`Self::poll`], appending each entry to `out` as its journaled JSON text, separated by
    /// commas. Returns how many. Stops before the entry that would take `out` past
    /// `max_bytes`, but always takes one.
    pub fn poll_text(
        &mut self,
        max: usize,
        max_bytes: usize,
        out: &mut String,
    ) -> Result<usize, WalGap> {
        #[derive(Deserialize)]
        struct Head<'a> {
            offset: u64,
            #[serde(borrow)]
            outcome: &'a RawValue,
        }
        let mut taken = 0;
        // Entries are rarely smaller than this, so little is read twice.
        let read_ahead = max.saturating_mul(512).min(max_bytes);
        self.advance(read_ahead.max(64 << 10) as u64, |last, payload| {
            if taken >= max || (taken > 0 && out.len() + 1 + payload.len() > max_bytes) {
                return Next::Full;
            }
            let Ok(text) = std::str::from_utf8(payload) else {
                return Next::Skipped;
            };
            match serde_json::from_str::<Head>(text) {
                Ok(e) if e.offset > last && e.outcome.get().starts_with("{\"applied\"") => {
                    if taken > 0 {
                        out.push(',');
                    }
                    out.push_str(text);
                    taken += 1;
                    Next::Taken(e.offset)
                }
                _ => Next::Skipped,
            }
        })?;
        Ok(taken)
    }

    /// [`Self::poll_text`], formatting a `REPL_ENTRIES` frame into `out` in one grow step.
    pub fn poll_repl_envelope(
        &mut self,
        topic: &str,
        epoch: u64,
        max_entries: usize,
        max_bytes: usize,
        out: &mut String,
    ) -> Result<u64, WalGap> {
        self.repl_batch(topic, epoch, max_entries, max_bytes, out, false)
    }

    /// Replication protocol with negotiated transaction support. A transaction
    /// occupies a whole message even when the ordinary row budget is smaller.
    pub fn poll_atomic_batch(
        &mut self,
        topic: &str,
        epoch: u64,
        max_entries: usize,
        max_bytes: usize,
        out: &mut String,
    ) -> Result<u64, WalGap> {
        self.repl_batch(topic, epoch, max_entries, max_bytes, out, true)
    }

    fn repl_batch(
        &mut self,
        topic: &str,
        epoch: u64,
        max_entries: usize,
        max_bytes: usize,
        out: &mut String,
        atomic: bool,
    ) -> Result<u64, WalGap> {
        out.clear();
        let topic_json = self.repl_topic_json(topic);
        let head_reserve = topic_json.len() + 48;
        out.reserve(head_reserve + max_bytes);
        let _ = std::fmt::Write::write_fmt(
            out,
            format_args!(
                r#"{{"op":"REPL_ENTRIES","topic":{topic_json},"epoch":{epoch},"entries":["#
            ),
        );
        let head_len = out.len();
        let budget = max_bytes.saturating_sub(head_len + 2);
        let mut taken = 0usize;
        let read_ahead = max_entries.saturating_mul(512).min(budget).max(64 << 10);
        let mut transaction = false;
        let mut invalid = false;
        self.advance_mode(read_ahead as u64, atomic, |last, payload| {
            if transaction || invalid {
                return Next::Full;
            }
            if payload.starts_with(crate::transaction::TAG) {
                if taken != 0 {
                    return Next::Full;
                }
                let record = crate::transaction::members(payload)
                    .ok()
                    .and_then(|members| {
                        let first = serde_json::from_slice::<JournalEntry>(members.first()?)
                            .ok()?
                            .offset;
                        let end = first.checked_add(members.len() as u64 - 1)?;
                        Some((first, end, members))
                    });
                let Some((first, end, rows)) = record else {
                    invalid = true;
                    return Next::Full;
                };
                if end <= last {
                    return Next::Skipped;
                }
                if first != last.saturating_add(1) {
                    invalid = true;
                    return Next::Full;
                }
                // All member JSON was validated by the envelope decoder. Preserve
                // the bytes, including exact textual numbers, in transport.
                let name = out.find("REPL_ENTRIES").expect("replication header");
                out.replace_range(name..name + "REPL_ENTRIES".len(), "REPL_TXN");
                for (i, row) in rows.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(std::str::from_utf8(row).expect("validated journal JSON"));
                }
                taken = rows.len();
                transaction = true;
                return Next::Taken(end);
            }
            if taken >= max_entries
                || (taken > 0 && out.len() + 1 + payload.len() > head_len + budget)
            {
                return Next::Full;
            }
            let Ok(text) = std::str::from_utf8(payload) else {
                return Next::Skipped;
            };
            #[derive(Deserialize)]
            struct Head<'a> {
                offset: u64,
                #[serde(borrow)]
                outcome: &'a RawValue,
            }
            match serde_json::from_str::<Head>(text) {
                Ok(e) if e.offset > last && e.outcome.get().starts_with("{\"applied\"") => {
                    if taken > 0 {
                        out.push(',');
                    }
                    out.push_str(text);
                    taken += 1;
                    Next::Taken(e.offset)
                }
                _ => Next::Skipped,
            }
        })?;
        if invalid {
            out.clear();
            return Err(WalGap {
                needed: self.last.saturating_add(1),
                earliest: self.last.saturating_add(1),
            });
        }
        if taken == 0 {
            out.clear();
            return Ok(0);
        }
        out.push_str("]}");
        Ok(taken as u64)
    }

    fn repl_topic_json(&mut self, topic: &str) -> &str {
        if self.repl_topic.as_ref().is_none_or(|(t, _)| t != topic) {
            let escaped = serde_json::to_string(topic).unwrap_or_else(|_| "\"\"".into());
            self.repl_topic = Some((topic.to_string(), escaped));
        }
        &self.repl_topic.as_ref().unwrap().1
    }

    fn resolve_segment(&mut self) -> Result<Option<PathBuf>, WalGap> {
        if let Some(ref path) = self.segment {
            if path.is_file()
                && segment_heads(&self.dir)
                    .unwrap_or_default()
                    .iter()
                    .any(|(p, _)| p == path)
            {
                return Ok(Some(path.clone()));
            }
            self.invalidate_lease();
        }
        let heads = segment_heads(&self.dir).unwrap_or_default();
        let Some(&(_, earliest)) = heads.first() else {
            return Ok(None);
        };
        if earliest > self.last + 1 {
            return Err(WalGap {
                needed: self.last + 1,
                earliest,
            });
        }
        let idx = heads
            .iter()
            .rposition(|(_, first)| *first <= self.last)
            .unwrap_or(0);
        self.pos = 48;
        self.pending.clear();
        let path = heads[idx].0.clone();
        self.segment = Some(path.clone());
        Ok(Some(path))
    }

    fn open_segment(&mut self, path: &Path) -> Result<(), ()> {
        let needs_open = self
            .file
            .as_ref()
            .is_none_or(|_| self.segment.as_ref() != Some(&path.to_path_buf()));
        if needs_open {
            self.file = None;
            let Ok(file) = File::open(path) else {
                self.invalidate_lease();
                return Err(());
            };
            #[cfg(test)]
            {
                self.io.opens += 1;
            }
            self.file = Some(file);
        }
        Ok(())
    }

    /// Hand the records after the current position to `visit` until it is full, the end of
    /// the journal, or about `read_bytes` of new I/O on one segment.
    fn advance(
        &mut self,
        read_bytes: u64,
        visit: impl FnMut(u64, &[u8]) -> Next,
    ) -> Result<(), WalGap> {
        self.advance_mode(read_bytes, false, visit)
    }

    fn advance_mode(
        &mut self,
        read_bytes: u64,
        atomic: bool,
        mut visit: impl FnMut(u64, &[u8]) -> Next,
    ) -> Result<(), WalGap> {
        let read_bytes = read_bytes.clamp(64 * 1024, 4 << 20);
        for _ in 0..64 {
            let Some(current) = self.resolve_segment()? else {
                return Ok(());
            };
            if self.open_segment(&current).is_err() {
                continue;
            }
            let next = segment_id_of(&current)
                .map(|id| self.dir.join(format!("segment-{:08}.log", id + 1)));
            let has_next = next.as_ref().is_some_and(|p| p.exists());
            let file = self.file.as_mut().expect("open_segment");
            let chunk = usize::try_from(read_bytes).unwrap_or(usize::MAX);
            if self.scratch.len() < chunk {
                self.scratch.resize(chunk, 0);
            }
            let file_start = self.pos;
            let mut buf = std::mem::take(&mut self.pending);
            let mut io_budget = read_bytes.saturating_sub(buf.len() as u64);
            let mut eof = false;
            if io_budget > 0 {
                let read_at = file_start + buf.len() as u64;
                if file.seek(SeekFrom::Start(read_at)).is_err() {
                    self.invalidate_lease();
                    continue;
                }
                #[cfg(test)]
                {
                    self.io.seeks += 1;
                }
                let cap = chunk.min(io_budget as usize);
                let read = file.read(&mut self.scratch[..cap]).unwrap_or(0);
                eof = read == 0;
                io_budget = io_budget.saturating_sub(read as u64);
                buf.extend_from_slice(&self.scratch[..read]);
            }
            let partial = buf.len() as u64 >= read_bytes || io_budget == 0 && !buf.is_empty();
            let mut off = 0usize;
            let mut full = false;
            loop {
                while !full && off + 8 <= buf.len() {
                    let len = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap()) as usize;
                    let end = off + 4 + len + 4;
                    if end > buf.len() {
                        break;
                    }
                    let Ok(payload) = unwrap_record(&buf[off..end]) else {
                        break;
                    };
                    // Transport V1 only knows single entries. Keep the cursor on
                    // the envelope until a transaction-aware consumer takes over.
                    if !atomic && payload.starts_with(crate::transaction::TAG) {
                        return Err(WalGap {
                            needed: self.last.saturating_add(1),
                            earliest: self.last.saturating_add(1),
                        });
                    }
                    match visit(self.last, payload) {
                        Next::Full => {
                            full = true;
                            break;
                        }
                        Next::Taken(offset) => self.last = offset,
                        Next::Skipped => {}
                    }
                    off = end;
                }
                if off == 0 && !full && partial && !eof {
                    if file.read_to_end(&mut buf).is_err() {
                        break;
                    }
                    if buf.len() as u64 > read_bytes {
                        continue;
                    }
                }
                break;
            }
            self.pos = file_start + off as u64;
            if off < buf.len() {
                self.pending.extend_from_slice(&buf[off..]);
            }
            if full || off < buf.len() || partial || !has_next {
                return Ok(());
            }
            self.segment = next;
            self.pos = 48;
            self.file = None;
            self.pending.clear();
        }
        Ok(())
    }
}

/// What a [`WalTailer`] visitor did with a record.
enum Next {
    Taken(u64),
    Skipped,
    /// No room: the record is offered again next time.
    Full,
}

#[cfg(test)]
mod wal_rotation {
    use super::*;
    use tempfile::TempDir;
    use volts_model::StateMutation;

    fn entry(offset: u64) -> JournalEntry {
        JournalEntry {
            offset,
            ingest_ns: offset,
            event_ns: 0,
            producer_id: "p".into(),
            producer_seq: offset,
            request_digest: "d".into(),
            mutation: StateMutation::Delete {
                key: format!("k{offset}"),
            },
            outcome: JournalOutcome::Applied { row: None },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        }
    }

    fn open_wal(dir: &Path, max_segment: u64) -> JournalWriter {
        let mut wal = JournalWriter::open_or_create(dir, [7; 16], 0, 0).unwrap();
        wal.set_max_segment_bytes(max_segment);
        wal.configure_group_commit(max_segment);
        wal.set_async_successor_prepare(true);
        wal
    }

    fn check_resumed_visitors(dir: &Path, chunk: usize, expected: &[u64]) {
        let (last, cursor) = scan_entries_after_cursor(dir, None, 0, 1, |_| true).unwrap();
        assert_eq!(last, 1);
        assert!(wal_scan_cursor_valid(dir, &cursor, 1));
        let mut seen = Vec::new();
        let (last, _) =
            scan_entries_after_cursor_chunk(dir, Some(cursor.clone()), 1, 3, chunk, |e| {
                seen.push(e.offset);
                true
            })
            .unwrap();
        assert_eq!(seen.as_slice(), expected, "typed reader chunk {chunk}");
        assert_eq!(last, *expected.last().unwrap());
        seen.clear();
        let (last, _) =
            scan_entries_after_text_cursor_chunk(dir, Some(cursor), 1, 3, chunk, |e, _, _| {
                seen.push(e.offset);
                true
            })
            .unwrap();
        assert_eq!(seen.as_slice(), expected, "text reader chunk {chunk}");
        assert_eq!(last, *expected.last().unwrap());
    }

    #[test]
    fn wal_scan_resumed_split_prefix_keeps_every_byte() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 1 << 20);
        for offset in 1..=3 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        wal.sync().unwrap();
        let len = serde_json::to_vec(&entry(2)).unwrap().len() + 8;
        for prefix in 1..=7 {
            check_resumed_visitors(dir.path(), len + prefix, &[2, 3]);
        }
        for chunk in [1, 7, 8, 17, 256 * 1024] {
            check_resumed_visitors(dir.path(), chunk, &[2, 3]);
        }
    }

    #[test]
    fn wal_scan_resumed_torn_tail_never_reoffers_a_verified_prefix() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 1 << 20);
        for offset in 1..=3 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        wal.sync().unwrap();
        drop(wal);
        let path = sorted_segments(dir.path()).unwrap().remove(0);
        let size = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(size - 1)
            .unwrap();
        check_resumed_visitors(dir.path(), 256 * 1024, &[2]);
    }

    #[test]
    fn wal_scan_cursor_resumes_across_rotations_without_duplicates() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 900);
        let n = 800u64;
        for offset in 1..=n {
            wal.append_entry(&entry(offset)).unwrap();
            wal.sync().unwrap();
        }
        let segments = sorted_segments(dir.path()).unwrap();
        assert!(
            segments.len() >= 2,
            "expected multiple segments, got {}",
            segments.len()
        );
        let mut seen = std::collections::BTreeSet::new();
        let mut cursor = None;
        let mut after = 0u64;
        let page = 40usize;
        while after < n {
            let through = after.saturating_add(page as u64).min(n);
            let (last, next) = scan_entries_after_cursor_chunk(
                dir.path(),
                cursor.take(),
                after,
                through,
                512,
                |e| {
                    assert!(seen.insert(e.offset), "duplicate offset {}", e.offset);
                    true
                },
            )
            .unwrap();
            assert!(last >= after);
            after = last;
            cursor = Some(next);
            if last >= n {
                break;
            }
        }
        assert_eq!(seen.len(), n as usize);
        assert_eq!(*seen.iter().next_back().unwrap(), n);
    }

    #[test]
    fn hundred_natural_rotations_commit_monotonic_offsets() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 900);
        let n = 2_500u64;
        for offset in 1..=n {
            wal.append_entry(&entry(offset)).unwrap();
            wal.sync().unwrap();
        }
        assert!(sorted_segments(dir.path()).unwrap().len() >= 100);
        let mut last = 0u64;
        scan_entries_after(dir.path(), 0, n, |e| {
            assert!(e.offset > last);
            last = e.offset;
            true
        })
        .unwrap();
        assert_eq!(last, n);
        let stats = wal.rotation_stall_stats();
        assert!(
            stats.inline.async_hits + stats.inline.sync_fallbacks >= 100,
            "expected rotation activity: {stats:?}"
        );
    }

    #[test]
    fn async_successor_prepare_hits_dominate_when_rotations_keep_up() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 512);
        wal.set_async_successor_prepare(true);
        for offset in 1..=800u64 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        wal.sync().unwrap();
        let stats = wal.rotation_stall_stats();
        assert!(stats.inline.prepare_attempts >= 1);
        assert!(stats.inline.async_hits >= 1 || stats.inline.sync_fallbacks >= 1);
    }

    fn count_log_part_files(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".log.part"))
            .count()
    }

    #[test]
    fn rapid_rotations_with_slow_prepare_do_not_block_owner() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 400);
        wal.prepare_delay = Duration::from_millis(80);
        let start = Instant::now();
        let n = 60u64;
        for offset in 1..=n {
            wal.append_entry(&entry(offset)).unwrap();
        }
        wal.sync().unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "owner thread blocked on prepare joins: {:?}",
            start.elapsed()
        );
        let stats = wal.rotation_stall_stats();
        assert!(
            stats.inline.sync_fallbacks >= 1,
            "expected sync fallbacks when prepare lags: {stats:?}"
        );
        drop(wal);
        std::thread::sleep(Duration::from_millis(150));
        assert_eq!(
            count_log_part_files(dir.path()),
            0,
            "stale .part files leaked"
        );
        let mut last = 0u64;
        scan_entries_after(dir.path(), 0, n, |e| {
            assert!(e.offset > last);
            last = e.offset;
            true
        })
        .unwrap();
        assert_eq!(last, n);
        let reopened = JournalWriter::open_or_create(dir.path(), [7; 16], 0, n).unwrap();
        assert_eq!(reopened.sync_stats().appended_through, n);
    }

    #[test]
    fn prepare_fail_closed_does_not_retry_every_append_before_rotation() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_wal(dir.path(), 1_000_000);
        wal.set_async_successor_prepare(false);
        wal.test_set_prepare_fail_closed(true);
        wal.test_set_segment_bytes(1_000_000 * 9 / 10 + 1);
        let attempts_before = wal.rotation_stall_stats().inline.prepare_attempts;
        for offset in 1..=5u64 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        assert_eq!(
            wal.rotation_stall_stats().inline.prepare_attempts,
            attempts_before
        );
    }
}

#[cfg(test)]
mod wal_sync_safety {
    use super::*;
    use tempfile::TempDir;
    use volts_model::StateMutation;

    fn entry(offset: u64) -> JournalEntry {
        JournalEntry {
            offset,
            ingest_ns: offset,
            event_ns: 0,
            producer_id: "p".into(),
            producer_seq: offset,
            request_digest: "d".into(),
            mutation: StateMutation::Delete {
                key: format!("k{offset}"),
            },
            outcome: JournalOutcome::Applied { row: None },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        }
    }

    fn open_bg(dir: &Path, max_segment: u64) -> JournalWriter {
        let mut wal = JournalWriter::open_or_create(dir, [9; 16], 0, 0).unwrap();
        wal.set_background_sync(true);
        wal.set_max_segment_bytes(max_segment);
        wal.configure_group_commit(max_segment);
        wal
    }

    fn rotate_once(wal: &mut JournalWriter) {
        for offset in 1..=40u64 {
            wal.append_entry(&entry(offset)).unwrap();
        }
    }

    #[test]
    fn recovery_must_sync_unconfirmed_bytes_before_reporting_durable() {
        use crate::faults::{arm, consumed, Action};
        for rotate in [false, true] {
            let dir = TempDir::new().unwrap();
            let mut wal = open_bg(dir.path(), 4096);
            wal.configure_group_commit(1 << 20);
            if rotate {
                wal.set_max_segment_bytes(1);
            }
            wal.append_entry(&entry(1)).unwrap();
            assert_eq!(wal.sync_stats().synced_through, 0);
            drop(wal);
            // A different process can read the page cache. A successful
            // scan alone cannot promote that data to a durable receipt.
            arm(
                if rotate {
                    "recovery.sealed"
                } else {
                    "wal.sync"
                },
                Action::Io,
            );
            assert!(JournalWriter::open_or_create(dir.path(), [9; 16], 0, 1).is_err());
            consumed();
            let mut reopened = JournalWriter::open_or_create(dir.path(), [9; 16], 0, 1).unwrap();
            assert_eq!(reopened.sync_stats().synced_through, 1);
            reopened.append_entry(&entry(2)).unwrap();
            reopened.sync().unwrap();
            let mut seen = Vec::new();
            scan_entries_after(dir.path(), 0, 2, |row| {
                seen.push(row.offset);
                true
            })
            .unwrap();
            assert_eq!(seen, vec![1, 2]);
        }
    }

    #[test]
    fn wal_open_rechecks_directory_after_failed_barrier() {
        use crate::faults::{arm, consumed, Action};
        let dir = TempDir::new().unwrap();
        for action in [Action::Full, Action::Io] {
            arm("directory", action);
            assert!(JournalWriter::open_or_create(dir.path(), [9; 16], 0, 0).is_err());
            consumed();
        }
        let mut wal = open_bg(dir.path(), 4096);
        wal.append_entry(&entry(1)).unwrap();
        wal.sync().unwrap();
        assert_eq!(wal.sync_stats().synced_through, 1);
    }

    #[test]
    fn rollover_directory_error_fences_before_next_append() {
        use crate::faults::{arm, consumed, Action};
        for background in [true, false] {
            let dir = TempDir::new().unwrap();
            let mut wal = open_bg(dir.path(), 4096);
            wal.set_background_sync(background);
            wal.append_entry(&entry(1)).unwrap();
            wal.sync().unwrap();
            wal.set_max_segment_bytes(1);
            arm("directory", Action::Io);
            assert!(wal.append_entry(&entry(2)).is_err());
            consumed();
            let stats = wal.sync_stats();
            assert!(stats.fenced.is_some());
            assert_eq!(stats.synced_through, if background { 1 } else { 2 });
            assert!(wal.append_entry(&entry(3)).is_err());
            assert!(wal.sync().is_err());
            drop(wal);
            let mut reopened = JournalWriter::open_or_create(dir.path(), [9; 16], 0, 2).unwrap();
            reopened.append_entry(&entry(3)).unwrap();
            reopened.sync().unwrap();
            let mut seen = Vec::new();
            scan_entries_after(dir.path(), 0, 3, |row| {
                seen.push(row.offset);
                true
            })
            .unwrap();
            assert_eq!(seen, vec![1, 2, 3]);
        }
    }

    #[test]
    fn failed_idle_sync_claim_retains_retired_segments_for_retry() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 256);
        rotate_once(&mut wal);
        assert!(
            wal.test_retired_segment_count() >= 1,
            "rotation should leave a retired segment"
        );
        crate::faults::arm("wal.clone", crate::faults::Action::Io);
        let idle = Duration::ZERO;
        assert!(matches!(wal.take_idle_sync(idle), Err(JournalError::Io(_))));
        let retired_after_fail = wal.test_retired_segment_count();
        assert!(retired_after_fail >= 1);
        assert!(!wal.sync_stats().in_flight);
        crate::faults::consumed();
        let job = wal.take_idle_sync(idle).unwrap().expect("retry claim");
        assert!(job.files.len() > retired_after_fail);
        job.run().unwrap();
        wal.complete_sync(job.through, Ok(()));
        assert_eq!(wal.sync_stats().synced_through, 40);
    }

    #[test]
    fn failed_compaction_barrier_cannot_discard_unsynced_retired_files() {
        use crate::faults::{arm, consumed, Action};
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 1);
        wal.configure_group_commit(1 << 20);
        wal.append_entry(&entry(1)).unwrap();
        wal.sync().unwrap();
        for offset in 2..=5 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        let before = sorted_segments(dir.path()).unwrap();
        let owed = wal.test_retired_segment_count();
        assert!(owed >= 4);
        arm("wal.sync", Action::Io);
        assert!(wal.compact_through(2).is_err());
        consumed();
        assert_eq!(wal.test_retired_segment_count(), owed);
        assert_eq!(sorted_segments(dir.path()).unwrap(), before);
        assert_eq!(wal.sync_stats().synced_through, 1);
        assert!(wal.sync_stats().fenced.is_some());
        assert!(wal.sync().is_err());
        assert!(wal.append_entry(&entry(6)).is_err());
        assert!(wal.take_idle_sync(Duration::ZERO).is_err());
        assert!(wal.compact_through(2).is_err());
        assert_eq!(sorted_segments(dir.path()).unwrap(), before);
    }

    #[test]
    fn inline_sync_restores_retired_on_fsync_failure_and_fences() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 256);
        rotate_once(&mut wal);
        wal.set_background_sync(false);
        assert!(wal.test_retired_segment_count() >= 1);
        let synced_before = wal.sync_stats().synced_through;
        crate::faults::arm("wal.sync", crate::faults::Action::Io);
        assert!(matches!(wal.sync(), Err(JournalError::Io(_))));
        crate::faults::consumed();
        assert!(wal.test_retired_segment_count() >= 1);
        assert!(wal.sync_stats().fenced.is_some());
        assert_eq!(wal.sync_stats().synced_through, synced_before);
    }

    #[test]
    fn injected_sync_and_clone_errors_stay_on_the_arming_thread() {
        for site in ["wal.sync", "wal.clone"] {
            let dir = TempDir::new().unwrap();
            let mut wal = open_bg(dir.path(), 256);
            rotate_once(&mut wal);
            crate::faults::arm(site, crate::faults::Action::Io);
            std::thread::spawn(|| {
                let dir = TempDir::new().unwrap();
                let mut other = open_bg(dir.path(), 256);
                other.append_entry(&entry(1)).unwrap();
                other.sync().unwrap();
                other.try_clone_active_file().unwrap();
            })
            .join()
            .unwrap();
            let result = if site == "wal.sync" {
                wal.sync()
            } else {
                wal.try_clone_active_file().map(drop)
            };
            assert!(matches!(result, Err(JournalError::Io(_))));
            crate::faults::consumed();
        }
    }

    #[test]
    fn inline_sync_blocked_while_background_job_is_in_flight() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 4 * 1024);
        for offset in 1..=3 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        let job = wal.take_idle_sync(Duration::ZERO).unwrap().unwrap();
        wal.append_entry(&entry(4)).unwrap();
        assert!(wal.sync().is_err());
        assert_eq!(wal.sync_stats().synced_through, 0);
        job.run().unwrap();
        wal.complete_sync(job.through, Ok(()));
        wal.sync().unwrap();
        assert_eq!(wal.sync_stats().synced_through, 4);
    }

    #[test]
    fn strict_demand_wakes_idle_sync_before_periodic_timer() {
        std::env::set_var("VOLTS_WAL_STRICT_SYNC_BATCH", "4");
        std::env::set_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US", "100");
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 64 * 1024);
        wal.set_background_sync(true);
        wal.configure_group_commit(64 * 1024);
        for offset in 1..=3u64 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        assert!(!wal.idle_sync_due(Duration::from_secs(8)));
        assert!(!wal.note_strict_demand(3, 2));
        assert!(wal.note_strict_demand(3, 2));
        assert!(wal.idle_sync_due(Duration::from_secs(8)));
        std::env::remove_var("VOLTS_WAL_STRICT_SYNC_BATCH");
        std::env::remove_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US");
    }

    #[test]
    fn proven_synced_offset_never_passes_unsynced_retired_while_job_outstanding() {
        let dir = TempDir::new().unwrap();
        let mut wal = open_bg(dir.path(), 2_048);
        for offset in 1..=5 {
            wal.append_entry(&entry(offset)).unwrap();
        }
        let job = wal.take_idle_sync(Duration::ZERO).unwrap().unwrap();
        let claimed = job.through;
        wal.append_entry(&entry(6)).unwrap();
        assert_eq!(wal.sync_stats().synced_through, 0);
        wal.set_background_sync(false);
        assert!(wal.sync().is_err());
        job.run().unwrap();
        wal.complete_sync(claimed, Ok(()));
        assert_eq!(wal.sync_stats().synced_through, claimed);
        wal.sync().unwrap();
        assert_eq!(wal.sync_stats().synced_through, 6);
    }
}

#[cfg(test)]
mod wal_tailer {
    use super::*;
    use crate::partition::{generation_from_str, DurablePartition};
    use volts_model::{OrderRow, StateMutation};

    use tempfile::TempDir;

    fn write_rows(part: &mut DurablePartition, range: std::ops::Range<u64>) {
        for i in range {
            let row = OrderRow {
                key: format!("k{}", i % 5),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write(StateMutation::Replace(row), "test", 1, i + 1, i, i)
                .expect("write");
        }
    }

    #[test]
    fn wal_tailer_reuses_segment_handle_across_polls() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("tail-reuse");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..8);
        let mut tail = WalTailer::new(dir.path(), 0);
        assert!(!tail.segment_lease_valid());
        let first = tail.poll(3).expect("poll");
        assert_eq!(first.len(), 3);
        assert!(tail.segment_lease_valid());
        let stats_after_first = tail.io_stats();
        let second = tail.poll(3).expect("poll2");
        assert_eq!(second.len(), 3);
        let stats_after_second = tail.io_stats();
        assert_eq!(
            stats_after_second.opens, stats_after_first.opens,
            "segment file stayed open across polls"
        );
        assert!(
            stats_after_second.seeks <= stats_after_first.seeks + 1,
            "second poll should not reopen from segment start"
        );
    }

    #[test]
    fn wal_tailer_next_full_preserves_partial_frame() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("tail-full");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..20);
        let mut tail = WalTailer::new(dir.path(), 0);
        let mut out = String::new();
        let budget = 1 << 20;
        let n = tail
            .poll_repl_envelope("orders", 1, 1, budget, &mut out)
            .expect("one");
        assert_eq!(n, 1);
        let off = tail.last_offset();
        let mut out2 = String::new();
        let n2 = tail
            .poll_repl_envelope("orders", 1, 50, budget, &mut out2)
            .expect("rest");
        assert!(n2 >= 1);
        assert!(tail.last_offset() > off);
    }

    #[test]
    fn wal_tailer_baseline_envelope_bytes() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("tail-env");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..4);
        let mut tail = WalTailer::new(dir.path(), 0);
        let mut msg = String::new();
        let n = tail
            .poll_repl_envelope("orders", 7, 8, 1 << 20, &mut msg)
            .expect("poll");
        assert_eq!(n, 4);
        assert!(msg.starts_with("{\"op\":\"REPL_ENTRIES\",\"topic\":\"orders\""));
        assert!(msg.ends_with("]}"));
        tail.poll_repl_envelope("orders", 7, 8, 1 << 20, &mut msg)
            .expect("same topic");
        assert_eq!(tail.io_stats().opens, 1);
    }
}

#[cfg(test)]
mod wal_entry_encode_tests {
    use super::*;
    use crate::format::{EncodedJson, EntryHead};
    use serde::de::Error as _;
    use tempfile::TempDir;
    use volts_model::{OrderRow, StateMutation};

    fn entry_ref<'a>(
        owned: &'a JournalEntry,
        payload: Option<&'a EncodedJson>,
    ) -> JournalEntryRef<'a> {
        JournalEntryRef {
            head: EntryHead {
                offset: owned.offset,
                ingest_ns: owned.ingest_ns,
                event_ns: owned.event_ns,
                producer_id: &owned.producer_id,
                producer_seq: owned.producer_seq,
                request_digest: &owned.request_digest,
                mutation: &owned.mutation,
                outcome: &owned.outcome,
            },
            payload,
            prev_version: owned.prev_version,
            expire_at_ns: owned.expire_at_ns,
        }
    }

    fn replace_row(key: &str, filled: Option<i64>) -> StateMutation {
        StateMutation::Replace(OrderRow {
            key: key.into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled,
        })
    }

    fn reference_bytes(entry: &JournalEntryRef<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        entry.encode_into(&mut out).unwrap();
        out
    }

    fn specialized_bytes(entry: &JournalEntryRef<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        encode_wal_entry_ref(entry, WalEntryEncoding::Specialized, &mut out).unwrap();
        out
    }

    fn assert_specialized_matches_reference(entry: &JournalEntryRef<'_>) {
        assert_eq!(
            specialized_bytes(entry),
            reference_bytes(entry),
            "byte mismatch for offset {}",
            entry.head.offset
        );
    }

    #[test]
    fn t09_canonical_fixture_matches_reference_oracle() {
        let doc = EncodedJson::already_checked(r#"{"px":125}"#.into());
        let owned = JournalEntry {
            offset: 9,
            ingest_ns: 1,
            event_ns: 2,
            producer_id: "broker".into(),
            producer_seq: 3,
            request_digest: String::new(),
            mutation: replace_row("K0", None),
            outcome: JournalOutcome::Applied { row: None },
            payload: Some(serde_json::from_str(doc.as_str()).unwrap()),
            prev_version: Some(0),
            expire_at_ns: None,
        };
        let entry = entry_ref(&owned, Some(&doc));
        let expected = concat!(
            r#"{"offset":9,"ingest_ns":1,"event_ns":2,"producer_id":"broker","#,
            r#""producer_seq":3,"request_digest":"","mutation":{"Replace":{"key":"K0","#,
            r#""region":"EMEA","status":"WORKING"}},"outcome":{"applied":{"row":null}},"#,
            r#""payload":{"px":125},"prev_version":0}"#
        );
        assert_eq!(specialized_bytes(&entry), expected.as_bytes());
        assert_specialized_matches_reference(&entry);
    }

    #[test]
    fn t09_optional_field_combinations_match_reference() {
        let doc = EncodedJson::encode(&serde_json::json!({"px": 1.25})).unwrap();
        for (payload, prev_version, expire_at_ns) in [
            (Some(&doc), Some(4_u64), Some(5_u64)),
            (None, Some(4), None),
            (None, None, Some(5)),
            (None, None, None),
            (Some(&doc), None, None),
            (Some(&doc), Some(0), None),
            (None, Some(u64::MAX), None),
            (Some(&doc), None, Some(u64::MAX)),
        ] {
            let owned = JournalEntry {
                offset: 7,
                ingest_ns: 1,
                event_ns: 2,
                producer_id: "broker".into(),
                producer_seq: 3,
                request_digest: String::new(),
                mutation: replace_row("K\"\\/\n", Some(-1)),
                outcome: JournalOutcome::Applied { row: None },
                payload: payload.map(|d| serde_json::from_str(d.as_str()).unwrap()),
                prev_version,
                expire_at_ns,
            };
            let entry = entry_ref(&owned, payload);
            assert_specialized_matches_reference(&entry);
            let back: JournalEntry = serde_json::from_slice(&specialized_bytes(&entry)).unwrap();
            let owned: JournalEntry = serde_json::from_slice(&reference_bytes(&entry)).unwrap();
            assert_eq!(back, owned);
        }
    }

    #[test]
    fn t09_filled_extremes_and_fallback_shapes() {
        for filled in [Some(0), Some(-1), Some(i64::MIN), Some(i64::MAX)] {
            let owned = JournalEntry {
                offset: 1,
                ingest_ns: 1,
                event_ns: 2,
                producer_id: "broker".into(),
                producer_seq: 3,
                request_digest: String::new(),
                mutation: replace_row("k", filled),
                outcome: JournalOutcome::Applied { row: None },
                payload: None,
                prev_version: None,
                expire_at_ns: None,
            };
            assert_specialized_matches_reference(&entry_ref(&owned, None));
        }
        for mutation in [
            StateMutation::Delete { key: "k".into() },
            StateMutation::ReplaceIf {
                row: OrderRow::default(),
                expected_version: None,
            },
        ] {
            let owned = JournalEntry {
                offset: 2,
                ingest_ns: 1,
                event_ns: 2,
                producer_id: "p".into(),
                producer_seq: 1,
                request_digest: String::new(),
                mutation,
                outcome: JournalOutcome::Applied { row: None },
                payload: None,
                prev_version: None,
                expire_at_ns: None,
            };
            assert_specialized_matches_reference(&entry_ref(&owned, None));
        }
    }

    #[test]
    fn t09_seeded_records_reference_parity() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            seed ^= seed << 7;
            seed ^= seed >> 9;
            seed
        };
        for i in 0..5_000 {
            let use_fallback = i % 5 == 0;
            let mutation = if use_fallback {
                StateMutation::Delete {
                    key: format!("k{i}"),
                }
            } else {
                replace_row(
                    &format!("key-{i}"),
                    match next() % 4 {
                        0 => None,
                        1 => Some(0),
                        2 => Some(-(next() as i64 % 1000)),
                        _ => Some(next() as i64 % 10_000),
                    },
                )
            };
            let outcome = if i % 17 == 0 {
                JournalOutcome::Rejected { code: "x".into() }
            } else {
                JournalOutcome::Applied { row: None }
            };
            let doc = if next() % 3 == 0 {
                Some(
                    EncodedJson::encode(&serde_json::json!({
                        "n": next(),
                        "s": format!("v{}", next() % 7),
                    }))
                    .unwrap(),
                )
            } else {
                None
            };
            let owned = JournalEntry {
                offset: i + 10,
                ingest_ns: 1,
                event_ns: 2,
                producer_id: "broker".into(),
                producer_seq: 3,
                request_digest: String::new(),
                mutation,
                outcome,
                payload: doc
                    .as_ref()
                    .map(|d| serde_json::from_str(d.as_str()).unwrap()),
                prev_version: (next() % 3 != 1).then_some(next()),
                expire_at_ns: (next() % 5 == 0).then_some(next()),
            };
            assert_specialized_matches_reference(&entry_ref(&owned, doc.as_ref()));
        }
    }

    #[test]
    fn t09_wal_round_trip_and_scanners_match_reference_appends() {
        let dir = TempDir::new().unwrap();
        let doc = EncodedJson::encode(&serde_json::json!({"tags": ["a", "b"]})).unwrap();

        let mut ref_wal = JournalWriter::open_or_create(dir.path(), [3; 16], 0, 0).unwrap();
        ref_wal.set_wal_entry_encoding(WalEntryEncoding::Reference);
        let mut spec_wal =
            JournalWriter::open_or_create(dir.path().join("spec"), [3; 16], 0, 0).unwrap();
        spec_wal.set_wal_entry_encoding(WalEntryEncoding::Specialized);

        for offset in 1..=32 {
            let mutation = replace_row(&format!("K{offset}"), Some(offset as i64));
            let entry = JournalEntryRef {
                head: EntryHead {
                    offset,
                    ingest_ns: offset * 10,
                    event_ns: offset,
                    producer_id: "broker",
                    producer_seq: offset,
                    request_digest: "",
                    mutation: &mutation,
                    outcome: &JournalOutcome::Applied { row: None },
                },
                payload: (offset % 3 != 0).then_some(&doc),
                prev_version: (offset % 2 == 0).then_some(offset - 1),
                expire_at_ns: None,
            };
            ref_wal.append_borrowed_entry(&entry).unwrap();
            spec_wal.append_borrowed_entry(&entry).unwrap();
        }
        ref_wal.sync().unwrap();
        spec_wal.sync().unwrap();

        let ref_dir = dir.path();
        let spec_dir = dir.path().join("spec");
        let mut ref_seen = Vec::new();
        scan_entries_after(ref_dir, 0, 100, |e| {
            ref_seen.push((e.offset, e.clone()));
            true
        })
        .unwrap();
        let mut spec_seen = Vec::new();
        scan_entries_after(&spec_dir, 0, 100, |e| {
            spec_seen.push((e.offset, e.clone()));
            true
        })
        .unwrap();
        assert_eq!(ref_seen, spec_seen);

        let mut text_seen = Vec::new();
        scan_entries_after_text(&spec_dir, 0, 100, |e, doc, len| {
            text_seen.push((e.offset, doc.map(str::to_owned), len));
            true
        })
        .unwrap();
        assert_eq!(text_seen.len(), ref_seen.len());
    }

    #[test]
    fn t09_torn_tail_and_recovery_parity_with_reference_wal() {
        let dir = TempDir::new().unwrap();
        let mutation = replace_row("K0", None);
        let entry = JournalEntryRef {
            head: EntryHead {
                offset: 1,
                ingest_ns: 1,
                event_ns: 1,
                producer_id: "p",
                producer_seq: 1,
                request_digest: "",
                mutation: &mutation,
                outcome: &JournalOutcome::Applied { row: None },
            },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        };
        let mut wal = JournalWriter::open_or_create(dir.path(), [5; 16], 0, 0).unwrap();
        wal.set_wal_entry_encoding(WalEntryEncoding::Specialized);
        wal.append_borrowed_entry(&entry).unwrap();
        wal.sync().unwrap();
        drop(wal);

        let (last, cursor) = scan_entries_after_cursor(dir.path(), None, 0, 4, |_| true).unwrap();
        assert_eq!(last, 1);
        let payload_len = specialized_bytes(&entry).len();
        for extra in 1..=7 {
            check_resumed_visitor_torn_tail(dir.path(), &cursor, payload_len + extra);
        }

        let mut store = OwnerStore::default();
        let stats = replay_dir(dir.path(), &mut store, 0).unwrap();
        assert_eq!(stats.entries, 1);
        assert!(!stats.torn_tail);
        assert_eq!(stats.last_offset, 1);
    }

    fn check_resumed_visitor_torn_tail(dir: &Path, cursor: &WalScanCursor, chunk: usize) {
        let mut seen = Vec::new();
        let (last, _) =
            scan_entries_after_cursor_chunk(dir, Some(cursor.clone()), 0, 3, chunk, |e| {
                seen.push(e.offset);
                true
            })
            .unwrap();
        assert_eq!(seen, [1]);
        assert_eq!(last, 1);
    }

    #[test]
    fn t09_encode_error_does_not_poison_prior_record() {
        let dir = TempDir::new().unwrap();
        let mut wal = JournalWriter::open_or_create(dir.path(), [1; 16], 0, 0).unwrap();
        wal.set_wal_entry_encoding(WalEntryEncoding::Specialized);
        let ok = replace_row("a", None);
        let good = JournalEntryRef {
            head: EntryHead {
                offset: 1,
                ingest_ns: 1,
                event_ns: 1,
                producer_id: "p",
                producer_seq: 1,
                request_digest: "",
                mutation: &ok,
                outcome: &JournalOutcome::Applied { row: None },
            },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        };
        wal.append_borrowed_entry(&good).unwrap();

        let err = wal
            .append_with(2, |out| {
                out.push(b'{');
                Err(serde_json::Error::custom("stop"))
            })
            .unwrap_err();
        assert!(err.to_string().contains("stop"));

        wal.append_borrowed_entry(&JournalEntryRef {
            head: EntryHead {
                offset: 3,
                ingest_ns: 1,
                event_ns: 1,
                producer_id: "p",
                producer_seq: 3,
                request_digest: "",
                mutation: &ok,
                outcome: &JournalOutcome::Applied { row: None },
            },
            payload: None,
            prev_version: None,
            expire_at_ns: None,
        })
        .unwrap();
        wal.sync().unwrap();

        let mut offsets = Vec::new();
        scan_entries_after(dir.path(), 0, 10, |e| {
            offsets.push(e.offset);
            true
        })
        .unwrap();
        assert_eq!(offsets, vec![1, 3]);
    }
}

/// Observations from a recovery scan. The last decoded offset can lie
/// beyond a gap and can refer to a no-op. Use the store's committed offset
/// for its applied position and check these flags separately.
#[derive(Debug, Default, Clone)]
pub struct ReplayStats {
    pub entries: u64,
    pub last_offset: u64,
    pub torn_tail: bool,
    pub quarantined: bool,
    /// The offset before the first gap in the replayed entries (a lost segment).
    pub missing_after: Option<u64>,
}
