//! Recovery and checkpoint coordination for one durable partition.
//!
//! In the default mode the partition owns the store and journals mutations
//! before applying them. In journal-only mode the broker owns the store and
//! supplies prepared changes in offset order. Both modes can defer file
//! writes and syncs, so a committed offset alone says little about what
//! will survive a crash.

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use volts_model::{OwnerStore, StateMutation};
use volts_types::{ErrorCode, VoltsError};

use crate::checkpoint::{
    checkpoints_newest_first, load_checkpoint, prune_checkpoints, write_checkpoint,
    write_checkpoint_with_high_water, write_manifest, SnapshotBody,
};
use crate::extras::RowExtras;
use crate::failpoint::{check, FailPoint};
use crate::format::{
    EncodedJson, EntryExtras, EntryHead, JournalEntry, JournalEntryRef, JournalOutcome, Manifest,
};
use crate::journal::{
    apply_entry_to_store, replay_dir_visit, scan_entries_after, scan_entries_after_cursor,
    JournalWriter, WalScanCursor,
};
use crate::producer::{ProducerKey, ProducerLedger, ProducerLookup, ProducerOutcome};

/// Local progress in increasing order. [`Self::satisfies`] relies on this
/// declaration order. Replica confirmation is tracked separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReceiptLevel {
    Received,
    Applied,
    Written,
    Durable,
}

impl ReceiptLevel {
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Received => "RECEIVED",
            Self::Applied => "APPLIED",
            Self::Written => "WRITTEN",
            Self::Durable => "DURABLE",
        }
    }

    /// Normalize wire spellings, including historical aliases. Parsing a
    /// replica-related alias here does not establish a replication guarantee.
    pub fn parse_wire(s: &str) -> Option<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "RECEIVED" => Some(Self::Received),
            "APPLIED" => Some(Self::Applied),
            "WRITTEN" | "PERSISTED" => Some(Self::Written),
            "DURABLE" | "QUORUM_DURABLE" | "REPLICATED" => Some(Self::Durable),
            _ => None,
        }
    }

    pub fn satisfies(achieved: Self, required: Self) -> bool {
        achieved >= required
    }

    /// Classify an offset using the synced and appended positions.
    ///
    /// In deferred mode an append can still reside in the process buffer.
    /// Before reporting `WRITTEN` externally, drain that buffer successfully
    /// and check `written_through`. Only `synced_through` establishes a sync.
    pub fn for_wal_offset(stats: &crate::journal::WalSyncStats, offset: u64) -> Self {
        if stats.synced_through >= offset {
            Self::Durable
        } else if stats.written_through >= offset {
            Self::Written
        } else {
            Self::Applied
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DurableError {
    #[error(transparent)]
    Journal(#[from] crate::journal::JournalError),
    #[error(transparent)]
    Volts(#[from] VoltsError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Failpoint(#[from] crate::failpoint::FailPointCrash),
    #[error("producer {0:?}")]
    Producer(&'static str),
    #[error("shadow checkpoint reached offset {reached}, expected {cut}")]
    ShadowGap { reached: u64, cut: u64 },
}

/// Latest installed checkpoint (hot path); populated at open and after each checkpoint.
#[derive(Debug, Clone)]
pub struct LatestCheckpoint {
    pub offset: u64,
    pub file_name: String,
}

/// A single writer's recovered state, producer ledger and WAL.
///
/// Use [`Self::committed_offset`] for progress in either ownership mode.
/// After [`Self::enter_journal_only`], the authoritative rows are held by
/// the caller and checkpoint work must use a shadow store.
pub struct DurablePartition {
    pub dir: PathBuf,
    pub generation: [u8; 16],
    pub partition: u32,
    pub store: OwnerStore,
    pub ledger: ProducerLedger,
    journal: JournalWriter,
    pub published_offset: u64,
    pub staged: Option<StagedWrite>,
    pub recovery_status: String,
    latest_checkpoint: Option<LatestCheckpoint>,
    trim_floor: u64,
    /// Documents and TTL deadlines rebuilt at open, for the broker to take once.
    recovered_extras: Option<RowExtras>,
    /// WAL entries kept behind checkpoints before sealed segments are deleted (0 = keep).
    wal_retain_entries: u64,
    /// The caller owns the live store and journals entries it already applied
    /// ([`DurablePartition::append_applied`]); `store` stays empty and `published_offset`
    /// is the committed offset.
    journal_only: bool,
    /// Producer high-water of journal-only appends (their sequences are fresh and
    /// increasing, so the full ledger is not kept for them).
    journal_only_high_water: Option<(ProducerKey, u64)>,
}

#[derive(Debug, Clone)]
pub struct StagedWrite {
    pub entry: JournalEntry,
    pub prepared_offset: u64,
}

pub struct WriteAck {
    pub offset: u64,
    pub level: ReceiptLevel,
}

impl DurablePartition {
    /// Recover a partition from the newest usable checkpoint and WAL suffix.
    ///
    /// Hold exclusive ownership of the directory before calling this method.
    /// Startup removes abandoned temporary files and may repair a torn end.
    /// Keep the supplied generation consistent with the directory's history.
    ///
    /// Inspect `recovery_status` even on success. A quarantined record or
    /// missing range requires investigation before this state can serve as
    /// the basis for new writes. Retrieve broker documents and deadlines
    /// separately with [`Self::take_recovered_extras`].
    pub fn open(dir: impl Into<PathBuf>, generation: [u8; 16]) -> Result<Self, DurableError> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        remove_stale_temp_files(&dir);
        let mut store = OwnerStore::default();
        let mut extras: Option<RowExtras> = None;
        let mut recovery_status = "clean".to_string();
        let mut cut = 0u64;
        let mut latest_checkpoint = None;
        let checkpoints = checkpoints_newest_first(&dir);
        // Newest valid checkpoint wins; older ones are fallbacks for a damaged newest.
        for (_, cp) in &checkpoints {
            let file_name = cp
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            match load_checkpoint(cp) {
                Ok(body) => {
                    cut = body.cut_offset;
                    store = body.store;
                    extras = body.extras;
                    if recovery_status == "clean" {
                        recovery_status = format!("restored_checkpoint_{cut}");
                    } else {
                        recovery_status = format!("restored_older_checkpoint_{cut}");
                    }
                    latest_checkpoint = Some(LatestCheckpoint {
                        offset: cut,
                        file_name,
                    });
                    break;
                }
                Err(_) => recovery_status = "checkpoint_invalid".into(),
            }
        }
        // A legacy checkpoint can restore the rows without the documents
        // and deadlines. Rebuild those through the same cut before moving
        // all three forward together in the replay visitor.
        let mut extras = match extras {
            Some(x) => x,
            None => rebuild_extras(&dir, &checkpoints, cut)?,
        };
        let replayed = replay_dir_visit(&dir, &mut store, cut, |entry, doc| {
            extras.apply_text(entry, doc)
        })?;
        let stats = replayed.stats;
        // Opened after replay so a segment created here names the true next offset.
        let start = store.committed_offset().max(cut).max(stats.last_offset);
        let journal = JournalWriter::open_with_resume(&dir, generation, 0, start, replayed.resume)?;
        if stats.quarantined {
            recovery_status = "quarantined_interior".into();
        } else if let Some(offset) = stats.missing_after {
            recovery_status = format!("missing_entries_after_{offset}");
        } else if stats.torn_tail {
            recovery_status = "tolerated_torn_tail".into();
        }
        Ok(Self {
            dir,
            generation,
            partition: 0,
            published_offset: store.committed_offset(),
            store,
            ledger: ProducerLedger::new(4096, 4 * 1024 * 1024),
            journal,
            staged: None,
            recovery_status,
            latest_checkpoint,
            trim_floor: 0,
            recovered_extras: Some(extras),
            wal_retain_entries: 0,
            journal_only: false,
            journal_only_high_water: None,
        })
    }

    /// Hand the recovered store to the caller, which applies every mutation itself and
    /// journals it with [`DurablePartition::append_applied`]. Afterwards `store` is empty,
    /// [`DurablePartition::checkpoint`] is unavailable, and checkpoints are built from a
    /// shadow store advanced from the WAL ([`shadow_checkpoint_job`]).
    pub fn enter_journal_only(&mut self) -> OwnerStore {
        self.journal_only = true;
        self.staged = None;
        std::mem::take(&mut self.store)
    }

    pub fn is_journal_only(&self) -> bool {
        self.journal_only
    }

    /// Committed offset of the partition (the caller's store in journal-only mode).
    pub fn committed_offset(&self) -> u64 {
        if self.journal_only {
            self.published_offset
        } else {
            self.store.committed_offset()
        }
    }

    /// Replace the store with a snapshot from a replication primary: write it as the newest
    /// checkpoint and restart the WAL right after its cut. In journal-only mode the store is
    /// not kept here.
    pub fn install_snapshot(
        &mut self,
        store: &OwnerStore,
        extras: &RowExtras,
    ) -> Result<(), DurableError> {
        let cut = store.committed_offset();
        let written = write_checkpoint_with_high_water(&self.dir, store, &[], Some(extras), cut)?;
        let path = written.path;
        // Preserve the reader floor even when the transaction that created
        // the receipt has already been compacted out of the sender's journal.
        if extras.producers.contains_transactions() {
            self.journal.require_transaction_reader();
        }
        self.journal.restart_at(cut)?;
        let file_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        self.latest_checkpoint = Some(LatestCheckpoint {
            offset: cut,
            file_name,
        });
        if !self.journal_only {
            self.store = store.clone();
        }
        self.published_offset = cut;
        self.staged = None;
        self.recovery_status = format!("installed_snapshot_{cut}");
        Ok(())
    }

    /// Test hook: roll WAL segments after `bytes` instead of the 8 MiB default.
    pub fn set_wal_segment_bytes(&mut self, bytes: u64) {
        self.journal.set_max_segment_bytes(bytes);
    }

    /// Documents and TTL deadlines recovered at open (empty after the first call).
    pub fn take_recovered_extras(&mut self) -> RowExtras {
        self.recovered_extras.take().unwrap_or_default()
    }

    pub fn recovered_extras(&self) -> Option<&RowExtras> {
        self.recovered_extras.as_ref()
    }

    /// Keep at least `entries` WAL entries behind the newest checkpoint for bookmark
    /// replay; older sealed segments are deleted after each checkpoint (0 keeps all).
    pub fn set_wal_retention(&mut self, entries: u64) {
        self.wal_retain_entries = entries;
    }

    /// Oldest offset still replayable from the WAL.
    pub fn wal_earliest_offset(&self) -> Option<u64> {
        crate::journal::earliest_offset(&self.dir)
    }

    /// Sealed WAL segments and their total bytes, plus the active segment.
    pub fn wal_stats(&self) -> crate::journal::WalStats {
        crate::journal::wal_stats(&self.dir)
    }

    pub fn configure_group_commit(&mut self, bytes: u64) {
        self.journal.configure_group_commit(bytes);
    }

    /// See [`crate::journal::JournalWriter::set_background_sync`].
    pub fn set_background_wal_sync(&mut self, on: bool) {
        self.journal.set_background_sync(on);
    }

    pub fn maybe_flush_idle(&mut self, max_wait: std::time::Duration) -> Result<(), DurableError> {
        self.journal.maybe_sync_idle(max_wait)?;
        Ok(())
    }

    /// See [`crate::journal::JournalWriter::take_idle_sync`].
    pub fn take_idle_wal_sync(
        &mut self,
        max_wait: std::time::Duration,
    ) -> Result<Option<crate::journal::SyncJob>, DurableError> {
        Ok(self.journal.take_idle_sync(max_wait)?)
    }

    /// See [`crate::journal::JournalWriter::complete_sync`].
    pub fn complete_wal_sync(&mut self, through: u64, result: std::io::Result<()>) {
        self.journal.complete_sync(through, result);
    }

    /// See [`crate::journal::JournalWriter::fence`].
    pub fn fence_wal(&mut self, why: String) {
        self.journal.fence(why);
    }

    /// See [`crate::journal::JournalWriter::sync_requested`].
    pub fn wal_sync_requested(&self) -> bool {
        self.journal.sync_requested()
    }

    /// See [`crate::journal::JournalWriter::owes_sync`].
    pub fn owes_wal_sync(&self) -> bool {
        self.journal.owes_sync()
    }

    /// See [`crate::journal::JournalWriter::sync_behind`].
    pub fn wal_sync_behind(&self) -> bool {
        self.journal.sync_behind()
    }

    /// Whether a background sync job could be claimed now (without claiming it).
    pub fn wal_idle_sync_due(&self, max_wait: std::time::Duration) -> bool {
        self.journal.idle_sync_due(max_wait)
    }

    pub fn wal_sync_stats(&self) -> crate::journal::WalSyncStats {
        self.journal.sync_stats()
    }

    /// Record strict durable demand for installed offsets not yet synced.
    pub fn note_strict_wal_demand(&mut self, max_offset: u64, count: u64) -> bool {
        self.journal.note_strict_demand(max_offset, count)
    }

    /// The change token of the same snapshot as `wal_receipt_progress`.
    /// This is not a watermark and cannot classify an offset.
    pub fn wal_receipt_version(&self) -> u64 {
        self.journal.receipt_progress_version()
    }

    /// WAL watermarks for classifying receipts while the partition lock is held.
    pub fn wal_receipt_progress(&self) -> crate::journal::WalReceiptProgress {
        self.journal.receipt_progress_snapshot()
    }

    pub fn flush_wal(&mut self) -> Result<(), DurableError> {
        self.journal.sync()?;
        Ok(())
    }

    /// Publish a manifest for the partition-owned store. Journal-only
    /// checkpoints instead build the manifest from the written shadow's
    /// digest and cut in [`Self::install_checkpoint`].
    pub fn persist_manifest(&self) -> Result<(), DurableError> {
        let manifest = Manifest {
            format_version: crate::format::FORMAT_VERSION,
            active_generation: hex::encode(self.generation),
            partition: self.partition,
            committed_offset: self.store.committed_offset(),
            retention_floor: 0,
            checkpoint_path: self.latest_checkpoint.as_ref().map(|c| c.file_name.clone()),
            checkpoint_offset: self
                .latest_checkpoint
                .as_ref()
                .map(|c| c.offset)
                .unwrap_or(0),
            segments: self.journal.segment_refs(),
            state_digest: self.store.state_digest(),
        };
        write_manifest(&self.dir, &manifest)?;
        Ok(())
    }

    /// Journal a mutation using the partition-owned store. The producer ID,
    /// session epoch, partition and sequence identify an attempt. Retrying
    /// an identical cached mutation returns its original offset.
    ///
    /// A successful call can precede a group sync. Call [`Self::flush_wal`]
    /// when the next operation requires stable local storage.
    pub fn durable_write(
        &mut self,
        mutation: StateMutation,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        self.durable_write_with_payload(
            mutation,
            None,
            producer_id,
            session_epoch,
            sequence,
            ingest_ns,
            event_ns,
        )
    }

    /// Journal `mutation` plus the delivered message document (bookmark replay / restart).
    #[allow(clippy::too_many_arguments)]
    pub fn durable_write_with_payload(
        &mut self,
        mutation: StateMutation,
        payload: Option<serde_json::Value>,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        let extras = EntryExtras {
            payload,
            ..EntryExtras::default()
        };
        self.durable_write_entry(
            mutation,
            extras,
            producer_id,
            session_epoch,
            sequence,
            ingest_ns,
            event_ns,
        )
    }

    /// Journal `mutation` with its [`EntryExtras`] (document, previous version, TTL).
    #[allow(clippy::too_many_arguments)]
    pub fn durable_write_entry(
        &mut self,
        mutation: StateMutation,
        extras: EntryExtras,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        if self.journal_only {
            return Err(journal_only_error(
                "durable_write_entry is unavailable in journal-only mode",
            ));
        }
        let digest = if producer_id.starts_with(crate::extras::CLIENT_PRODUCER_PREFIX) {
            ProducerLedger::digest_mutation(&mutation)
        } else {
            String::new()
        };
        let key = ProducerKey {
            producer_id: producer_id.into(),
            session_epoch,
            partition: self.partition,
            sequence,
        };
        match self.ledger.lookup(&key, &digest) {
            ProducerLookup::Duplicate(off) => {
                // The ledger proves identity only. Preserve the durable retry
                // contract without overtaking an outstanding background job.
                if self.wal_sync_stats().synced_through < off {
                    self.flush_wal()?;
                }
                return Ok(WriteAck {
                    offset: off,
                    level: ReceiptLevel::Durable,
                });
            }
            ProducerLookup::SequenceConflict => {
                return Err(DurableError::Volts(VoltsError::Coded {
                    code: ErrorCode::VersionConflict,
                    message: "SEQUENCE_CONFLICT".into(),
                    retryable: false,
                }));
            }
            ProducerLookup::SequenceGap => {
                return Err(DurableError::Volts(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "SEQUENCE_GAP".into(),
                    retryable: true,
                }));
            }
            ProducerLookup::OutcomeUnknown => {
                return Err(DurableError::Producer("OUTCOME_UNKNOWN"));
            }
            ProducerLookup::New => {}
        }

        let offset = self.store.committed_offset() + 1;
        let outcome = match self.store.try_prepare(&mutation)? {
            Some(_) => JournalOutcome::Applied { row: None },
            None => JournalOutcome::NoOp,
        };
        let entry = JournalEntry {
            offset,
            ingest_ns,
            event_ns,
            producer_id: producer_id.into(),
            producer_seq: sequence,
            request_digest: digest.clone(),
            mutation,
            outcome: outcome.clone(),
            payload: extras.payload.or_else(|| {
                let encoded = extras.encoded.map(|e| e.as_str().into());
                encoded
                    .or(extras.payload_json)
                    .and_then(|t: std::sync::Arc<str>| serde_json::from_str(&t).ok())
            }),
            prev_version: extras.prev_version,
            expire_at_ns: extras.expire_at_ns,
        };
        // If the process stops after append and before publication, recovery
        // can still replay a complete record. A lost reply is ambiguous to
        // the producer. Only an applied outcome advances the live store.
        self.journal.append_entry(&entry)?;
        check(FailPoint::BeforePublish)?;
        if let JournalOutcome::Applied { .. } = &outcome {
            apply_entry_to_store(&mut self.store, &entry);
        }
        check(FailPoint::AfterPublish)?;
        self.published_offset = self.store.committed_offset();
        self.ledger.record(
            key,
            ProducerOutcome {
                offset,
                digest,
                duplicate_of: None,
            },
        );
        Ok(WriteAck {
            offset,
            level: ReceiptLevel::for_wal_offset(&self.wal_sync_stats(), offset),
        })
    }

    /// Append a mutation prepared by the external store owner at its next
    /// offset. The caller supplies fresh increasing producer sequences and
    /// handles duplicate detection. This path records an applied outcome
    /// and tracks producer progress without keeping a second live store.
    #[allow(clippy::too_many_arguments)]
    pub fn append_applied(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        extras: EntryExtras,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        self.append_applied_ref(
            offset,
            &mutation,
            &extras,
            producer_id,
            session_epoch,
            sequence,
            ingest_ns,
            event_ns,
        )
    }

    /// [`DurablePartition::append_applied`] without taking ownership: the entry is encoded
    /// straight from the caller's mutation and its pre-serialized document
    /// ([`EntryExtras::encoded`]). Journal-only entries carry no request digest (no
    /// producer lookup ever reads it) and only the producer high-water is tracked.
    #[allow(clippy::too_many_arguments)]
    pub fn append_applied_ref(
        &mut self,
        offset: u64,
        mutation: &StateMutation,
        extras: &EntryExtras,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        self.append_applied_journal(
            offset,
            mutation,
            extras,
            producer_id,
            session_epoch,
            sequence,
            ingest_ns,
            event_ns,
            None,
        )?;
        Ok(WriteAck {
            offset,
            level: ReceiptLevel::for_wal_offset(&self.wal_sync_stats(), offset),
        })
    }

    /// Journal-only append without building a [`WriteAck`]. Callers that compute receipt
    /// level separately (the broker inside a WAL batch) should use this path.
    #[allow(clippy::too_many_arguments)]
    pub fn append_applied_journal(
        &mut self,
        offset: u64,
        mutation: &StateMutation,
        extras: &EntryExtras,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
        precomputed_request_digest: Option<&str>,
    ) -> Result<(), DurableError> {
        if !self.journal_only {
            return Err(journal_only_error(
                "append_applied requires journal-only mode",
            ));
        }
        if offset != self.published_offset + 1 {
            return Err(DurableError::Volts(VoltsError::Coded {
                code: ErrorCode::SequenceGap,
                message: format!(
                    "journal at offset {}, append at {offset}",
                    self.published_offset
                ),
                retryable: false,
            }));
        }
        let invalid = |e: serde_json::Error| DurableError::Io(std::io::Error::other(e));
        let checked;
        let payload = match (&extras.encoded, &extras.payload_json, &extras.payload) {
            (Some(doc), ..) => Some(doc),
            (None, Some(text), _) => {
                checked = EncodedJson::parse(text.clone()).map_err(invalid)?;
                Some(&checked)
            }
            (None, None, Some(doc)) => {
                checked = EncodedJson::encode(doc).map_err(invalid)?;
                Some(&checked)
            }
            (None, None, None) => None,
        };
        let computed_digest;
        let request_digest: &str = if producer_id.starts_with(crate::extras::CLIENT_PRODUCER_PREFIX)
        {
            match precomputed_request_digest {
                Some(d) => d,
                None => {
                    computed_digest = ProducerLedger::digest_mutation(mutation);
                    &computed_digest
                }
            }
        } else {
            ""
        };
        let entry = JournalEntryRef {
            head: EntryHead {
                offset,
                ingest_ns,
                event_ns,
                producer_id,
                producer_seq: sequence,
                request_digest,
                mutation,
                outcome: &JournalOutcome::Applied { row: None },
            },
            payload,
            prev_version: extras.prev_version,
            expire_at_ns: extras.expire_at_ns,
        };
        self.journal
            .append_with(offset, |out| entry.encode_into(out))?;
        check(FailPoint::BeforePublish)?;
        check(FailPoint::AfterPublish)?;
        self.published_offset = offset;
        match &mut self.journal_only_high_water {
            Some((lane, hw))
                if lane.producer_id == producer_id && lane.session_epoch == session_epoch =>
            {
                *hw = (*hw).max(sequence);
            }
            slot => {
                *slot = Some((
                    ProducerKey {
                        producer_id: producer_id.into(),
                        session_epoch,
                        partition: self.partition,
                        sequence: 0,
                    },
                    sequence,
                ));
            }
        }
        Ok(())
    }

    /// Commit one prevalidated owner transaction. The final offset is visible
    /// to receipt observers only after a successful flush and local sync.
    pub fn append_transaction(&mut self, entries: &[JournalEntry]) -> Result<(), DurableError> {
        if !self.journal_only
            || entries.first().map(|e| e.offset) != self.published_offset.checked_add(1)
        {
            return Err(journal_only_error(
                "expected the next journal-only transaction",
            ));
        }
        self.journal.append_transaction(entries)?;
        self.published_offset = entries.last().unwrap().offset;
        Ok(())
    }

    /// Hold appended entries in memory until [`DurablePartition::write_buffered`] so a run
    /// of appends costs one `write`. Callers must write before acknowledging any of them.
    pub fn set_deferred_writes(&mut self, on: bool) -> Result<(), DurableError> {
        Ok(self.journal.set_deferred_writes(on)?)
    }

    /// Write deferred entries to the WAL file (one `write`, no fsync). After a failure the
    /// journal refuses further appends.
    pub fn write_buffered(&mut self) -> Result<(), DurableError> {
        Ok(self.journal.write_buffered()?)
    }

    fn high_water(&self) -> Vec<(ProducerKey, u64)> {
        let mut hw = self.ledger.export_high_water();
        if let Some((lane, seq)) = &self.journal_only_high_water {
            match hw.iter_mut().find(|(k, _)| k == lane) {
                Some((_, v)) => *v = (*v).max(*seq),
                None => hw.push((lane.clone(), *seq)),
            }
        }
        hw
    }

    /// Snapshot the partition-owned store, prune older cuts and refresh
    /// the manifest. Set `retain` to zero to keep every installed cut.
    pub fn checkpoint(&mut self, retain: usize) -> Result<u64, DurableError> {
        if self.journal_only {
            return Err(journal_only_error(
                "checkpoint is unavailable in journal-only mode",
            ));
        }
        let cut = self.store.committed_offset();
        let path = write_checkpoint(&self.dir, &self.store, &self.ledger, cut)?;
        let file_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| format!("checkpoint-{cut}.snap"));
        self.latest_checkpoint = Some(LatestCheckpoint {
            offset: cut,
            file_name,
        });
        prune_checkpoints(&self.dir, retain)?;
        self.persist_manifest()?;
        Ok(cut)
    }

    /// Bound the store's replay history after a write. The floor is recorded so a
    /// WAL-tailing shadow store can apply the same trimming (see [`shadow_checkpoint_job`]).
    /// Key-cap evictions are journaled `Evict` entries, so both stores apply them as writes.
    pub fn trim(&mut self, retention_floor: u64) {
        if !self.journal_only {
            self.store.prune_history_before(retention_floor);
        }
        self.trim_floor = self.trim_floor.max(retention_floor);
    }

    /// Capture only the cut and bounded metadata; the store itself is rebuilt from the WAL
    /// outside the lock by [`shadow_checkpoint_job`].
    pub fn begin_shadow_checkpoint(&mut self) -> ShadowCut {
        // The shadow is advanced from the WAL file, so deferred entries must be on it.
        let _ = self.journal.write_buffered();
        ShadowCut {
            dir: self.dir.clone(),
            high_water: self.high_water(),
            cut: self.committed_offset(),
            floor: self.trim_floor,
        }
    }

    /// Capture state for a checkpoint written outside the partition lock. Not available in
    /// journal-only mode, where `store` is empty (use [`rebuild_shadow`] instead).
    pub fn begin_checkpoint(&self) -> CheckpointJob {
        debug_assert!(!self.journal_only, "begin_checkpoint in journal-only mode");
        CheckpointJob {
            dir: self.dir.clone(),
            store: self.store.clone(),
            extras: None,
            high_water: self.ledger.export_high_water(),
            cut: self.store.committed_offset(),
            wal_cursor: None,
        }
    }

    /// Install a checkpoint produced by [`CheckpointJob::write`] and run its file cleanup.
    pub fn finish_checkpoint(
        &mut self,
        written: WrittenCheckpoint,
        retain: usize,
    ) -> Result<(), DurableError> {
        self.install_checkpoint(written, retain).run()
    }

    /// Record a written checkpoint as the newest one without touching the filesystem.
    /// The returned cleanup (prune older checkpoints, write the manifest, compact the WAL)
    /// does directory scans, unlinks and fsyncs, so callers holding the partition behind a
    /// lock run it after releasing that lock.
    pub fn install_checkpoint(
        &mut self,
        written: WrittenCheckpoint,
        retain: usize,
    ) -> CheckpointCleanup {
        let mut cleanup = CheckpointCleanup {
            dir: self.dir.clone(),
            retain,
            manifest: None,
            compact: None,
        };
        // Workers can finish out of order. A late older result must not
        // roll the manifest back or schedule cleanup against a stale cut.
        if self
            .latest_checkpoint
            .as_ref()
            .is_some_and(|c| c.offset > written.cut)
        {
            return cleanup;
        }
        self.latest_checkpoint = Some(LatestCheckpoint {
            offset: written.cut,
            file_name: written.file_name,
        });
        cleanup.manifest = Some(Manifest {
            format_version: crate::format::FORMAT_VERSION,
            active_generation: hex::encode(self.generation),
            partition: self.partition,
            committed_offset: written.cut,
            retention_floor: 0,
            checkpoint_path: self.latest_checkpoint.as_ref().map(|c| c.file_name.clone()),
            checkpoint_offset: written.cut,
            segments: self.journal.segment_refs(),
            state_digest: written.digest,
        });
        // Without the documents and deadlines in a snapshot, a restart
        // may need records older than the snapshot's own cut.
        if written.has_extras && self.wal_retain_entries > 0 {
            cleanup.compact = Some(CompactPlan {
                active: self.journal.active_segment_path().to_path_buf(),
                horizon: self
                    .committed_offset()
                    .saturating_sub(self.wal_retain_entries),
            });
        }
        cleanup
    }

    pub fn latest_checkpoint(&self) -> Option<&LatestCheckpoint> {
        self.latest_checkpoint.as_ref()
    }

    pub fn state_digest(&self) -> String {
        self.store.state_digest()
    }
}

/// Filesystem work left by [`DurablePartition::install_checkpoint`].
#[must_use = "run the cleanup, or older checkpoints and WAL segments are never deleted"]
pub struct CheckpointCleanup {
    dir: PathBuf,
    retain: usize,
    manifest: Option<Manifest>,
    compact: Option<CompactPlan>,
}

struct CompactPlan {
    /// The active segment when the checkpoint was installed: it and every later segment
    /// are kept (one may have rotated since, and the new one may still owe its fsync).
    active: PathBuf,
    /// Offsets at or below this are outside the bookmark-replay horizon.
    horizon: u64,
}

impl CheckpointCleanup {
    /// Prune older checkpoints, write the manifest, then delete sealed segments that every
    /// retained checkpoint covers and that fall outside the bookmark-replay horizon.
    /// Concurrent cleanups of one partition directory must be serialized by the caller.
    pub fn run(self) -> Result<(), DurableError> {
        let Some(manifest) = self.manifest else {
            return Ok(());
        };
        prune_checkpoints(&self.dir, self.retain)?;
        write_manifest(&self.dir, &manifest)?;
        if let Some(plan) = self.compact {
            if let Some(oldest_cut) = checkpoints_newest_first(&self.dir).last().map(|c| c.0) {
                // Recovery from the oldest fallback and readers within
                // the replay horizon each impose a lower bound on history.
                // Delete only the prefix that both allow us to discard.
                crate::journal::compact_sealed_segments(
                    &self.dir,
                    &plan.active,
                    oldest_cut.min(plan.horizon),
                )?;
            }
        }
        Ok(())
    }
}

/// Point-in-time partition state to checkpoint without blocking writers.
pub struct CheckpointJob {
    dir: PathBuf,
    store: OwnerStore,
    extras: Option<RowExtras>,
    high_water: Vec<(ProducerKey, u64)>,
    pub cut: u64,
    wal_cursor: Option<WalScanCursor>,
}

/// Newest readable checkpoint in `dir` with its extras filled in (rebuilt from the WAL
/// for legacy checkpoints), for bootstrapping a replica.
pub fn load_newest_snapshot(dir: &Path) -> Result<Option<SnapshotBody>, DurableError> {
    let checkpoints = checkpoints_newest_first(dir);
    for (_, cp) in &checkpoints {
        let Ok(mut body) = load_checkpoint(cp) else {
            continue;
        };
        if body.extras.is_none() {
            body.extras = Some(rebuild_extras(dir, &checkpoints, body.cut_offset)?);
        }
        return Ok(Some(body));
    }
    Ok(None)
}

/// Shadow store for the next checkpoint of the partition in `dir`, rebuilt from its newest
/// checkpoint (or empty, replaying the whole WAL) when no in-memory shadow is available.
pub fn rebuild_shadow(dir: &Path) -> Result<ShadowState, DurableError> {
    Ok(match load_newest_snapshot(dir)? {
        Some(body) => ShadowState {
            store: body.store,
            extras: body.extras,
            wal_cursor: None,
        },
        None => ShadowState {
            store: OwnerStore::default(),
            extras: Some(RowExtras::default()),
            wal_cursor: None,
        },
    })
}

/// Extras as of `cut` for a checkpoint that lacks them: start from the newest older
/// checkpoint that has extras (its WAL suffix is retained) or replay the WAL from 0.
fn rebuild_extras(
    dir: &Path,
    checkpoints: &[(u64, PathBuf)],
    cut: u64,
) -> Result<RowExtras, DurableError> {
    let (mut extras, from) = checkpoints
        .iter()
        .filter(|(off, _)| *off <= cut)
        .find_map(|(_, cp)| {
            let body = load_checkpoint(cp).ok()?;
            Some((body.extras?, body.cut_offset))
        })
        .unwrap_or_default();
    if cut > from {
        scan_entries_after(dir, from, cut, |entry| {
            extras.apply(&entry);
            true
        })?;
    }
    Ok(extras)
}

/// A store (plus extras, when tracked) kept equal to the partition at some earlier offset
/// and advanced from the WAL for the next checkpoint.
#[derive(Debug, Clone)]
pub struct ShadowState {
    pub store: OwnerStore,
    pub extras: Option<RowExtras>,
    pub wal_cursor: Option<WalScanCursor>,
}

/// Cut metadata for a checkpoint built from a shadow store (see [`shadow_checkpoint_job`]).
pub struct ShadowCut {
    dir: PathBuf,
    high_water: Vec<(ProducerKey, u64)>,
    pub cut: u64,
    floor: u64,
}

/// Advance `shadow` (a store equal to the partition store at some earlier offset) to the
/// cut by replaying journal entries, applying the same trimming the live store gets after
/// every write. Runs without the partition lock.
pub fn shadow_checkpoint_job(
    shadow: ShadowState,
    cut: ShadowCut,
) -> Result<CheckpointJob, DurableError> {
    let ShadowState {
        store: mut shadow,
        mut extras,
        wal_cursor,
    } = shadow;
    // A checkpoint needs rows, versions and extras; replay history comes from the WAL.
    if shadow.keeps_history() {
        shadow.disable_history();
    }
    let from = shadow.committed_offset();
    let mut next_cursor = wal_cursor.filter(|c| c.last_offset == from);
    if from < cut.cut {
        let (_, cursor) =
            scan_entries_after_cursor(&cut.dir, next_cursor.take(), from, cut.cut, |entry| {
                if matches!(entry.outcome, JournalOutcome::Applied { .. }) {
                    apply_entry_to_store(&mut shadow, &entry);
                    if let Some(x) = extras.as_mut() {
                        x.apply(&entry);
                    }
                }
                true
            })?;
        next_cursor = Some(cursor);
    }
    shadow.prune_history_before(cut.floor);
    let reached = shadow.committed_offset();
    if reached != cut.cut {
        return Err(DurableError::ShadowGap {
            reached,
            cut: cut.cut,
        });
    }
    Ok(CheckpointJob {
        dir: cut.dir,
        store: shadow,
        extras,
        high_water: cut.high_water,
        cut: cut.cut,
        wal_cursor: next_cursor,
    })
}

/// File published by a checkpoint worker. Pass this back to the partition
/// owner to update its latest cut and schedule cleanup under the current
/// retention policy.
pub struct WrittenCheckpoint {
    pub cut: u64,
    pub file_name: String,
    pub digest: String,
    /// Whether the checkpoint carries [`RowExtras`], so the WAL behind it may be compacted.
    pub has_extras: bool,
}

impl CheckpointJob {
    /// Serialize and rename the captured state without holding the writer
    /// lock. The owner still needs to call [`DurablePartition::install_checkpoint`]
    /// or [`DurablePartition::finish_checkpoint`] to update its bookkeeping.
    pub fn write(&self) -> Result<WrittenCheckpoint, DurableError> {
        let written = write_checkpoint_with_high_water(
            &self.dir,
            &self.store,
            &self.high_water,
            self.extras.as_ref(),
            self.cut,
        )?;
        let file_name = written
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| format!("checkpoint-{}.snap", self.cut));
        Ok(WrittenCheckpoint {
            cut: self.cut,
            file_name,
            digest: written.digest,
            has_extras: self.extras.is_some(),
        })
    }

    /// The checkpointed state, reusable as the next shadow.
    pub fn into_shadow(self) -> ShadowState {
        ShadowState {
            store: self.store,
            extras: self.extras,
            wal_cursor: self.wal_cursor,
        }
    }
}

/// Delete checkpoint and manifest temp files a crash left before their rename. The
/// partition directory is locked by its owner, so no writer is producing them.
fn remove_stale_temp_files(dir: &Path) {
    for ent in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = ent.file_name();
        let name = name.to_string_lossy();
        let stale = (name.starts_with(".checkpoint-") && name.ends_with(".tmp"))
            || name == "manifest.json.tmp";
        if stale {
            let _ = std::fs::remove_file(ent.path());
        }
    }
}

fn journal_only_error(message: &str) -> DurableError {
    DurableError::Volts(VoltsError::Coded {
        code: ErrorCode::Unsupported,
        message: message.into(),
        retryable: false,
    })
}

pub fn generation_from_str(s: &str) -> [u8; 16] {
    let h = Sha256::digest(s.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&h[..16]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::count_checkpoints;
    use serde_json::json;
    use tempfile::TempDir;
    use volts_model::OrderRow;

    #[test]
    fn duplicate_durable_receipt_requires_synced_original() {
        let dir = TempDir::new().unwrap();
        let mut part = DurablePartition::open(dir.path(), [7; 16]).unwrap();
        part.configure_group_commit(1 << 20);
        part.set_deferred_writes(true).unwrap();
        let submit = |p: &mut DurablePartition| {
            p.durable_write(
                StateMutation::Replace(OrderRow {
                    key: "one".into(),
                    ..Default::default()
                }),
                "retry",
                1,
                1,
                1,
                1,
            )
        };
        assert_eq!(submit(&mut part).unwrap().level, ReceiptLevel::Applied);
        let retry = submit(&mut part).unwrap();
        assert_eq!((retry.offset, retry.level), (1, ReceiptLevel::Durable));
        assert_eq!(part.wal_sync_stats().synced_through, 1);
        drop(part);
        let restored = DurablePartition::open(dir.path(), [7; 16]).unwrap();
        assert_eq!(restored.committed_offset(), 1);
    }

    #[test]
    fn failed_sync_cannot_be_bypassed_by_duplicate() {
        let dir = TempDir::new().unwrap();
        let mut part = DurablePartition::open(dir.path(), [7; 16]).unwrap();
        part.configure_group_commit(1 << 20);
        part.set_background_wal_sync(true);
        let submit = |p: &mut DurablePartition| {
            p.durable_write(
                StateMutation::Replace(OrderRow {
                    key: "one".into(),
                    ..Default::default()
                }),
                "retry",
                1,
                1,
                1,
                1,
            )
        };
        assert_eq!(submit(&mut part).unwrap().level, ReceiptLevel::Written);
        let job = part
            .take_idle_wal_sync(std::time::Duration::ZERO)
            .unwrap()
            .unwrap();
        assert!(submit(&mut part).is_err());
        part.complete_wal_sync(job.through, Err(std::io::Error::other("failed sync")));
        assert!(submit(&mut part).is_err());
        assert_eq!(part.wal_sync_stats().synced_through, 0);
    }

    #[test]
    fn many_writes_without_checkpoint_do_not_create_snaps() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("cp-test");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        for i in 0..1500u64 {
            let row = OrderRow {
                key: format!("k{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write(StateMutation::Replace(row), "test", 1, i + 1, i, i)
                .expect("write");
        }
        assert_eq!(
            count_checkpoints(dir.path()).expect("count"),
            0,
            "journal-only writes must not create checkpoint snapshots"
        );
    }

    #[test]
    fn segment_headers_name_their_first_entry_and_compaction_respects_floor() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("heads");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.set_wal_segment_bytes(400);
        for i in 0..60u64 {
            let row = OrderRow {
                key: format!("k{}", i % 5),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write(StateMutation::Replace(row), "test", 1, i + 1, i, i)
                .expect("write");
        }
        part.flush_wal().expect("flush");
        let mut firsts = Vec::new();
        for path in crate::journal::sorted_segments(dir.path()).expect("segments") {
            let mut seen = None;
            let single = TempDir::new().expect("tmpdir");
            std::fs::copy(&path, single.path().join(path.file_name().unwrap())).expect("copy");
            crate::journal::scan_entries_after(single.path(), 0, u64::MAX, |e| {
                seen.get_or_insert(e.offset);
                false
            })
            .expect("scan");
            firsts.extend(seen);
        }
        assert!(firsts.len() > 3, "{firsts:?}");
        let heads: Vec<u64> = crate::journal::segment_heads(dir.path())
            .expect("heads")
            .into_iter()
            .map(|(_, first)| first)
            .collect();
        assert_eq!(heads[..firsts.len()], firsts[..]);

        let floor = firsts[2];
        assert_eq!(part.journal.compact_through(floor).expect("compact"), 2);
        assert_eq!(part.wal_earliest_offset(), Some(firsts[2]));
        drop(part);
        let part = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(part.store.committed_offset(), 60);
    }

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
    fn wal_tailer_builds_repl_envelope_and_resumes_live_tail() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("repl-env");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..3);
        let mut tail = crate::journal::WalTailer::new(dir.path(), 0);
        let mut msg = String::new();
        let n = tail
            .poll_repl_envelope("orders", 1, 8, 1 << 20, &mut msg)
            .expect("poll");
        assert_eq!(n, 3);
        assert!(msg.starts_with("{\"op\":\"REPL_ENTRIES\""));
        write_rows(&mut part, 3..5);
        msg.clear();
        let n2 = tail
            .poll_repl_envelope("orders", 1, 8, 1 << 20, &mut msg)
            .expect("poll2");
        assert_eq!(n2, 2);
        assert_eq!(tail.last_offset(), 5);
    }

    #[test]
    fn wal_tailer_follows_rotation_and_reports_gaps() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("tail");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.set_wal_segment_bytes(400);
        let mut tail = crate::journal::WalTailer::new(dir.path(), 0);
        assert!(tail.poll(100).expect("empty").is_empty());
        let mut seen = Vec::new();
        for chunk in 0..6u64 {
            write_rows(&mut part, chunk * 10..chunk * 10 + 10);
            loop {
                let got = tail.poll(7).expect("poll");
                if got.is_empty() {
                    break;
                }
                seen.extend(got.into_iter().map(|e| e.offset));
            }
        }
        assert_eq!(seen, (1..=60).collect::<Vec<_>>());
        assert_eq!(tail.last_offset(), 60);

        part.journal.compact_through(40).expect("compact");
        let earliest = part.wal_earliest_offset().expect("earliest");
        let gap = crate::journal::WalTailer::new(dir.path(), 0)
            .poll(10)
            .expect_err("gap");
        assert_eq!(gap.needed, 1);
        assert_eq!(gap.earliest, earliest);
        write_rows(&mut part, 60..65);
        let got = tail.poll(100).expect("after compaction");
        assert_eq!(got.first().map(|e| e.offset), Some(61));
        assert_eq!(got.len(), 5);
    }

    #[test]
    fn journal_only_appends_recover_the_same_state_as_applied_writes() {
        let gen = generation_from_str("journal-only");
        let (applied_dir, journal_dir) =
            (TempDir::new().expect("tmp"), TempDir::new().expect("tmp"));
        let mut applied = DurablePartition::open(applied_dir.path(), gen).expect("open");
        write_rows(&mut applied, 0..40);
        let mut journal = DurablePartition::open(journal_dir.path(), gen).expect("open");
        let taken = journal.enter_journal_only();
        assert_eq!(taken.committed_offset(), 0);
        assert!(journal.is_journal_only());
        for i in 0..40u64 {
            let row = OrderRow {
                key: format!("k{}", i % 5),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            journal
                .append_applied(
                    i + 1,
                    StateMutation::Replace(row),
                    EntryExtras::default(),
                    "test",
                    1,
                    i + 1,
                    i,
                    i,
                )
                .expect("append");
        }
        assert_eq!(journal.committed_offset(), 40);
        let gap = journal.append_applied(
            42,
            StateMutation::Delete { key: "k1".into() },
            EntryExtras::default(),
            "test",
            1,
            42,
            0,
            0,
        );
        assert!(gap.is_err(), "offsets must be contiguous");
        let row = OrderRow {
            key: "k9".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        };
        assert!(journal
            .durable_write(StateMutation::Replace(row), "test", 1, 99, 0, 0)
            .is_err());
        drop((applied, journal));

        let applied = DurablePartition::open(applied_dir.path(), gen).expect("reopen");
        let journal = DurablePartition::open(journal_dir.path(), gen).expect("reopen");
        assert_eq!(journal.store.committed_offset(), 40);
        assert_eq!(journal.store.primary, applied.store.primary);
    }

    fn wal_entries(dir: &std::path::Path) -> Vec<JournalEntry> {
        let mut out = Vec::new();
        crate::journal::scan_entries_after(dir, 0, u64::MAX, |e| {
            out.push(e);
            true
        })
        .expect("scan");
        out
    }

    fn journal_only_row(i: u64) -> StateMutation {
        StateMutation::Replace(OrderRow {
            key: format!("k{}", i % 5),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(i as i64),
        })
    }

    #[test]
    fn deferred_appends_reach_the_wal_only_when_written() {
        let gen = generation_from_str("deferred");
        let (eager_dir, batch_dir) = (TempDir::new().expect("tmp"), TempDir::new().expect("tmp"));
        let mut eager = DurablePartition::open(eager_dir.path(), gen).expect("open");
        eager.enter_journal_only();
        let mut batch = DurablePartition::open(batch_dir.path(), gen).expect("open");
        batch.enter_journal_only();
        batch.set_deferred_writes(true).expect("defer");
        let doc = std::sync::Arc::<str>::from(r#"{"orderId":"k0","px":1.5}"#);
        for i in 0..30u64 {
            let extras = EntryExtras {
                payload: Some(serde_json::from_str(&doc).unwrap()),
                prev_version: Some(i),
                ..EntryExtras::default()
            };
            let by_ref = EntryExtras {
                payload: None,
                payload_json: Some(doc.clone()),
                ..extras.clone()
            };
            eager
                .append_applied(i + 1, journal_only_row(i), extras, "t", 1, i + 1, i, i)
                .expect("append");
            batch
                .append_applied_ref(i + 1, &journal_only_row(i), &by_ref, "t", 1, i + 1, i, i)
                .expect("append");
            if i == 19 {
                batch.write_buffered().expect("write");
            }
        }
        // Entries 21..=30 are still buffered: a crash now (simulated by reading the
        // directory) loses only those, which the caller has not acknowledged.
        let on_disk = wal_entries(batch_dir.path());
        assert_eq!(on_disk.last().map(|e| e.offset), Some(20));
        let cut = batch.begin_shadow_checkpoint();
        assert_eq!(
            cut.high_water.iter().map(|(_, v)| *v).max(),
            Some(30),
            "the cut carries the journal-only producer high-water"
        );
        let on_disk = wal_entries(batch_dir.path());
        assert_eq!(
            on_disk.len(),
            30,
            "a checkpoint cut writes deferred entries first"
        );
        let eager_disk = wal_entries(eager_dir.path());
        for (a, b) in eager_disk.iter().zip(&on_disk) {
            assert_eq!(a.mutation, b.mutation);
            assert_eq!(a.payload, b.payload);
            assert_eq!(a.prev_version, b.prev_version);
        }
        drop((eager, batch));
        let eager = DurablePartition::open(eager_dir.path(), gen).expect("reopen");
        let batch = DurablePartition::open(batch_dir.path(), gen).expect("reopen");
        assert_eq!(batch.store.committed_offset(), 30);
        assert_eq!(batch.store.primary, eager.store.primary);
    }

    #[test]
    fn replayed_documents_match_the_decoded_journal() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("docs");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        let docs = [
            ("k0", Some(json!({"b": 2, "a": [1, "x\"y"], "px": 1.5}))),
            ("k1", None),
            ("k2", Some(json!({"u": "Ã©\n"}))),
            ("k0", Some(json!({"v": -3, "nested": {"z": null}}))),
        ];
        for (i, (key, doc)) in docs.into_iter().enumerate() {
            let i = i as u64;
            let row = OrderRow {
                key: key.into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write_with_payload(StateMutation::Replace(row), doc, "t", 1, i + 1, i, i)
                .expect("write");
        }
        part.flush_wal().expect("flush");
        drop(part);

        let mut decoded = RowExtras::default();
        scan_entries_after(dir.path(), 0, u64::MAX, |entry| {
            decoded.apply(&entry);
            true
        })
        .expect("scan");
        let mut reopened = DurablePartition::open(dir.path(), gen).expect("reopen");
        let replayed = reopened.take_recovered_extras();
        assert_eq!(replayed.docs.len(), 2);
        assert_eq!(replayed.docs, decoded.docs);
        assert_eq!(replayed.docs["k0"], r#"{"nested":{"z":null},"v":-3}"#);
    }

    #[test]
    fn snapshot_with_an_atomic_receipt_requires_the_upgraded_reader() {
        let dir = TempDir::new().unwrap();
        let target = generation_from_str("atomic-install");
        let mut lane = DurablePartition::open(dir.path(), target).unwrap();
        write_rows(&mut lane, 0..2);
        let mut extras = RowExtras::default();
        extras
            .producers
            .record("dealer", 1, 2, "k1", "txn1:receipt");
        let store = lane.store.clone();
        lane.install_snapshot(&store, &extras).unwrap();
        drop(lane);
        let path = crate::journal::sorted_segments(dir.path())
            .unwrap()
            .pop()
            .unwrap();
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            crate::format::TRANSACTION_VERSION
        );
        let restored = DurablePartition::open(dir.path(), target).unwrap();
        assert_eq!(restored.committed_offset(), 2);
        assert_eq!(
            restored.recovered_extras().unwrap().producers,
            extras.producers
        );
    }

    #[test]
    fn installed_snapshot_survives_reopen_and_continues_offsets() {
        let src = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("snap");
        let mut primary = DurablePartition::open(src.path(), gen).expect("open");
        write_rows(&mut primary, 0..20);
        let mut extras = RowExtras::default();
        extras.docs.insert("k1".into(), r#"{"px":1}"#.into());

        let dst = TempDir::new().expect("tmpdir");
        let mut replica = DurablePartition::open(dst.path(), gen).expect("open");
        write_rows(&mut replica, 0..3);
        replica
            .install_snapshot(&primary.store, &extras)
            .expect("install");
        assert_eq!(replica.store.committed_offset(), 20);
        write_rows(&mut replica, 20..22);
        replica.flush_wal().expect("flush");
        assert_eq!(replica.wal_earliest_offset(), Some(21));
        drop(replica);

        let mut reopened = DurablePartition::open(dst.path(), gen).expect("reopen");
        assert_eq!(reopened.store.committed_offset(), 22);
        assert_eq!(reopened.store.primary.len(), 5);
        assert_eq!(reopened.take_recovered_extras().docs.len(), 1);
        let snap = load_newest_snapshot(dst.path())
            .expect("load")
            .expect("some");
        assert_eq!(snap.cut_offset, 20);
    }

    #[test]
    fn checkpoint_retention_keeps_newest_k() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("retain");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        for round in 0..5u64 {
            let row = OrderRow {
                key: format!("r{round}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(round as i64),
            };
            part.durable_write(
                StateMutation::Replace(row),
                "test",
                1,
                round + 1,
                round,
                round,
            )
            .expect("write");
            part.checkpoint(2).expect("checkpoint");
        }
        assert_eq!(
            count_checkpoints(dir.path()).expect("count"),
            2,
            "retain=2 should leave only two checkpoint files"
        );
    }

    #[test]
    fn background_wal_sync_hands_off_rotated_segments() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("bg-sync");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.configure_group_commit(64 * 1024 * 1024);
        part.set_background_wal_sync(true);
        let idle = std::time::Duration::from_secs(3_600);
        assert!(part.take_idle_wal_sync(idle).expect("take").is_none());
        let filler = "x".repeat(2_048);
        let writes = 4_500u64;
        for i in 0..writes {
            let row = OrderRow {
                key: format!("k{}", i % 100),
                ..OrderRow::default()
            };
            part.durable_write_with_payload(
                StateMutation::Replace(row),
                Some(serde_json::json!({ "pad": filler })),
                "test",
                1,
                i + 1,
                i,
                i,
            )
            .expect("write");
        }
        let job = part.take_idle_wal_sync(idle).expect("take").expect("owed");
        assert!(job.files.len() >= 2, "rotated segment plus live segment");
        assert_eq!(job.through, writes);
        let stats = part.wal_sync_stats();
        assert_eq!(
            (
                stats.submitted_through,
                stats.synced_through,
                stats.in_flight
            ),
            (writes, 0, true)
        );
        job.run().expect("sync");
        part.complete_wal_sync(job.through, Ok(()));
        assert!(part.take_idle_wal_sync(idle).expect("take").is_none());
        let stats = part.wal_sync_stats();
        assert_eq!(stats.synced_through, writes);
        assert_eq!(stats.oldest_unsynced_ms, None);
        assert_eq!(stats.background_syncs, 1);
        drop(part);
        let reopened = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(reopened.store.committed_offset(), writes);
    }

    fn write_n(part: &mut DurablePartition, from: u64, n: u64, pad: usize) {
        let filler = "x".repeat(pad);
        for i in from..from + n {
            let row = OrderRow {
                key: format!("k{}", i % 10),
                ..OrderRow::default()
            };
            part.durable_write_with_payload(
                StateMutation::Replace(row),
                Some(serde_json::json!({ "pad": filler })),
                "test",
                1,
                i + 1,
                i,
                i,
            )
            .expect("write");
        }
    }

    fn assert_wal_receipt_version_matches_progress(part: &DurablePartition) {
        let progress = part.wal_receipt_progress();
        assert_eq!(
            part.wal_receipt_version(),
            progress.version,
            "token must match snapshot version (synced_through={})",
            progress.stats.synced_through
        );
    }

    #[test]
    fn wal_receipt_version_tracks_receipt_progress_token() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-receipt-ver");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        assert_wal_receipt_version_matches_progress(&part);

        write_rows(&mut part, 0..5);
        assert_wal_receipt_version_matches_progress(&part);

        part.set_wal_segment_bytes(400);
        write_rows(&mut part, 5..25);
        assert_wal_receipt_version_matches_progress(&part);

        part.flush_wal().expect("flush");
        assert_wal_receipt_version_matches_progress(&part);

        part.configure_group_commit(64 * 1024 * 1024);
        part.set_background_wal_sync(true);
        write_n(&mut part, 25, 5, 64);
        let job = part
            .take_idle_wal_sync(std::time::Duration::ZERO)
            .unwrap()
            .expect("owed");
        assert_wal_receipt_version_matches_progress(&part);
        job.run().unwrap();
        part.complete_wal_sync(job.through, Ok(()));
        assert_wal_receipt_version_matches_progress(&part);

        part.fence_wal("unit-test".into());
        assert_wal_receipt_version_matches_progress(&part);
    }

    #[test]
    fn background_wal_sync_tracks_submitted_and_synced_offsets() {
        let dir = TempDir::new().expect("tmpdir");
        let mut part = DurablePartition::open(dir.path(), generation_from_str("offs")).unwrap();
        part.configure_group_commit(4 * 1024);
        part.set_background_wal_sync(true);
        let now = std::time::Duration::ZERO;
        assert!(
            part.take_idle_wal_sync(now).unwrap().is_none(),
            "empty jobs are skipped"
        );
        write_n(&mut part, 0, 3, 256);
        let stats = part.wal_sync_stats();
        assert_eq!((stats.appended_through, stats.synced_through), (3, 0));
        assert!(stats.oldest_unsynced_ms.is_some());
        let job = part.take_idle_wal_sync(now).unwrap().expect("owed");
        assert_eq!(job.through, 3);
        // One job per journal: a second is not handed out while the first is in flight.
        write_n(&mut part, 3, 2, 256);
        assert!(part.take_idle_wal_sync(now).unwrap().is_none());
        assert_eq!(part.wal_sync_stats().submitted_through, 3);
        // A delayed job lets unsynced bytes cross the backstop: the writer syncs inline.
        write_n(&mut part, 5, 40, 1_024);
        let stats = part.wal_sync_stats();
        assert_eq!(
            (stats.synced_through, stats.inline_syncs),
            (0, 0),
            "inline must not overtake background job holding retired segments"
        );
        job.run().unwrap();
        part.complete_wal_sync(job.through, Ok(()));
        let stats = part.wal_sync_stats();
        assert_eq!(stats.synced_through, 3);
        assert!(!stats.in_flight);
        part.flush_wal().unwrap();
        assert_eq!(part.wal_sync_stats().synced_through, 45);
        assert!(
            part.take_idle_wal_sync(now).unwrap().is_none(),
            "nothing owed"
        );
    }

    #[test]
    fn a_failed_background_sync_fences_the_journal() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("fence");
        let mut part = DurablePartition::open(dir.path(), gen).unwrap();
        part.configure_group_commit(64 * 1024 * 1024);
        part.set_background_wal_sync(true);
        write_n(&mut part, 0, 5, 64);
        let job = part
            .take_idle_wal_sync(std::time::Duration::ZERO)
            .unwrap()
            .unwrap();
        part.complete_wal_sync(job.through, Err(std::io::Error::other("EIO")));
        let stats = part.wal_sync_stats();
        assert_eq!(stats.sync_failures, 1);
        assert_eq!(stats.synced_through, 0);
        assert!(stats.fenced.as_deref().unwrap().contains("EIO"));
        let row = OrderRow {
            key: "late".into(),
            ..OrderRow::default()
        };
        assert!(part
            .durable_write_with_payload(StateMutation::Replace(row), None, "t", 1, 6, 5, 5)
            .is_err());
        assert!(part.take_idle_wal_sync(std::time::Duration::ZERO).is_err());
    }

    #[test]
    fn shadow_checkpoint_matches_live_store_with_trimming() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("shadow");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        let mut seq = 0u64;
        let mut write = |part: &mut DurablePartition, m: StateMutation| {
            if part.durable_write(m, "test", 1, seq + 1, seq, seq).is_ok() {
                seq += 1;
            }
            if let Some((key, version)) = part.store.eviction_victim(40) {
                let m = StateMutation::Evict { key, version };
                part.durable_write(m, "test", 1, seq + 1, seq, seq)
                    .expect("evict");
                seq += 1;
            }
            let floor = part.store.committed_offset().saturating_sub(50);
            part.trim(floor);
        };
        let row = |k: u64, f: i64| OrderRow {
            key: format!("k{k}"),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(f),
        };
        for i in 0..60u64 {
            write(&mut part, StateMutation::Replace(row(i, i as i64)));
        }
        let shadow = part.begin_checkpoint().into_shadow();
        for i in 0..300u64 {
            let m = if i % 7 == 0 {
                StateMutation::Delete {
                    key: format!("k{}", (i * 13) % 90),
                }
            } else {
                StateMutation::Replace(row((i * 31) % 90, i as i64))
            };
            write(&mut part, m);
        }
        let job = shadow_checkpoint_job(shadow, part.begin_shadow_checkpoint()).expect("shadow");
        assert!(
            part.store.committed_offset() > 250,
            "deletes and replaces must commit"
        );
        assert_eq!(part.store.primary.len(), 40, "key cap evicted rows");
        assert_eq!(job.cut, part.store.committed_offset());
        assert_eq!(job.store.state_digest(), part.state_digest());
        assert_eq!(job.store.primary.len(), part.store.primary.len());
        assert!(
            job.store.event_log.is_empty() && job.store.applied_offsets.is_empty(),
            "checkpoints carry rows and versions, not replay history"
        );
        let written = job.write().expect("write");
        let cleanup = part.install_checkpoint(written, 2);
        cleanup.run().expect("cleanup");
        let reopened = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(reopened.state_digest(), part.state_digest());
    }

    #[test]
    fn recovery_resume_hands_off_valid_tail_to_journal_open() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("resume");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..40);
        part.flush_wal().expect("flush");
        let digest = part.state_digest();
        drop(part);

        let mut store = OwnerStore::default();
        let replayed =
            crate::journal::replay_dir_visit(dir.path(), &mut store, 0, |_, _| {}).expect("replay");
        let resume = replayed.resume.expect("resume");
        crate::journal::JournalWriter::open_with_resume(
            dir.path(),
            gen,
            0,
            store.committed_offset(),
            Some(resume),
        )
        .expect("open_with_resume");
        let mut part = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(part.state_digest(), digest);
        assert_eq!(part.committed_offset(), 40);
        write_rows(&mut part, 40..45);
        assert_eq!(part.committed_offset(), 45);
    }

    #[test]
    fn restart_recovers_from_checkpoint_and_journal() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("recover");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        for i in 0..100u64 {
            let row = OrderRow {
                key: format!("k{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write(StateMutation::Replace(row), "test", 1, i + 1, i, i)
                .expect("write");
        }
        part.checkpoint(2).expect("checkpoint");
        for i in 100..120u64 {
            let row = OrderRow {
                key: format!("k{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            part.durable_write(StateMutation::Replace(row), "test", 1, i + 1, i, i)
                .expect("write");
        }
        let digest = part.state_digest();
        let offset = part.store.committed_offset();
        drop(part);
        let restored = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(restored.store.committed_offset(), offset);
        assert_eq!(restored.state_digest(), digest);
    }

    #[test]
    fn wal_scan_cursor_agrees_with_full_scan_at_many_chunk_sizes() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-chunk-scan");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..24);
        part.flush_wal().expect("flush");
        let through = part.committed_offset();
        let mut oracle_offsets = Vec::new();
        crate::journal::scan_entries_after(dir.path(), 0, through, |e| {
            oracle_offsets.push(e.offset);
            true
        })
        .expect("oracle");

        for chunk in [1_usize, 7, 48, 255, 256, 257, 1024, 256 * 1024] {
            let mut seen = Vec::new();
            let (last, cursor) = crate::journal::scan_entries_after_cursor_chunk(
                dir.path(),
                None,
                0,
                through,
                chunk,
                |e| {
                    seen.push(e.offset);
                    true
                },
            )
            .expect("chunked");
            assert_eq!(last, through, "chunk {chunk}");
            assert_eq!(seen, oracle_offsets, "chunk {chunk}");
            assert_eq!(
                cursor.last_offset, through,
                "cursor last_offset at chunk {chunk}"
            );
            assert!(cursor.segment.is_file(), "cursor segment at chunk {chunk}");
        }
    }

    #[test]
    fn wal_scan_reads_frames_larger_than_one_chunk() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-big-frame");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        let blob = "x".repeat(300 * 1024);
        let row = OrderRow {
            key: "big".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(1),
        };
        part.durable_write_with_payload(
            StateMutation::Replace(row),
            Some(json!({ "blob": blob })),
            "test",
            1,
            1,
            0,
            0,
        )
        .expect("write");
        write_rows(&mut part, 1..8);
        part.flush_wal().expect("flush");
        let through = part.committed_offset();
        let (last, _) = crate::journal::scan_entries_after_cursor_chunk(
            dir.path(),
            None,
            0,
            through,
            256,
            |_| true,
        )
        .expect("scan");
        assert_eq!(last, through);
    }

    #[test]
    fn wal_scan_visitor_stop_leaves_resumable_cursor() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-stop");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        write_rows(&mut part, 0..20);
        part.flush_wal().expect("flush");
        let stop_at = 10u64;
        let (last, cursor) = crate::journal::scan_entries_after_cursor_chunk(
            dir.path(),
            None,
            0,
            part.committed_offset(),
            1,
            |e| e.offset < stop_at,
        )
        .expect("first");
        assert_eq!(
            last, stop_at,
            "last includes the record where visit returned false"
        );
        assert!(cursor.byte_pos >= 48);
        let mut tail = Vec::new();
        let (last2, cursor2) = crate::journal::scan_entries_after_cursor_chunk(
            dir.path(),
            None,
            last - 1,
            part.committed_offset(),
            1,
            |e| {
                tail.push(e.offset);
                true
            },
        )
        .expect("resume");
        assert_eq!(last2, part.committed_offset());
        assert!(tail.iter().all(|&o| o >= stop_at));
        assert_eq!(cursor2.last_offset, part.committed_offset());
    }

    #[test]
    fn wal_scan_chunked_reads_survive_segment_rotation() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-rotate-scan");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.set_wal_segment_bytes(512);
        write_rows(&mut part, 0..40);
        part.flush_wal().expect("flush");
        assert!(
            crate::journal::sorted_segments(dir.path())
                .expect("segments")
                .len()
                > 1,
            "rotation"
        );
        let through = part.committed_offset();
        let mut oracle = Vec::new();
        crate::journal::scan_entries_after(dir.path(), 0, through, |e| {
            oracle.push(e.offset);
            true
        })
        .expect("oracle");
        let mut chunked = Vec::new();
        let (last, _) =
            crate::journal::scan_entries_after_cursor_chunk(dir.path(), None, 0, through, 1, |e| {
                chunked.push(e.offset);
                true
            })
            .expect("chunked");
        assert_eq!(last, through);
        assert_eq!(chunked, oracle);
    }

    #[test]
    fn hundred_shadow_checkpoints_keep_wal_cursor_without_gaps() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("wal-100cp");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        let mut shadow = rebuild_shadow(dir.path()).expect("shadow");
        let row = |k: u64| OrderRow {
            key: format!("k{k}"),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(k as i64),
        };
        for n in 0..100u64 {
            for i in 0..5u64 {
                let off = n * 5 + i;
                part.durable_write(
                    StateMutation::Replace(row(off)),
                    "test",
                    1,
                    off + 1,
                    off,
                    off,
                )
                .expect("write");
            }
            let cut = part.begin_shadow_checkpoint();
            let job = shadow_checkpoint_job(shadow, cut).expect("shadow job");
            assert_eq!(job.cut, part.committed_offset());
            assert_eq!(job.store.state_digest(), part.state_digest());
            shadow = job.into_shadow();
            assert!(
                shadow.wal_cursor.is_some(),
                "checkpoint {n} should carry wal cursor"
            );
            assert_eq!(
                shadow.wal_cursor.as_ref().unwrap().last_offset,
                shadow.store.committed_offset()
            );
        }
    }
}
