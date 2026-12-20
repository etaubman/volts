//! Durable partition: journal barrier before state publication.

use sha2::{Digest, Sha256};
use std::path::PathBuf;
use volts_model::{OwnerStore, StateMutation};
use volts_types::{ErrorCode, VoltsError};

use crate::checkpoint::{
    load_checkpoint, newest_checkpoint, prune_checkpoints, write_checkpoint, write_manifest,
};
use crate::failpoint::{check, FailPoint};
use crate::format::{JournalEntry, JournalOutcome, Manifest};
use crate::journal::{apply_entry_to_store, replay_dir, JournalWriter};
use crate::producer::{ProducerKey, ProducerLedger, ProducerLookup, ProducerOutcome};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiptLevel {
    Received,
    Applied,
    Written,
    Durable,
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
}

/// Latest installed checkpoint (hot path); populated at open and after each checkpoint.
#[derive(Debug, Clone)]
pub struct LatestCheckpoint {
    pub offset: u64,
    pub file_name: String,
}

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
    pub fn open(dir: impl Into<PathBuf>, generation: [u8; 16]) -> Result<Self, DurableError> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let mut store = OwnerStore::default();
        let mut recovery_status = "clean".into();
        let mut cut = 0u64;
        let mut latest_checkpoint = None;
        if let Some(cp) = newest_checkpoint(&dir) {
            let file_name = cp
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            match load_checkpoint(&cp) {
                Ok(body) => {
                    cut = body.cut_offset;
                    store = body.store;
                    recovery_status = format!("restored_checkpoint_{cut}");
                    latest_checkpoint = Some(LatestCheckpoint {
                        offset: cut,
                        file_name,
                    });
                }
                Err(_) => recovery_status = "checkpoint_invalid".into(),
            }
        }
        let start = store.committed_offset().max(cut);
        let journal = JournalWriter::open_or_create(&dir, generation, 0, start)?;
        let mut part = Self {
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
        };
        let stats = replay_dir(&part.dir, &mut part.store, cut)?;
        part.published_offset = part.store.committed_offset();
        if stats.quarantined {
            part.recovery_status = "quarantined_interior".into();
        } else if stats.torn_tail {
            part.recovery_status = "tolerated_torn_tail".into();
        }
        Ok(part)
    }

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

    pub fn durable_write(
        &mut self,
        mutation: StateMutation,
        producer_id: &str,
        session_epoch: u64,
        sequence: u64,
        ingest_ns: u64,
        event_ns: u64,
    ) -> Result<WriteAck, DurableError> {
        let digest = ProducerLedger::digest_mutation(&mutation);
        let key = ProducerKey {
            producer_id: producer_id.into(),
            session_epoch,
            partition: self.partition,
            sequence,
        };
        match self.ledger.lookup(&key, &digest) {
            ProducerLookup::Duplicate(off) => {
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
        };
        self.journal.append_entry(&entry)?;
        self.journal.sync()?;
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
            level: ReceiptLevel::Durable,
        })
    }

    /// Write a full SOW checkpoint, prune older snapshots, and refresh the manifest without scanning the directory.
    pub fn checkpoint(&mut self, retain: usize) -> Result<u64, DurableError> {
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

    pub fn latest_checkpoint(&self) -> Option<&LatestCheckpoint> {
        self.latest_checkpoint.as_ref()
    }

    pub fn state_digest(&self) -> String {
        self.store.state_digest()
    }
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
    use tempfile::TempDir;
    use volts_model::OrderRow;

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
}
