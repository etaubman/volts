//! Retry-safe producer outcome cache (requirements §4).

use std::collections::VecDeque;

use sha2::{Digest, Sha256};
use volts_model::StateMutation;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerOutcome {
    pub offset: u64,
    pub digest: String,
    pub duplicate_of: Option<u64>,
}

/// In-memory outcomes for partition-owned writes. The FIFO drives eviction
/// and the index supports exact retry lookups. High-water entries use a
/// sequence of zero to identify a producer session and partition.
///
/// The broker tracks its own client retries in [`crate::extras::ProducerWindow`]
/// when the partition runs in journal-only mode.
#[derive(Debug, Clone)]
pub struct ProducerLedger {
    max_entries: usize,
    max_bytes: usize,
    used_bytes: usize,
    entries: VecDeque<(ProducerKey, ProducerOutcome)>,
    /// Exact-key index over `entries` (first occurrence), so dedupe lookup is O(1).
    index: std::collections::HashMap<ProducerKey, ProducerOutcome>,
    high_water: std::collections::HashMap<ProducerKey, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProducerKey {
    pub producer_id: String,
    pub session_epoch: u64,
    pub partition: u32,
    pub sequence: u64,
}

impl ProducerLedger {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            max_entries,
            max_bytes,
            used_bytes: 0,
            entries: VecDeque::new(),
            index: std::collections::HashMap::new(),
            high_water: std::collections::HashMap::new(),
        }
    }

    /// Identify a serialized mutation for exact-key retry comparisons.
    /// Optional delivered documents and expiration data are outside this digest.
    pub fn digest_mutation(mutation: &StateMutation) -> String {
        let bytes = serde_json::to_vec(mutation).unwrap_or_default();
        hex::encode(Sha256::digest(bytes))
    }

    pub fn lookup(&self, key: &ProducerKey, digest: &str) -> ProducerLookup {
        if let Some(hw) = self.high_water.get(key) {
            if key.sequence + 1 < *hw {
                return ProducerLookup::SequenceGap;
            }
            if key.sequence > *hw + 1 {
                return ProducerLookup::SequenceGap;
            }
        }
        if let Some(out) = self.index.get(key) {
            if out.digest == digest {
                return ProducerLookup::Duplicate(out.offset);
            }
            return ProducerLookup::SequenceConflict;
        }
        if self
            .high_water
            .get(key)
            .is_some_and(|hw| key.sequence <= *hw)
        {
            return ProducerLookup::OutcomeUnknown;
        }
        ProducerLookup::New
    }

    pub fn export_high_water(&self) -> Vec<(ProducerKey, u64)> {
        self.high_water
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect()
    }

    /// Record a new outcome after lookup. The byte budget estimates the
    /// cost of retained outcomes and excludes the per-session high-water map.
    pub fn record(&mut self, key: ProducerKey, outcome: ProducerOutcome) {
        let size = key.producer_id.len() + outcome.digest.len() + 32;
        let lane = ProducerKey {
            producer_id: key.producer_id.clone(),
            session_epoch: key.session_epoch,
            partition: key.partition,
            sequence: 0,
        };
        let entry = self.high_water.entry(lane).or_insert(0);
        if key.sequence > *entry {
            *entry = key.sequence;
        }
        while self.entries.len() >= self.max_entries || self.used_bytes + size > self.max_bytes {
            if let Some((old_key, old)) = self.entries.pop_front() {
                if self
                    .index
                    .get(&old_key)
                    .is_some_and(|o| o.offset == old.offset)
                {
                    self.index.remove(&old_key);
                }
                self.used_bytes = self.used_bytes.saturating_sub(old.digest.len() + 48);
            } else {
                break;
            }
        }
        self.used_bytes += size;
        self.index
            .entry(key.clone())
            .or_insert_with(|| outcome.clone());
        self.entries.push_back((key, outcome));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerLookup {
    New,
    Duplicate(u64),
    SequenceConflict,
    SequenceGap,
    OutcomeUnknown,
}
