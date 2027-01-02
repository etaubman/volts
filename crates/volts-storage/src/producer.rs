//! Retry-safe producer outcome cache (requirements §4).

use std::collections::VecDeque;

use sha2::{Digest, Sha256};
use volts_model::StateMutation;

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    static DIGEST_MUTATION_CALLS: Cell<u64> = const { Cell::new(0) };
}

/// Test hook: how many times [`ProducerLedger::digest_mutation`] ran on this test thread.
#[cfg(test)]
pub fn test_digest_mutation_calls() -> u64 {
    DIGEST_MUTATION_CALLS.with(|c| c.get())
}

#[cfg(test)]
pub fn test_reset_digest_mutation_calls() {
    DIGEST_MUTATION_CALLS.with(|c| c.set(0));
}

#[cfg(test)]
fn record_digest_mutation_call() {
    DIGEST_MUTATION_CALLS.with(|c| c.set(c.get().saturating_add(1)));
}

/// Immutable producer retry fingerprint for a [`StateMutation`], computed before the topic lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedProducerWrite {
    digest: String,
}

impl PreparedProducerWrite {
    pub fn new(mutation: &StateMutation) -> Self {
        Self {
            digest: ProducerLedger::digest_mutation(mutation),
        }
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }
}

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
        #[cfg(test)]
        record_digest_mutation_call();
        let bytes = serde_json::to_vec(mutation).unwrap_or_default();
        hex::encode(Sha256::digest(bytes))
    }

    pub fn lookup(&self, key: &ProducerKey, digest: &str) -> ProducerLookup {
        if let Some(out) = self.index.get(key) {
            if out.digest == digest {
                return ProducerLookup::Duplicate(out.offset);
            }
            return ProducerLookup::SequenceConflict;
        }
        // Outcomes use the full sequence. Watermarks are keyed by lane,
        // with sequence zero, and outlive eviction from the outcome index.
        let lane = ProducerKey {
            sequence: 0,
            ..key.clone()
        };
        if let Some(&high) = self.high_water.get(&lane) {
            if key.sequence <= high {
                return ProducerLookup::OutcomeUnknown;
            }
            // Internal writers can resume beyond an installed snapshot.
            // Only client producer sessions require consecutive admission.
            if key
                .producer_id
                .starts_with(crate::extras::CLIENT_PRODUCER_PREFIX)
                && key.sequence > high.saturating_add(1)
            {
                return ProducerLookup::SequenceGap;
            }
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

#[cfg(test)]
mod digest_counter_tests {
    use super::*;
    use crate::extras::CLIENT_PRODUCER_PREFIX;
    use crate::format::EntryExtras;
    use crate::partition::{generation_from_str, DurablePartition};
    use tempfile::TempDir;
    use volts_model::{OrderRow, StateMutation};

    fn replace(key: &str) -> StateMutation {
        StateMutation::Replace(OrderRow {
            key: key.into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        })
    }

    fn journal_append(
        part: &mut DurablePartition,
        offset: u64,
        mutation: &StateMutation,
        producer_id: &str,
        seq: u64,
        prep: Option<&PreparedProducerWrite>,
    ) {
        part.append_applied_journal(
            offset,
            mutation,
            &EntryExtras::default(),
            producer_id,
            1,
            seq,
            offset,
            offset,
            prep.map(PreparedProducerWrite::digest),
        )
        .expect("append");
        part.write_buffered().expect("write");
    }

    #[test]
    fn digest_calls_match_client_producer_share() {
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("digest-share");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.enter_journal_only();

        let scenarios: &[(u32, u64)] = &[(0, 0), (50, 24), (100, 48)];
        for &(share_pct, expected_digests) in scenarios {
            test_reset_digest_mutation_calls();
            let n = 48u64;
            for i in 0..n {
                let m = replace(&format!("k{i}-{share_pct}"));
                let client = share_pct == 100 || (share_pct == 50 && i % 2 == 0);
                let offset = part.committed_offset() + 1;
                if client {
                    let prep = PreparedProducerWrite::new(&m);
                    let pid = format!("{CLIENT_PRODUCER_PREFIX}p1");
                    journal_append(&mut part, offset, &m, &pid, offset, Some(&prep));
                } else {
                    journal_append(&mut part, offset, &m, "broker", offset, None);
                }
            }
            assert_eq!(
                test_digest_mutation_calls(),
                expected_digests,
                "{share_pct}% client producer share"
            );
        }
    }

    #[test]
    fn precomputed_digest_avoids_second_hash_under_append() {
        test_reset_digest_mutation_calls();
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("no-double");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.enter_journal_only();
        let m = replace("only");
        let prep = PreparedProducerWrite::new(&m);
        assert_eq!(test_digest_mutation_calls(), 1);
        journal_append(
            &mut part,
            1,
            &m,
            &format!("{CLIENT_PRODUCER_PREFIX}p1"),
            1,
            Some(&prep),
        );
        assert_eq!(test_digest_mutation_calls(), 1, "append must not re-digest");
    }

    #[test]
    fn retries_hash_once_per_attempt_not_twice_under_lock() {
        test_reset_digest_mutation_calls();
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("retry-digest");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        let pid = format!("{CLIENT_PRODUCER_PREFIX}p1");
        let n = 100u64;
        let mut mutations = Vec::new();
        for i in 0..n {
            let m = replace(&format!("k{i}"));
            part.durable_write(m.clone(), &pid, 1, i + 1, i, i)
                .expect("write");
            mutations.push(m);
        }
        assert_eq!(test_digest_mutation_calls(), n);
        let retries = n / 10;
        for i in 0..retries {
            part.durable_write(mutations[i as usize].clone(), &pid, 1, i + 1, i, i)
                .expect("duplicate write");
        }
        assert_eq!(
            test_digest_mutation_calls(),
            n + retries,
            "each retry hashes at most once (no double-digest under the owner lock)"
        );
    }

    #[test]
    fn journal_fingerprints_survive_restart() {
        use crate::journal::scan_entries_after;
        let dir = TempDir::new().expect("tmpdir");
        let gen = generation_from_str("restart-journal");
        let mut part = DurablePartition::open(dir.path(), gen).expect("open");
        part.enter_journal_only();
        let pid = format!("{CLIENT_PRODUCER_PREFIX}writer");
        let mut expected = Vec::new();
        for i in 0..20u64 {
            let m = replace(&format!("k{i}"));
            let prep = PreparedProducerWrite::new(&m);
            expected.push((i + 1, prep.digest().to_string()));
            journal_append(&mut part, i + 1, &m, &pid, i + 1, Some(&prep));
        }
        let mut on_disk = Vec::new();
        scan_entries_after(dir.path(), 0, u64::MAX, |e| {
            on_disk.push((e.offset, e.request_digest.clone()));
            true
        })
        .expect("scan");
        assert_eq!(on_disk, expected);

        let reopened = DurablePartition::open(dir.path(), gen).expect("reopen");
        assert_eq!(reopened.committed_offset(), 20);
        let mut after = Vec::new();
        scan_entries_after(dir.path(), 0, u64::MAX, |e| {
            after.push((e.offset, e.request_digest.clone()));
            true
        })
        .expect("scan2");
        assert_eq!(after, expected);
    }
}
