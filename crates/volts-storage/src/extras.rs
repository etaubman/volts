//! Per-key state a broker needs on restart beyond `OwnerStore` rows.

use std::collections::{BTreeMap, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::format::{JournalEntry, JournalOutcome};

/// Journal `producer_id` prefix of writes that carried a client producer identity
/// (`producerId` / `producerSeq` on `PUBLISH`); other entries are the broker's own.
pub const CLIENT_PRODUCER_PREFIX: &str = "client/";

/// Recent client producer writes remembered per topic for retry deduplication.
pub const PRODUCER_WINDOW: usize = 16_384;

/// One applied write that carried a client producer identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducedWrite {
    pub producer: String,
    pub seq: u64,
    pub offset: u64,
    pub key: String,
    /// Hex digest of the serialized mutation (see [`crate::producer::ProducerLedger::digest_mutation`]).
    #[serde(default)]
    pub digest: String,
}

/// How a write with a producer identity relates to what this topic already applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerCheck {
    New,
    /// The same write was applied at this offset: answer with it, apply nothing.
    Duplicate(u64),
    /// That identity was applied at this offset for a different key.
    Conflict(u64),
    /// At or below the producer's high-water mark but no longer in the window: the outcome
    /// cannot be confirmed, so it must not be applied again.
    OutcomeUnknown,
}

#[derive(Debug, Clone, Default)]
struct ProducerState {
    high_water: u64,
    by_seq: HashMap<u64, (u64, String, String)>,
}

/// Bounded window of the last [`PRODUCER_WINDOW`] client producer writes plus each
/// producer's high-water sequence, so a retried publish is recognized after a lost
/// acknowledgement, a restart, a checkpoint, or a failover to a replica.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(from = "ProducerWindowWire", into = "ProducerWindowWire")]
pub struct ProducerWindow {
    writes: VecDeque<ProducedWrite>,
    producers: HashMap<String, ProducerState>,
}

#[derive(Serialize, Deserialize)]
struct ProducerWindowWire {
    #[serde(default)]
    writes: VecDeque<ProducedWrite>,
    #[serde(default)]
    high_water: BTreeMap<String, u64>,
}

fn rebuild_producers(
    writes: &VecDeque<ProducedWrite>,
    high_water: &BTreeMap<String, u64>,
) -> HashMap<String, ProducerState> {
    let mut producers = HashMap::new();
    for p in writes {
        let state: &mut ProducerState = producers.entry(p.producer.clone()).or_default();
        state.high_water = state.high_water.max(p.seq);
        state
            .by_seq
            .insert(p.seq, (p.offset, p.key.clone(), p.digest.clone()));
    }
    for (producer, hw) in high_water {
        let state = producers.entry(producer.clone()).or_default();
        state.high_water = state.high_water.max(*hw);
    }
    producers
}

fn high_water_map(producers: &HashMap<String, ProducerState>) -> BTreeMap<String, u64> {
    producers
        .iter()
        .filter(|(_, s)| s.high_water > 0)
        .map(|(p, s)| (p.clone(), s.high_water))
        .collect()
}

impl From<ProducerWindowWire> for ProducerWindow {
    fn from(w: ProducerWindowWire) -> Self {
        let producers = rebuild_producers(&w.writes, &w.high_water);
        Self {
            writes: w.writes,
            producers,
        }
    }
}

impl From<ProducerWindow> for ProducerWindowWire {
    fn from(w: ProducerWindow) -> Self {
        Self {
            writes: w.writes,
            high_water: high_water_map(&w.producers),
        }
    }
}

impl PartialEq for ProducerWindow {
    fn eq(&self, other: &Self) -> bool {
        self.writes == other.writes
            && high_water_map(&self.producers) == high_water_map(&other.producers)
    }
}

impl ProducerWindow {
    /// A checkpoint can bring in an atomic decision without its original WAL.
    pub(crate) fn contains_transactions(&self) -> bool {
        self.writes
            .iter()
            .any(|write| write.digest.starts_with("txn1:"))
    }

    pub fn is_empty(&self) -> bool {
        self.writes.is_empty() && self.producers.is_empty()
    }

    pub fn len(&self) -> usize {
        self.writes.len()
    }

    pub fn check(&self, producer: &str, seq: u64, key: &str, digest: &str) -> ProducerCheck {
        let Some(state) = self.producers.get(producer) else {
            return ProducerCheck::New;
        };
        if let Some((offset, k, d)) = state.by_seq.get(&seq) {
            let same = k == key && (d.is_empty() || digest.is_empty() || d == digest);
            return if same {
                ProducerCheck::Duplicate(*offset)
            } else {
                ProducerCheck::Conflict(*offset)
            };
        }
        if seq <= state.high_water {
            return ProducerCheck::OutcomeUnknown;
        }
        ProducerCheck::New
    }

    pub fn record(&mut self, producer: &str, seq: u64, offset: u64, key: &str, digest: &str) {
        use std::collections::hash_map::Entry;

        let digest_owned = digest.to_string();
        let key_owned = key.to_string();
        let producer_label = match self.producers.entry(producer.to_string()) {
            Entry::Vacant(slot) => {
                let owned = producer.to_string();
                slot.insert(ProducerState::default());
                owned
            }
            Entry::Occupied(e) => e.key().clone(),
        };
        let state = self.producers.get_mut(&producer_label).unwrap();
        state.high_water = state.high_water.max(seq);
        state
            .by_seq
            .insert(seq, (offset, key_owned.clone(), digest_owned.clone()));
        self.writes.push_back(ProducedWrite {
            producer: producer_label,
            seq,
            offset,
            key: key_owned,
            digest: digest_owned,
        });
        while self.writes.len() > PRODUCER_WINDOW {
            if let Some(old) = self.writes.pop_front() {
                if let Some(state) = self.producers.get_mut(&old.producer) {
                    if state
                        .by_seq
                        .get(&old.seq)
                        .is_some_and(|(o, _, _)| *o == old.offset)
                    {
                        state.by_seq.remove(&old.seq);
                    }
                }
            }
        }
    }
}

/// Delivered documents (compact JSON) and pending SOW expiration deadlines, by key.
/// Checkpoints carry these so restart does not need the WAL from offset 1, which lets
/// sealed segments behind a checkpoint be deleted.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RowExtras {
    pub docs: BTreeMap<String, String>,
    /// Wall-clock deadline (Unix ns) for keys whose latest write set an expiration.
    pub expire_at_ns: BTreeMap<String, u64>,
    /// Recent client producer writes (absent in older checkpoints).
    #[serde(default, skip_serializing_if = "ProducerWindow::is_empty")]
    pub producers: ProducerWindow,
}

impl RowExtras {
    /// Advance by one journal entry, mirroring how the store applies it.
    pub fn apply(&mut self, entry: &JournalEntry) {
        self.apply_with(entry, || {
            entry
                .payload
                .as_ref()
                .and_then(|doc| serde_json::to_string(doc).ok())
        });
    }

    /// [`RowExtras::apply`] with the payload given as its journaled JSON text instead of
    /// `entry.payload`.
    pub fn apply_text(&mut self, entry: &JournalEntry, payload: Option<&str>) {
        self.apply_with(entry, || payload.map(str::to_owned));
    }

    fn apply_with(&mut self, entry: &JournalEntry, payload: impl FnOnce() -> Option<String>) {
        if !matches!(entry.outcome, JournalOutcome::Applied { .. }) {
            return;
        }
        let Some(key) = entry.mutation.key() else {
            return;
        };
        if let Some(producer) = entry.producer_id.strip_prefix(CLIENT_PRODUCER_PREFIX) {
            let digest = if entry.request_digest.is_empty() {
                crate::producer::ProducerLedger::digest_mutation(&entry.mutation)
            } else {
                entry.request_digest.clone()
            };
            self.producers
                .record(producer, entry.producer_seq, entry.offset, key, &digest);
        }
        if entry.mutation.is_removal() {
            self.docs.remove(key);
            self.expire_at_ns.remove(key);
            return;
        }
        if let Some(text) = payload() {
            match self.docs.get_mut(key) {
                Some(slot) => *slot = text,
                None => {
                    self.docs.insert(key.to_string(), text);
                }
            }
        }
        match entry.expire_at_ns {
            Some(at) => {
                self.expire_at_ns.insert(key.to_string(), at);
            }
            None => {
                self.expire_at_ns.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_model::{OrderRow, StateMutation};

    fn entry(
        offset: u64,
        mutation: StateMutation,
        doc: Option<&str>,
        ttl: Option<u64>,
    ) -> JournalEntry {
        JournalEntry {
            offset,
            ingest_ns: 0,
            event_ns: 0,
            producer_id: "t".into(),
            producer_seq: offset,
            request_digest: String::new(),
            mutation,
            outcome: JournalOutcome::Applied { row: None },
            payload: doc.map(|d| serde_json::from_str(d).unwrap()),
            prev_version: None,
            expire_at_ns: ttl,
        }
    }

    #[test]
    fn tracks_docs_and_deadlines_per_key() {
        let row = |k: &str| {
            StateMutation::Replace(OrderRow {
                key: k.into(),
                ..OrderRow::default()
            })
        };
        let mut x = RowExtras::default();
        x.apply(&entry(1, row("a"), Some(r#"{"v":1}"#), Some(99)));
        x.apply(&entry(2, row("b"), Some(r#"{"v":2}"#), None));
        assert_eq!(x.expire_at_ns.get("a"), Some(&99));
        x.apply(&entry(3, row("a"), Some(r#"{"v":3}"#), None));
        assert!(
            x.expire_at_ns.is_empty(),
            "a later write without TTL clears it"
        );
        assert_eq!(x.docs["a"], r#"{"v":3}"#);
        x.apply(&entry(
            4,
            StateMutation::Delete { key: "b".into() },
            Some(r#"{"v":2}"#),
            None,
        ));
        assert!(!x.docs.contains_key("b"));
    }

    #[test]
    fn producer_window_dedups_survives_serde_and_is_bounded() {
        let row = StateMutation::Replace(OrderRow {
            key: "k".into(),
            ..OrderRow::default()
        });
        let mut produced = entry(7, row.clone(), Some(r#"{"v":1}"#), None);
        produced.producer_id = format!("{CLIENT_PRODUCER_PREFIX}p1");
        produced.producer_seq = 3;
        let mut x = RowExtras::default();
        x.apply(&entry(6, row, Some(r#"{"v":0}"#), None));
        assert!(
            x.producers.is_empty(),
            "broker-internal entries are not tracked"
        );
        x.apply(&produced);
        let back: RowExtras = serde_json::from_str(&serde_json::to_string(&x).unwrap()).unwrap();
        assert_eq!(back, x);
        let digest = crate::producer::ProducerLedger::digest_mutation(&produced.mutation);
        for w in [&x.producers, &back.producers] {
            assert_eq!(w.check("p1", 3, "k", &digest), ProducerCheck::Duplicate(7));
            assert_eq!(
                w.check("p1", 3, "other", &digest),
                ProducerCheck::Conflict(7)
            );
            assert_eq!(
                w.check("p1", 3, "k", "different"),
                ProducerCheck::Conflict(7)
            );
            assert_eq!(
                w.check("p1", 2, "k", &digest),
                ProducerCheck::OutcomeUnknown
            );
            assert_eq!(w.check("p1", 4, "k", &digest), ProducerCheck::New);
            assert_eq!(w.check("p2", 3, "k", &digest), ProducerCheck::New);
        }
        let plain = serde_json::to_string(&RowExtras::default()).unwrap();
        assert!(
            !plain.contains("producers"),
            "older checkpoint bytes unchanged"
        );

        let mut w = ProducerWindow::default();
        let digest = "d";
        for seq in 1..=(PRODUCER_WINDOW as u64 + 10) {
            w.record("p", seq, seq, "k", digest);
        }
        assert_eq!(w.len(), PRODUCER_WINDOW);
        assert_eq!(w.check("p", 5, "k", digest), ProducerCheck::OutcomeUnknown);
        assert_eq!(
            w.check("p", PRODUCER_WINDOW as u64 + 10, "k", digest),
            ProducerCheck::Duplicate(PRODUCER_WINDOW as u64 + 10)
        );
    }

    #[test]
    fn producer_lookup_uses_borrowed_id_for_checks() {
        let mut w = ProducerWindow::default();
        w.record("long-producer-id", 1, 10, "k", "d");
        assert_eq!(
            w.check("long-producer-id", 1, "k", "d"),
            ProducerCheck::Duplicate(10)
        );
        assert_eq!(w.check("long-producer-id", 2, "k", "d"), ProducerCheck::New);
    }
}
