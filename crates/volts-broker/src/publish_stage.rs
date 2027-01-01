//! Publish preparation, bounded ordinals and ordered completion.
//!
//! Default sessions keep the existing serial same-topic run. This module
//! separates payload preparation from owner handoff and reply release so a
//! later opt-in path can stage independent topics without changing admission.

use std::sync::Arc;

use volts_storage::ReceiptLevel;
use volts_types::VoltsError;

use crate::ack::Ack;

/// Write outcome paired with the original request id.
pub type WriteResult = (String, Result<Ack, VoltsError>);

/// Pilot bound for reserved result slots on one opt-in session.
pub const MAX_RESULT_SLOTS: usize = 256;
/// Pilot bound for distinct topic buckets in one gather.
pub const MAX_TOPIC_BUCKETS: usize = 64;
/// Pilot bound for concurrently dispatched owner lanes.
pub const MAX_DISPATCH_LANES: usize = 8;

/// Ownership of one session ordinal from preparation through reply release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlotState {
    Prepared,
    Admitted,
    HandedOff,
    Completed,
    Released,
    Unknown,
}

/// Byte charge retained with a live slot until the reply is released.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChargeToken {
    pub bytes: usize,
}

/// Inputs captured when a publish is prepared.
#[derive(Clone, Debug)]
pub struct PrepareSpec {
    pub rid: String,
    pub topic: Arc<str>,
    pub bytes: usize,
    pub receipt_floor: Option<ReceiptLevel>,
    pub producer: Option<(String, u64)>,
    pub expected: Option<u64>,
    pub trace_ord: u64,
}

/// One prepared publish waiting for ordered release.
#[derive(Clone, Debug)]
pub struct OrdinalSlot {
    pub ordinal: u64,
    pub rid: String,
    pub topic: Arc<str>,
    pub state: SlotState,
    pub charge: ChargeToken,
    pub receipt_floor: Option<ReceiptLevel>,
    pub producer: Option<(String, u64)>,
    pub expected: Option<u64>,
    pub trace_ord: u64,
    pub result: Option<WriteResult>,
}

/// Confirm that a committed run kept original request identity and length.
pub fn results_match_rids<'a>(
    job_rids: impl IntoIterator<Item = &'a str>,
    results: &[WriteResult],
) -> bool {
    let mut job_rids = job_rids.into_iter();
    for (rid, _) in results {
        match job_rids.next() {
            Some(job_rid) if job_rid == rid => {}
            _ => return false,
        }
    }
    job_rids.next().is_none()
}

/// Bounded ring of session ordinals. Later completions cannot pass an earlier gap.
#[derive(Debug)]
pub struct CompletionSink {
    slots: Vec<Option<OrdinalSlot>>,
    next_assign: u64,
    next_release: u64,
    live: usize,
    unknown: bool,
}

impl Default for CompletionSink {
    fn default() -> Self {
        Self::new(MAX_RESULT_SLOTS)
    }
}

impl CompletionSink {
    pub fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        Self {
            slots: vec![None; cap],
            next_assign: 0,
            next_release: 0,
            live: 0,
            unknown: false,
        }
    }

    pub fn is_unknown(&self) -> bool {
        self.unknown
    }

    pub fn live(&self) -> usize {
        self.live
    }

    pub fn is_full(&self) -> bool {
        self.live >= self.slots.len()
    }

    fn index(&self, ordinal: u64) -> usize {
        (ordinal as usize) % self.slots.len()
    }

    /// Reserve the next ordinal. Returns `None` when the ring is full.
    pub fn prepare(&mut self, spec: PrepareSpec) -> Option<u64> {
        if self.unknown || self.is_full() {
            return None;
        }
        let ordinal = self.next_assign;
        let idx = self.index(ordinal);
        if self.slots[idx].is_some() {
            return None;
        }
        self.slots[idx] = Some(OrdinalSlot {
            ordinal,
            rid: spec.rid,
            topic: spec.topic,
            state: SlotState::Prepared,
            charge: ChargeToken { bytes: spec.bytes },
            receipt_floor: spec.receipt_floor,
            producer: spec.producer,
            expected: spec.expected,
            trace_ord: spec.trace_ord,
            result: None,
        });
        self.next_assign = self.next_assign.wrapping_add(1);
        self.live += 1;
        Some(ordinal)
    }

    pub fn admit(&mut self, ordinal: u64) -> bool {
        self.transition(ordinal, SlotState::Prepared, SlotState::Admitted)
    }

    pub fn hand_off(&mut self, ordinal: u64) -> bool {
        let Some(slot) = self.slot_mut(ordinal) else {
            return false;
        };
        if slot.state != SlotState::Prepared && slot.state != SlotState::Admitted {
            return false;
        }
        slot.state = SlotState::HandedOff;
        true
    }

    pub fn complete(&mut self, ordinal: u64, result: WriteResult) -> bool {
        let Some(slot) = self.slot_mut(ordinal) else {
            return false;
        };
        if slot.state != SlotState::HandedOff && slot.state != SlotState::Admitted {
            return false;
        }
        if slot.rid != result.0 {
            return false;
        }
        slot.result = Some(result);
        slot.state = SlotState::Completed;
        true
    }

    /// Close without fabricating success. Later independent writes may have applied.
    pub fn mark_unknown(&mut self) {
        self.unknown = true;
        for slot in self.slots.iter_mut().flatten() {
            if slot.state != SlotState::Released {
                slot.state = SlotState::Unknown;
            }
        }
    }

    /// Take the contiguous completed prefix. Stops at the first unfinished ordinal.
    pub fn take_ready_prefix(&mut self) -> Vec<WriteResult> {
        if self.unknown {
            return Vec::new();
        }
        let mut ready = Vec::new();
        loop {
            let idx = self.index(self.next_release);
            let Some(slot) = self.slots[idx].as_ref() else {
                break;
            };
            if slot.ordinal != self.next_release || slot.state != SlotState::Completed {
                break;
            }
            let mut slot = self.slots[idx].take().expect("completed slot");
            slot.state = SlotState::Released;
            if let Some(result) = slot.result.take() {
                ready.push(result);
            }
            self.next_release = self.next_release.wrapping_add(1);
            self.live = self.live.saturating_sub(1);
        }
        ready
    }

    pub fn slot(&self, ordinal: u64) -> Option<&OrdinalSlot> {
        let slot = self.slots[self.index(ordinal)].as_ref()?;
        (slot.ordinal == ordinal).then_some(slot)
    }

    /// Charged bytes still held by unreleased slots.
    pub fn charged_bytes(&self) -> usize {
        self.slots
            .iter()
            .flatten()
            .map(|slot| {
                let _ = (
                    slot.topic.as_ref(),
                    slot.receipt_floor,
                    slot.producer.as_ref(),
                    slot.expected,
                    slot.trace_ord,
                );
                slot.charge.bytes
            })
            .sum()
    }

    fn slot_mut(&mut self, ordinal: u64) -> Option<&mut OrdinalSlot> {
        let idx = self.index(ordinal);
        let slot = self.slots[idx].as_mut()?;
        (slot.ordinal == ordinal).then_some(slot)
    }

    fn transition(&mut self, ordinal: u64, from: SlotState, to: SlotState) -> bool {
        let Some(slot) = self.slot_mut(ordinal) else {
            return false;
        };
        if slot.state != from {
            return false;
        }
        slot.state = to;
        true
    }
}

/// Counters for one gather turn. Zero denominators stay zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GatherCounters {
    pub ready_items: u64,
    pub unique_topics: u64,
    pub owner_runs: u64,
    pub same_topic_repeats: u64,
    pub staged_bytes: u64,
}

type ReadyRuns = Vec<(Arc<str>, Vec<u64>)>;

/// One topic bucket of already-available independent publishes.
#[derive(Debug, Default)]
pub struct TopicBucket {
    pub topic: Option<Arc<str>>,
    pub ordinals: Vec<u64>,
}

/// Serial multi-topic gather used after a session opts in.
#[derive(Debug, Default)]
pub struct TopicGather {
    pub buckets: Vec<TopicBucket>,
    pub first_ready: Vec<usize>,
    pub counters: GatherCounters,
}

impl TopicGather {
    pub fn is_empty(&self) -> bool {
        self.buckets.iter().all(|bucket| bucket.ordinals.is_empty())
    }

    pub fn live_slots(&self) -> usize {
        self.buckets
            .iter()
            .map(|bucket| bucket.ordinals.len())
            .sum()
    }

    fn bucket_index(&self, topic: &str) -> Option<usize> {
        self.buckets
            .iter()
            .position(|bucket| bucket.topic.as_deref() == Some(topic))
    }

    /// Stage one prepared ordinal. Returns false when the gather is full.
    pub fn stage(&mut self, topic: Arc<str>, ordinal: u64, bytes: usize) -> bool {
        if self.live_slots() >= MAX_RESULT_SLOTS {
            return false;
        }
        if self.buckets.len() >= MAX_TOPIC_BUCKETS && self.bucket_index(&topic).is_none() {
            return false;
        }
        let idx = if let Some(idx) = self.bucket_index(&topic) {
            if !self.buckets[idx].ordinals.is_empty() {
                self.counters.same_topic_repeats =
                    self.counters.same_topic_repeats.saturating_add(1);
            }
            idx
        } else {
            let idx = self.buckets.len();
            self.buckets.push(TopicBucket {
                topic: Some(topic),
                ordinals: Vec::new(),
            });
            self.first_ready.push(idx);
            idx
        };
        self.buckets[idx].ordinals.push(ordinal);
        self.counters.ready_items = self.counters.ready_items.saturating_add(1);
        self.counters.unique_topics = self.first_ready.len() as u64;
        self.counters.staged_bytes = self.counters.staged_bytes.saturating_add(bytes as u64);
        true
    }

    /// Return only the work performed by this drain. The broker accumulates
    /// these counts across turns, so reusing a gather must start at zero.
    pub fn take_ready_runs(&mut self) -> (ReadyRuns, GatherCounters) {
        let mut runs = Vec::new();
        for idx in self.first_ready.drain(..) {
            let bucket = &mut self.buckets[idx];
            if bucket.ordinals.is_empty() {
                continue;
            }
            let topic = bucket.topic.clone().unwrap_or_else(|| Arc::from(""));
            let ordinals = std::mem::take(&mut bucket.ordinals);
            self.counters.owner_runs = self.counters.owner_runs.saturating_add(1);
            runs.push((topic, ordinals));
        }
        self.buckets.clear();
        (runs, std::mem::take(&mut self.counters))
    }
}

pub(crate) type LaneReply = (
    Arc<str>,
    Vec<u64>,
    Result<Vec<WriteResult>, crate::topic_commit::OutcomeUnknown>,
);

/// Per-session serial overlay used by the default publish run.
#[derive(Default)]
pub struct SessionPublishStage {
    pub sink: CompletionSink,
    pub run_ordinals: Vec<u64>,
    pub gather: TopicGather,
    // Allocated only on independent sessions. Indexed by the live ring slot.
    held_writes: Vec<crate::server::QueuedWriteSlot>,
    pub revision: u64,
    pub ready: std::collections::VecDeque<(Arc<str>, Vec<u64>)>,
    pub active: std::collections::HashSet<Arc<str>>,
    pub flights:
        futures_util::stream::FuturesUnordered<futures_util::future::BoxFuture<'static, LaneReply>>,
}

impl SessionPublishStage {
    /// Coalesce only work still waiting for admission. Keep the first ready
    /// position, and never append to an earlier run across a full same-topic run.
    pub fn enqueue_journal_runs(
        &mut self,
        runs: ReadyRuns,
        mut counts: GatherCounters,
    ) -> GatherCounters {
        for (topic, ordinals) in runs {
            if let Some((_, pending)) = self.ready.iter_mut().rev().find(|(t, _)| *t == topic) {
                if pending.len() + ordinals.len() <= crate::server::MAX_PUBLISH_RUN {
                    pending.extend(ordinals);
                    counts.owner_runs -= 1;
                    counts.same_topic_repeats += 1;
                    continue;
                }
            }
            self.ready.push_back((topic, ordinals));
        }
        counts
    }

    pub fn record_prepared(&mut self, spec: PrepareSpec) {
        if let Some(ordinal) = self.sink.prepare(spec) {
            let _ = self.sink.admit(ordinal);
            self.run_ordinals.push(ordinal);
        }
    }

    pub fn hand_off_run(&mut self) {
        for ordinal in &self.run_ordinals {
            let _ = self.sink.hand_off(*ordinal);
        }
    }

    pub fn complete_run(&mut self, results: &[WriteResult]) -> bool {
        let _ = (
            self.sink.live(),
            self.sink.charged_bytes(),
            self.sink.is_unknown(),
        );
        if let Some(ordinal) = self.run_ordinals.first().copied() {
            if let Some(slot) = self.sink.slot(ordinal) {
                let _ = (
                    slot.topic.as_ref(),
                    slot.charge.bytes,
                    slot.receipt_floor,
                    slot.producer.as_ref(),
                    slot.expected,
                    slot.trace_ord,
                );
            }
        }
        if self.run_ordinals.len() != results.len() {
            self.sink.mark_unknown();
            return false;
        }
        for (ordinal, result) in self
            .run_ordinals
            .iter()
            .copied()
            .zip(results.iter().cloned())
        {
            if !self.sink.complete(ordinal, result) {
                self.sink.mark_unknown();
                return false;
            }
        }
        true
    }

    pub fn take_ready_prefix(&mut self) -> Vec<WriteResult> {
        let ready = self.sink.take_ready_prefix();
        self.run_ordinals.clear();
        ready
    }

    pub fn mark_unknown(&mut self) {
        self.sink.mark_unknown();
        self.run_ordinals.clear();
        self.gather = TopicGather::default();
        self.held_writes.clear();
        self.ready.clear();
        self.active.clear();
        self.flights.clear();
    }

    pub fn hold_write(&mut self, ordinal: u64, write: crate::server::QueuedWrite) {
        if self.held_writes.is_empty() {
            self.held_writes.resize_with(MAX_RESULT_SLOTS, || None);
        }
        self.held_writes[self.sink.index(ordinal)] = Some(write);
    }

    pub fn take_held_run(&mut self, ordinals: &[u64]) -> Vec<crate::server::QueuedWriteSlot> {
        ordinals
            .iter()
            .map(|&ord| self.held_writes[self.sink.index(ord)].take())
            .collect()
    }

    pub fn finish_lane(&mut self, (topic, ordinals, result): LaneReply) -> bool {
        let valid = self.active.remove(&topic)
            && result.is_ok_and(|results| {
                results.len() == ordinals.len()
                    && ordinals.into_iter().zip(results).all(|(ord, result)| {
                        self.sink.slot(ord).is_some_and(|slot| slot.topic == topic)
                            && self.sink.complete(ord, result)
                    })
            });
        if !valid {
            self.mark_unknown();
        }
        valid
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_coalescing_preserves_ready_order_and_never_skips_a_newer_run() {
        let mut stage = SessionPublishStage::default();
        stage.active.insert(Arc::from("a"));
        let mut submit = |topic: &str, start: u64, len: u64| {
            let mut gather = TopicGather::default();
            for ordinal in start..start + len {
                assert!(gather.stage(Arc::from(topic), ordinal, 1));
            }
            let (runs, counts) = gather.take_ready_runs();
            stage.enqueue_journal_runs(runs, counts)
        };
        assert_eq!(submit("a", 0, 63).owner_runs, 1);
        assert_eq!(submit("b", 63, 1).owner_runs, 1);
        assert_eq!(submit("a", 64, 2).owner_runs, 1);
        let merged = submit("a", 66, 1);
        assert_eq!(merged.owner_runs, 0);
        assert_eq!(merged.same_topic_repeats, 1);
        assert_eq!(merged.ready_items, 1);
        assert_eq!(stage.ready.len(), 3);
        assert_eq!(stage.ready[0].1, (0..63).collect::<Vec<_>>());
        assert_eq!(stage.ready[1].1, [63]);
        assert_eq!(stage.ready[2].1, [64, 65, 66]);
        assert!(stage.active.contains("a"));
    }
    use crate::ack::AckLevel;
    use volts_types::ErrorCode;

    fn ack(rid: &str, offset: u64) -> WriteResult {
        (
            rid.to_string(),
            Ok(Ack::new(AckLevel::Applied, offset, ReceiptLevel::Applied)),
        )
    }

    fn err(rid: &str) -> WriteResult {
        (
            rid.to_string(),
            Err(VoltsError::coded(ErrorCode::BadSchema, "bad", false)),
        )
    }

    #[test]
    fn dropped_reply_after_commit_does_not_ack_through_the_gap() {
        let mut stage = SessionPublishStage::default();
        for rid in ["A", "B"] {
            let topic: Arc<str> = rid.into();
            stage.active.insert(topic.clone());
            let ord = stage
                .sink
                .prepare(PrepareSpec {
                    rid: rid.into(),
                    topic,
                    bytes: 7,
                    receipt_floor: None,
                    producer: None,
                    expected: None,
                    trace_ord: 0,
                })
                .unwrap();
            assert!(stage.sink.hand_off(ord));
        }
        assert!(stage.finish_lane(("B".into(), vec![1], Ok(vec![ack("B", 1)]))));
        assert!(stage.sink.take_ready_prefix().is_empty());
        assert!(!stage.finish_lane((
            "A".into(),
            vec![0],
            Err(crate::topic_commit::OutcomeUnknown)
        )));
        assert!(stage.sink.is_unknown());
        assert!(stage.sink.take_ready_prefix().is_empty());
        assert!(stage.active.is_empty() && stage.ready.is_empty());
    }

    #[test]
    fn ready_prefix_stops_at_the_first_gap() {
        let mut sink = CompletionSink::new(8);
        let topic: Arc<str> = Arc::from("events");
        let spec = |rid: &str, topic: Arc<str>, trace_ord: u64| PrepareSpec {
            rid: rid.into(),
            topic,
            bytes: 8,
            receipt_floor: None,
            producer: None,
            expected: None,
            trace_ord,
        };
        let a = sink.prepare(spec("a", topic.clone(), 0)).unwrap();
        let b = sink.prepare(spec("b", topic.clone(), 1)).unwrap();
        let c = sink.prepare(spec("c", topic, 2)).unwrap();
        assert!(sink.admit(a) && sink.admit(b) && sink.admit(c));
        assert!(sink.hand_off(a) && sink.hand_off(b) && sink.hand_off(c));
        assert!(sink.complete(b, ack("b", 2)));
        assert!(sink.take_ready_prefix().is_empty());
        assert!(sink.complete(a, ack("a", 1)));
        let prefix = sink.take_ready_prefix();
        assert_eq!(prefix.len(), 2);
        assert_eq!(prefix[0].0, "a");
        assert_eq!(prefix[1].0, "b");
        assert!(sink.complete(c, err("c")));
        let rest = sink.take_ready_prefix();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].0, "c");
        assert_eq!(sink.live(), 0);
        assert!(!sink.is_unknown());
        assert_eq!(sink.charged_bytes(), 0);
        let _ = (MAX_TOPIC_BUCKETS, MAX_DISPATCH_LANES, MAX_RESULT_SLOTS);
    }

    #[test]
    fn unknown_outcome_emits_no_later_prefix() {
        let mut sink = CompletionSink::new(4);
        let topic: Arc<str> = Arc::from("events");
        let spec = |rid: &str, topic: Arc<str>, trace_ord: u64| PrepareSpec {
            rid: rid.into(),
            topic,
            bytes: 8,
            receipt_floor: None,
            producer: None,
            expected: None,
            trace_ord,
        };
        let a = sink.prepare(spec("a", topic.clone(), 0)).unwrap();
        let b = sink.prepare(spec("b", topic, 1)).unwrap();
        sink.admit(a);
        sink.admit(b);
        sink.hand_off(a);
        sink.hand_off(b);
        sink.complete(b, ack("b", 2));
        sink.mark_unknown();
        assert!(sink.take_ready_prefix().is_empty());
        assert_eq!(sink.slot(b).unwrap().state, SlotState::Unknown);
    }

    #[test]
    fn ring_refuses_reuse_until_release() {
        let mut sink = CompletionSink::new(2);
        let topic: Arc<str> = Arc::from("events");
        let spec = |rid: &str, topic: Arc<str>, trace_ord: u64| PrepareSpec {
            rid: rid.into(),
            topic,
            bytes: 1,
            receipt_floor: None,
            producer: None,
            expected: None,
            trace_ord,
        };
        let a = sink.prepare(spec("a", topic.clone(), 0)).unwrap();
        let b = sink.prepare(spec("b", topic.clone(), 1)).unwrap();
        assert!(sink.prepare(spec("c", topic.clone(), 2)).is_none());
        sink.admit(a);
        sink.hand_off(a);
        sink.complete(a, ack("a", 1));
        assert_eq!(sink.take_ready_prefix().len(), 1);
        let c = sink.prepare(spec("c", topic, 2)).unwrap();
        assert_eq!(c, 2);
        assert_eq!(sink.slot(b).unwrap().rid, "b");
    }

    #[test]
    fn result_identity_must_follow_original_rids() {
        let results = vec![ack("a", 1), err("b")];
        assert!(results_match_rids(["a", "b"], &results));
        assert!(!results_match_rids(["b", "a"], &results));
        assert!(!results_match_rids(["a"], &results));
    }
}

#[test]
fn ready_runs_count_only_the_current_turn() {
    for (turn_size, expected_runs) in [(128, 40), (64, 80), (32, 128)] {
        let mut gather = TopicGather::default();
        let mut total = 0;
        for start in (0..128).step_by(turn_size) {
            for n in start..start + turn_size {
                assert!(gather.stage(format!("t{}", n % 40).into(), n as u64, 7));
            }
            let (runs, counts) = gather.take_ready_runs();
            assert_eq!(counts.ready_items, turn_size as u64);
            assert_eq!(counts.staged_bytes, counts.ready_items * 7);
            assert_eq!(counts.owner_runs, runs.len() as u64);
            assert_eq!(counts.unique_topics, counts.owner_runs);
            assert_eq!(
                counts.same_topic_repeats + counts.owner_runs,
                counts.ready_items
            );
            total += runs.len();
            let (empty, zero) = gather.take_ready_runs();
            assert!(empty.is_empty());
            assert_eq!(zero, GatherCounters::default());
        }
        assert_eq!(total, expected_runs);
    }
}
