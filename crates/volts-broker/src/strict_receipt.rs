//! Pipelined strict local-WAL durable receipts (bounded FIFO per session).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use volts_storage::journal::WalReceiptProgress;
use volts_storage::partition::ReceiptLevel;

use crate::ack::Ack;
use crate::durable_lane::{DurableLane, HoldReceiptClassifier};
use volts_types::VoltsError;

pub(crate) type StrictWriteResult = (String, Result<Ack, VoltsError>);

pub(crate) struct PendingStrictRun {
    pub results: Vec<StrictWriteResult>,
    pub receipt_floors: Vec<Option<ReceiptLevel>>,
    pub lane: Arc<DurableLane>,
    pub install_progress: WalReceiptProgress,
    pub deadline: Instant,
    pub outcome_bytes: usize,
    pub replicated: bool,
}

pub(crate) struct StrictReceiptQueue {
    runs: VecDeque<PendingStrictRun>,
    outcomes: usize,
    bytes: usize,
}

#[derive(PartialEq, Eq)]
pub(crate) enum StrictRunStatus {
    Ready,
    Waiting,
    TimedOut,
}

impl StrictReceiptQueue {
    pub fn new() -> Self {
        Self {
            runs: VecDeque::new(),
            outcomes: 0,
            bytes: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    pub fn is_full(&self) -> bool {
        let depth = crate::wal_lane::strict_receipt_pipeline_depth();
        depth > 0 && self.runs.len() >= depth
    }

    fn max_outcomes() -> usize {
        512usize
    }

    fn max_bytes() -> usize {
        256 * 1024
    }

    pub fn has_pending(&self) -> bool {
        !self.runs.is_empty()
    }

    pub fn has_waiting(&self) -> bool {
        self.runs
            .front()
            .is_some_and(|r| classify_pending_run(r) == StrictRunStatus::Waiting)
    }

    pub fn head_deadline(&self) -> Option<Instant> {
        self.runs.front().map(|r| r.deadline)
    }

    pub fn head_lane(&self) -> Option<Arc<DurableLane>> {
        self.runs.front().map(|r| r.lane.clone())
    }

    pub fn can_park(&self, run: &PendingStrictRun) -> bool {
        let depth = crate::wal_lane::strict_receipt_pipeline_depth();
        if depth == 0 {
            return false;
        }
        let outcomes = run.results.len();
        let bytes = run.outcome_bytes;
        self.runs.len() < depth
            && self.outcomes.saturating_add(outcomes) <= Self::max_outcomes()
            && self.bytes.saturating_add(bytes) <= Self::max_bytes()
    }

    pub fn park(&mut self, run: PendingStrictRun) {
        debug_assert!(self.can_park(&run));
        self.outcomes = self.outcomes.saturating_add(run.results.len());
        self.bytes = self.bytes.saturating_add(run.outcome_bytes);
        self.runs.push_back(run);
    }

    pub fn pop_front(&mut self) -> Option<PendingStrictRun> {
        let run = self.runs.pop_front()?;
        self.outcomes = self.outcomes.saturating_sub(run.results.len());
        self.bytes = self.bytes.saturating_sub(run.outcome_bytes);
        Some(run)
    }

    pub fn peek_front_status(&self) -> Option<StrictRunStatus> {
        self.runs.front().map(classify_pending_run)
    }
}

/// Apply durable floors from the coherent install snapshot; returns true when every floor is met.
pub(crate) fn apply_strict_floors(run: &mut PendingStrictRun) -> bool {
    let mut classifier = HoldReceiptClassifier::new(&run.lane, run.install_progress.clone());
    let mut pending = false;
    for (i, floor) in run.receipt_floors.iter().enumerate() {
        let Some(required) = *floor else {
            continue;
        };
        let Some((_, Ok(ack))) = run.results.get_mut(i) else {
            continue;
        };
        let Some(offset) = ack.applied_offset() else {
            continue;
        };
        let achieved = classifier.classify(offset);
        if ReceiptLevel::satisfies(achieved, required) {
            ack.achieved = achieved;
        } else {
            pending = true;
        }
    }
    !pending
}

pub(crate) fn classify_pending_run(run: &PendingStrictRun) -> StrictRunStatus {
    let mut scratch = PendingStrictRun {
        results: run.results.clone(),
        receipt_floors: run.receipt_floors.clone(),
        lane: run.lane.clone(),
        install_progress: run.install_progress.clone(),
        deadline: run.deadline,
        outcome_bytes: run.outcome_bytes,
        replicated: run.replicated,
    };
    if apply_strict_floors(&mut scratch) {
        StrictRunStatus::Ready
    } else if Instant::now() >= run.deadline {
        StrictRunStatus::TimedOut
    } else {
        StrictRunStatus::Waiting
    }
}

pub(crate) fn finalize_strict_timeouts(
    run: &mut PendingStrictRun,
) -> HashMap<String, (u64, ReceiptLevel, ReceiptLevel)> {
    let _ = apply_strict_floors(run);
    let mut classifier = HoldReceiptClassifier::new(&run.lane, run.install_progress.clone());
    let mut timeouts = HashMap::new();
    for (i, floor) in run.receipt_floors.iter().enumerate() {
        let Some(required) = *floor else {
            continue;
        };
        let Some((rid, Ok(ack))) = run.results.get_mut(i) else {
            continue;
        };
        let Some(offset) = ack.applied_offset() else {
            continue;
        };
        let achieved = classifier.classify(offset);
        if ReceiptLevel::satisfies(achieved, required) {
            ack.achieved = achieved;
        } else {
            timeouts.insert(rid.clone(), (offset, achieved, required));
        }
    }
    timeouts
}

/// Wait once on WAL receipt progress with optional session side work.
pub(crate) async fn wait_receipt_progress<S: std::future::Future<Output = ()>>(
    lane: &Arc<DurableLane>,
    deadline: Instant,
    side: S,
) {
    let progress = lane.receipt_progress().notified();
    tokio::pin!(progress);
    tokio::pin!(side);
    progress.as_mut().enable();
    let mut wake = Instant::now() + Duration::from_millis(50);
    loop {
        if Instant::now() >= deadline {
            return;
        }
        wake = wake.min(deadline);
        tokio::select! {
            biased;
            _ = &mut progress => return,
            _ = tokio::time::sleep_until(wake) => {
                wake = Instant::now() + Duration::from_millis(50);
            }
            _ = &mut side => {}
        }
    }
}

pub(crate) fn strict_pipeline_eligible(
    strict_receipt: bool,
    journaled: bool,
    sync_replication: bool,
    has_subscriptions: bool,
) -> bool {
    strict_receipt
        && journaled
        && crate::wal_lane::strict_receipt_pipeline_depth() > 0
        && !sync_replication
        && !has_subscriptions
}

pub(crate) fn record_strict_demand_for_run(
    lane: &Arc<DurableLane>,
    floors: &[Option<ReceiptLevel>],
    results: &[StrictWriteResult],
) {
    let mut max_offset = 0u64;
    let mut count = 0u64;
    for (floor, (_, result)) in floors.iter().zip(results.iter()) {
        if floor.is_none() {
            continue;
        }
        if let Ok(ack) = result {
            if let Some(offset) = ack.applied_offset() {
                max_offset = max_offset.max(offset);
                count += 1;
            }
        }
    }
    if count > 0 {
        lane.note_strict_receipt_demand(max_offset, count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ack::{Ack, AckLevel};
    use crate::durable_lane::DurableLane;
    use crate::engine::Engine;
    use crate::metrics::Counters;

    fn lane_engine(dir: &std::path::Path) -> (Engine, Arc<DurableLane>) {
        let mut eng = Engine::new(
            "g".into(),
            "t".into(),
            "t".into(),
            Arc::new(Counters::default()),
            64,
            64,
            64,
        );
        let lane = DurableLane::open(dir, "g", 1 << 20).unwrap();
        eng.attach_durable(lane.clone());
        (eng, lane)
    }

    #[test]
    fn fifo_queue_respects_depth_and_byte_caps() {
        std::env::set_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH", "2");
        let mut q = StrictReceiptQueue::new();
        let dir = tempfile::tempdir().unwrap();
        let (_eng, lane) = lane_engine(dir.path());
        let progress = lane.partition.lock().unwrap().wal_receipt_progress();
        let mk = |rid: &str| PendingStrictRun {
            results: vec![(
                rid.into(),
                Ok(Ack::new(AckLevel::Applied, 1, ReceiptLevel::Written)),
            )],
            receipt_floors: vec![Some(ReceiptLevel::Durable)],
            lane: lane.clone(),
            install_progress: progress.clone(),
            deadline: Instant::now() + Duration::from_secs(30),
            outcome_bytes: 64,
            replicated: false,
        };
        assert!(q.can_park(&mk("a")));
        q.park(mk("a"));
        assert!(q.can_park(&mk("b")));
        q.park(mk("b"));
        assert!(!q.can_park(&mk("c")));
        assert_eq!(q.pop_front().unwrap().results[0].0, "a");
        q.park(mk("c"));
        assert!(!q.is_empty());
        std::env::remove_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH");
    }
}
