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

#[cfg(test)]
#[path = "../tests/support/strict_queue.rs"]
mod review;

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

    /// Register before reading the watermark. A WAL notification can race a
    /// select turn or precede registration, and notifications are not a ledger.
    pub async fn wait_for_head(&self) {
        let Some(run) = self.runs.front() else {
            return std::future::pending::<()>().await;
        };
        #[cfg(test)]
        if let Some(gate) = review::paused() {
            gate.notified().await;
        }
        let progress = run.lane.receipt_progress().notified();
        tokio::pin!(progress);
        progress.as_mut().enable();
        if classify_pending_run(run) == StrictRunStatus::Waiting {
            let wake = run.deadline.min(Instant::now() + Duration::from_millis(50));
            let _ = tokio::time::timeout_at(wake, progress).await;
        }
    }

    pub fn can_park(&self, run: &PendingStrictRun) -> bool {
        let depth = crate::wal_lane::strict_receipt_pipeline_depth();
        if depth == 0 {
            return false;
        }
        let outcomes = run.results.len();
        let bytes = run.outcome_bytes;
        let fits = self.runs.len() < depth
            && self.outcomes.saturating_add(outcomes) <= Self::max_outcomes()
            && self.bytes.saturating_add(bytes) <= Self::max_bytes();
        #[cfg(test)]
        if !fits {
            review::observe(self, review::Event::Full);
        }
        fits
    }

    pub fn park(&mut self, run: PendingStrictRun) {
        debug_assert!(self.can_park(&run));
        self.outcomes = self.outcomes.saturating_add(run.results.len());
        self.bytes = self.bytes.saturating_add(run.outcome_bytes);
        self.runs.push_back(run);
        #[cfg(test)]
        review::observe(self, review::Event::Park);
    }

    pub fn pop_front(&mut self) -> Option<PendingStrictRun> {
        let run = self.runs.pop_front()?;
        self.outcomes = self.outcomes.saturating_sub(run.results.len());
        self.bytes = self.bytes.saturating_sub(run.outcome_bytes);
        #[cfg(test)]
        review::observe(self, review::Event::Release);
        Some(run)
    }

    pub fn peek_front_status(&self) -> Option<StrictRunStatus> {
        #[cfg(test)]
        if self.has_pending() && review::paused().is_some() {
            return Some(StrictRunStatus::Waiting);
        }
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
    // A readiness check never needs to own, clone or mutate a reply.
    let mut classifier = HoldReceiptClassifier::new(&run.lane, run.install_progress.clone());
    let ready = run
        .receipt_floors
        .iter()
        .zip(&run.results)
        .all(|(floor, (_, result))| {
            let (Some(required), Ok(ack)) = (floor, result) else {
                return true;
            };
            ack.applied_offset().is_none_or(|offset| {
                ReceiptLevel::satisfies(classifier.classify(offset), *required)
            })
        });
    if ready {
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
    if !floors.iter().any(Option::is_some) {
        return;
    }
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
        #[cfg(test)]
        tests::DEMAND_COUNT.with(|n| n.set(n.get() + count));
        lane.note_strict_receipt_demand(max_offset, count);
    }
}

#[cfg(test)]
pub(crate) fn observed_demand() -> u64 {
    tests::DEMAND_COUNT.with(std::cell::Cell::get)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ack::{Ack, AckLevel};
    use crate::durable_lane::DurableLane;
    use crate::engine::Engine;
    use crate::metrics::Counters;

    thread_local! {
        // Count the requests submitted to the lane independently of fsync timing.
        pub(super) static DEMAND_COUNT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    #[tokio::test(flavor = "current_thread")]
    async fn strict_over_cap_run_registers_each_durable_write_once() {
        use crate::config::BrokerConfig;
        use crate::server::BrokerRuntime;
        use futures_util::{SinkExt, StreamExt};
        use serde_json::{json, Value};
        use std::sync::atomic::AtomicBool;
        use tokio_tungstenite::tungstenite::Message;

        let dir = tempfile::tempdir().unwrap();
        let broker = BrokerRuntime::new(BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        let state = broker.app_state(Arc::new(AtomicBool::new(true)), None);
        let server = tokio::spawn(async move { broker.run_ws_on(listener, state).await });
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let hello =
            json!({"op":"HELLO","rid":"h","versions":[1],"capabilities":["strict_receipt"]});
        ws.send(Message::Text(hello.to_string())).await.unwrap();
        assert!(strict_pipeline_eligible(true, true, false, false));
        // One ordinary parked run and one two-entry run above the queue byte
        // cap. Each individual payload remains within the protocol limit.
        for (count, size) in [(1, 8), (2, 132 * 1024)] {
            let entries: Vec<_> = (0..count)
                .map(|i| {
                    json!({"op":"PUBLISH","topic":"orders","rid":format!("p{i}"),
                        "key":format!("k{i}"),"receipt":"DURABLE","data":{"pad":"x".repeat(size)}})
                })
                .collect();
            let batch = json!({"op":"BATCH","rid":"batch","entries":entries}).to_string();
            assert_eq!(batch.len() > StrictReceiptQueue::max_bytes(), count == 2);
            DEMAND_COUNT.with(|n| n.set(0));
            ws.send(Message::Text(batch)).await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                let mut seen = 0;
                loop {
                    let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
                    let msg: Value = serde_json::from_str(&text).unwrap();
                    if msg["op"] == "HEARTBEAT" || msg["op"] == "WELCOME" {
                        continue;
                    }
                    assert_eq!(msg["op"], "ACK", "{msg}");
                    if msg["rid"] == "batch" {
                        assert_eq!(msg["level"], "RECEIVED", "{msg}");
                        break;
                    }
                    assert_eq!(msg["rid"], format!("p{seen}"));
                    assert_eq!(msg["achieved"], "DURABLE", "{msg}");
                    seen += 1;
                }
                assert_eq!(seen, count);
            })
            .await
            .expect("durable replies before the batch receipt");
            assert_eq!(DEMAND_COUNT.with(std::cell::Cell::get), count);
        }
        server.abort();
    }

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

    #[tokio::test]
    async fn already_ready_head_needs_no_new_wal_notification() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, lane) = lane_engine(dir.path());
        engine.begin_wal_batch();
        engine
            .publish(
                "k".into(),
                Some(serde_json::json!({"i":1})),
                false,
                None,
                "a",
            )
            .unwrap();
        let install_progress = engine
            .end_wal_batch()
            .unwrap()
            .finish()
            .await
            .unwrap()
            .unwrap();
        lane.complete_wal_sync(1, Ok(()));
        let mut q = StrictReceiptQueue::new();
        q.park(PendingStrictRun {
            results: vec![(
                "a".into(),
                Ok(Ack::new(AckLevel::Applied, 1, ReceiptLevel::Written)),
            )],
            receipt_floors: vec![Some(ReceiptLevel::Durable)],
            lane,
            install_progress,
            deadline: Instant::now() + Duration::from_secs(30),
            outcome_bytes: 64,
            replicated: false,
        });
        use futures_util::FutureExt;
        assert!(q.peek_front_status() == Some(StrictRunStatus::Ready));
        assert!(q.wait_for_head().now_or_never().is_some());
        assert!(q.has_pending());
    }

    #[test]
    fn fifo_queue_respects_depth_and_byte_caps() {
        crate::wal_lane::TEST_STRICT_DEPTH.set(Some(2));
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
        crate::wal_lane::TEST_STRICT_DEPTH.set(None);
    }
}
