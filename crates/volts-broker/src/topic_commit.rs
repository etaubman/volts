//! Bounded topic commit owner: combine independent publisher sessions on one hot topic (R03).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{oneshot, Notify};

use crate::engine::SharedEngine;
use crate::server::{commit_run, QueuedWrite, WriteResult, MAX_PUBLISH_RUN};

/// Max publisher sessions fused into one owner drain.
pub const MAX_COMBINED_SESSIONS: usize = 16;
/// Total writes fused across sessions in one drain (each session may flush up to
/// [`MAX_PUBLISH_RUN`]).
pub const MAX_LANE_OPS: usize = MAX_PUBLISH_RUN * MAX_COMBINED_SESSIONS;
/// Queue age before a drainer must start even for a narrow combined run.
pub const MAX_QUEUE_AGE: Duration = Duration::from_micros(200);

type CommitReply = (Vec<WriteResult>, bool);

struct PendingRun {
    enqueued: Instant,
    writes: Vec<QueuedWrite>,
    reply: oneshot::Sender<CommitReply>,
}

struct CommitSpan {
    start: usize,
    end: usize,
    reply: oneshot::Sender<CommitReply>,
}

#[derive(Default)]
struct LaneState {
    queue: VecDeque<PendingRun>,
    draining: bool,
}

/// One commit lane per open topic.
pub struct TopicCommitLane {
    inner: Mutex<LaneState>,
    notify: Notify,
    pub last_batch_sessions: AtomicUsize,
    pub queue_depth: AtomicUsize,
}

impl TopicCommitLane {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(LaneState::default()),
            notify: Notify::new(),
            last_batch_sessions: AtomicUsize::new(0),
            queue_depth: AtomicUsize::new(0),
        }
    }

    pub async fn commit(
        self: &Arc<Self>,
        engine: &SharedEngine,
        writes: Vec<QueuedWrite>,
    ) -> (Vec<WriteResult>, bool) {
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.inner.lock();
            guard.queue.push_back(PendingRun {
                enqueued: Instant::now(),
                writes,
                reply: tx,
            });
            self.queue_depth.store(guard.queue.len(), Ordering::Relaxed);
        }
        self.notify.notify_waiters();
        Self::wait_committed(self, engine, rx).await
    }

    async fn wait_committed(
        lane: &Arc<Self>,
        engine: &SharedEngine,
        mut rx: oneshot::Receiver<CommitReply>,
    ) -> CommitReply {
        loop {
            Self::maybe_drain(lane, engine).await;
            tokio::select! {
                biased;
                v = &mut rx => return v.unwrap_or((Vec::new(), false)),
                _ = lane.notify.notified() => {}
            }
        }
    }

    async fn maybe_drain(lane: &Arc<Self>, engine: &SharedEngine) {
        let batches = {
            let mut guard = lane.inner.lock();
            if guard.draining || guard.queue.is_empty() {
                return;
            }
            let oldest = guard
                .queue
                .front()
                .map(|p| p.enqueued.elapsed())
                .unwrap_or_default();
            guard.draining = true;
            take_batches(&mut guard.queue, oldest)
        };
        if batches.is_empty() {
            lane.inner.lock().draining = false;
            return;
        }
        lane.last_batch_sessions
            .store(batches.len(), Ordering::Relaxed);

        let mut combined = Vec::new();
        let mut spans: Vec<CommitSpan> = Vec::with_capacity(batches.len());
        for batch in batches {
            let start = combined.len();
            combined.extend(batch.writes);
            let end = combined.len();
            spans.push(CommitSpan {
                start,
                end,
                reply: batch.reply,
            });
        }
        let mut results = Vec::new();
        let durable = commit_run(engine, &mut combined, &mut results).await;
        debug_assert!(combined.is_empty(), "commit_run drains the queue");

        if spans.len() == 1 {
            let span = spans.into_iter().next().expect("one span");
            debug_assert_eq!(results.len(), span.end - span.start);
            let _ = span.reply.send((results, durable));
        } else {
            for span in spans {
                let len = span.end - span.start;
                let slice = results.drain(..len).collect::<Vec<_>>();
                let _ = span.reply.send((slice, durable));
            }
        }
        {
            let mut guard = lane.inner.lock();
            guard.draining = false;
            lane.queue_depth.store(guard.queue.len(), Ordering::Relaxed);
        }
        lane.notify.notify_waiters();
    }
}

fn take_batches(queue: &mut VecDeque<PendingRun>, oldest_age: Duration) -> Vec<PendingRun> {
    let mut out = Vec::new();
    let mut ops = 0usize;
    let mut sessions = 0usize;
    let force = oldest_age >= MAX_QUEUE_AGE || queue.len() > 1;
    while let Some(front) = queue.front() {
        let next = ops + front.writes.len();
        if sessions > 0 && (next > MAX_LANE_OPS || sessions >= MAX_COMBINED_SESSIONS) {
            break;
        }
        let batch = queue.pop_front().unwrap();
        ops += batch.writes.len();
        sessions += 1;
        out.push(batch);
        // A lone young run with room for peers may wait one more batching window.
        if !force && sessions == 1 && ops < MAX_PUBLISH_RUN {
            break;
        }
        if ops >= MAX_LANE_OPS {
            break;
        }
    }
    out
}

/// Lazily opened commit lanes keyed by topic name.
#[derive(Default)]
pub struct TopicCommitLanes {
    map: Mutex<HashMap<String, Arc<TopicCommitLane>>>,
}

impl TopicCommitLanes {
    pub fn lane(&self, topic: &str) -> Arc<TopicCommitLane> {
        let mut guard = self.map.lock();
        guard
            .entry(topic.to_string())
            .or_insert_with(|| Arc::new(TopicCommitLane::new()))
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    use serde_json::json;
    use tokio::sync::Barrier;

    use crate::config::BrokerConfig;
    use crate::engine::PreparedWrite;
    use crate::server::{commit_run, BrokerRuntime, QueuedWrite};

    fn queued(rid: &str, key: &str) -> QueuedWrite {
        QueuedWrite {
            rid: rid.into(),
            write: PreparedWrite::publish(key.into(), Some(json!({"qty": 1})), false, None, None),
            receipt_floor: None,
            producer: None,
            bytes: 64,
        }
    }

    fn pending_run(writes: usize) -> PendingRun {
        let (tx, _rx) = oneshot::channel();
        PendingRun {
            enqueued: Instant::now(),
            writes: (0..writes)
                .map(|i| queued(&format!("r{i}"), &format!("k{i}")))
                .collect(),
            reply: tx,
        }
    }

    #[test]
    fn take_batches_fuses_multiple_full_session_flushes() {
        let mut queue = VecDeque::new();
        for _ in 0..4 {
            queue.push_back(pending_run(MAX_PUBLISH_RUN));
        }
        let batches = take_batches(&mut queue, Duration::ZERO);
        assert_eq!(batches.len(), 4);
        assert_eq!(
            batches.iter().map(|b| b.writes.len()).sum::<usize>(),
            MAX_PUBLISH_RUN * 4
        );
        assert!(queue.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn independent_sessions_combine_on_one_topic() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let engine = state.topics.engine_for(Some("hot")).await.unwrap();
        let lane = Arc::new(TopicCommitLane::new());
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for i in 0..4u8 {
            let engine = engine.clone();
            let lane = lane.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let writes = vec![
                    queued(&format!("r{i}a"), &format!("k{i}a")),
                    queued(&format!("r{i}b"), &format!("k{i}b")),
                ];
                lane.commit(&engine, writes).await
            }));
        }
        let mut offsets = Vec::new();
        for h in handles {
            let (results, _durable) = h.await.unwrap();
            assert_eq!(results.len(), 2);
            for (_, ack) in results {
                offsets.push(ack.as_ref().unwrap().offset);
            }
        }
        offsets.sort_unstable();
        assert_eq!(offsets, (1..=8).collect::<Vec<_>>());
        let width = lane
            .last_batch_sessions
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!((1..=MAX_COMBINED_SESSIONS).contains(&width));
    }

    fn mk_results(rids: &[&str]) -> Vec<crate::server::WriteResult> {
        use crate::ack::{Ack, AckLevel};
        use volts_storage::ReceiptLevel;
        rids.iter()
            .enumerate()
            .map(|(i, rid)| {
                (
                    (*rid).to_string(),
                    Ok(Ack::new(
                        AckLevel::Applied,
                        (i as u64) + 1,
                        ReceiptLevel::Written,
                    )),
                )
            })
            .collect()
    }

    #[test]
    fn distribute_fused_results_preserves_span_order() {
        let mut results = mk_results(&["a0", "a1", "b0", "c0", "c1", "c2"]);
        let mut sessions = Vec::new();
        for (len, label) in [(2usize, "s0"), (1, "s1"), (3, "s2")] {
            let slice = results.drain(..len).collect::<Vec<_>>();
            let rids: Vec<String> = slice.into_iter().map(|(r, _)| r).collect();
            sessions.push((label, rids));
        }
        assert!(results.is_empty());
        assert_eq!(sessions[0].1, ["a0", "a1"]);
        assert_eq!(sessions[1].1, ["b0"]);
        assert_eq!(sessions[2].1, ["c0", "c1", "c2"]);
    }

    #[test]
    fn distribute_fused_results_run_sizes() {
        for run in [1usize, 8, 64] {
            let rids: Vec<String> = (0..run).map(|i| format!("r{i}")).collect();
            let refs: Vec<&str> = rids.iter().map(String::as_str).collect();
            let mut results = mk_results(&refs);
            let slice = results.drain(..run).collect::<Vec<_>>();
            assert_eq!(slice.len(), run);
            assert!(results.is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fused_publishers_receive_disjoint_result_sets() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let engine = state.topics.engine_for(Some("fuse")).await.unwrap();
        let lane = Arc::new(TopicCommitLane::new());
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::new();
        for i in 0..16u8 {
            let engine = engine.clone();
            let lane = lane.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let rid = format!("pub{i}");
                let (results, _) = lane
                    .commit(&engine, vec![queued(&rid, &format!("k{i}"))])
                    .await;
                (rid, results)
            }));
        }
        let mut seen = HashSet::new();
        for h in handles {
            let (rid, results) = h.await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].0, rid);
            assert!(seen.insert(results[0].0.clone()));
        }
        assert_eq!(seen.len(), 16);
    }

    #[tokio::test]
    async fn lane_matches_direct_commit_run() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let engine = state.topics.engine_for(Some("orders")).await.unwrap();
        let lane = Arc::new(TopicCommitLane::new());
        let (via_lane, _) = lane
            .commit(&engine, vec![queued("a", "k1"), queued("b", "k2")])
            .await;
        let mut direct_writes = vec![queued("c", "k3"), queued("d", "k4")];
        let mut direct = Vec::new();
        commit_run(&engine, &mut direct_writes, &mut direct).await;
        assert_eq!(via_lane.len(), 2);
        assert_eq!(direct.len(), 2);
    }
}
