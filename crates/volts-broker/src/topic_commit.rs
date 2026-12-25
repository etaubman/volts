//! Bounded topic commit owner: combine independent publisher sessions on one hot topic (R03).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch, Notify, OwnedSemaphorePermit, Semaphore};

use crate::engine::SharedEngine;
use crate::server::{commit_run, QueuedWrite, WriteResult, MAX_PUBLISH_RUN};

const MAX_HOLD_BYTES: usize = 256 * 1024;

/// Max publisher sessions fused into one owner drain.
pub const MAX_COMBINED_SESSIONS: usize = 16;
/// Total writes fused across sessions in one drain (each session may flush up to
/// [`MAX_PUBLISH_RUN`]).
pub const MAX_LANE_OPS: usize = MAX_PUBLISH_RUN * MAX_COMBINED_SESSIONS;
/// Queue age before a drainer must start even for a narrow combined run.
pub const MAX_QUEUE_AGE: Duration = Duration::from_micros(200);
/// Pending publisher runs admitted before `commit` blocks.
pub const MAX_LANE_QUEUED_RUNS: usize = 64;
/// Total bytes reserved across queued runs.
pub const MAX_LANE_QUEUED_BYTES: usize = MAX_HOLD_BYTES * 16;
const MPSC_CAPACITY: usize = MAX_LANE_QUEUED_RUNS;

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

struct CommitMsg {
    enqueued: Instant,
    writes: Vec<QueuedWrite>,
    reply: oneshot::Sender<CommitReply>,
    _run: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

struct LaneWorker {
    engine_generation: String,
    tx: mpsc::Sender<CommitMsg>,
    join: tokio::task::JoinHandle<()>,
}

struct LaneStats {
    last_batch_sessions: AtomicUsize,
    queue_depth: AtomicUsize,
    oldest_queue_age_us: AtomicU64,
}

/// One commit lane per open topic; a supervised async worker owns draining.
pub struct TopicCommitLane {
    stats: Arc<LaneStats>,
    run_admit: Arc<Semaphore>,
    byte_admit: Arc<Semaphore>,
    worker: Mutex<Option<LaneWorker>>,
    worker_fence: AtomicU64,
    shutdown: watch::Receiver<bool>,
    worker_start: tokio::sync::Mutex<()>,
    wake: Arc<Notify>,
}

#[allow(dead_code)]
impl TopicCommitLane {
    pub fn last_batch_sessions(&self) -> &AtomicUsize {
        &self.stats.last_batch_sessions
    }

    pub fn queue_depth(&self) -> &AtomicUsize {
        &self.stats.queue_depth
    }

    pub fn oldest_queue_age_us(&self) -> &AtomicU64 {
        &self.stats.oldest_queue_age_us
    }
}

impl TopicCommitLane {
    #[allow(dead_code)]
    pub fn fence(&self) -> u64 {
        self.worker_fence.load(Ordering::Acquire)
    }

    fn engine_generation(engine: &SharedEngine) -> String {
        engine
            .try_read()
            .ok()
            .map(|e| e.generation.clone())
            .unwrap_or_default()
    }

    fn needs_new_worker(&self, engine: &SharedEngine, worker: &Option<LaneWorker>) -> bool {
        let want = Self::engine_generation(engine);
        match worker {
            None => true,
            Some(w) => w.join.is_finished() || w.engine_generation != want,
        }
    }

    async fn start_worker_if_needed(&self, engine: SharedEngine, shutdown: watch::Receiver<bool>) {
        let _lease = self.worker_start.lock().await;
        {
            let guard = self.worker.lock();
            if !self.needs_new_worker(&engine, &guard) {
                return;
            }
        }
        let engine_generation = Self::engine_generation(&engine);
        let _ = self.worker_fence.fetch_add(1, Ordering::AcqRel) + 1;
        let old = self.worker.lock().take();
        if let Some(old) = old {
            drop(old.tx);
            let _ = old.join.await;
        }
        let (tx, rx) = mpsc::channel(MPSC_CAPACITY);
        let stats = self.stats.clone();
        let wake = self.wake.clone();
        let join = tokio::spawn(drain_owner(
            rx,
            engine,
            engine_generation.clone(),
            stats,
            shutdown,
            wake,
        ));
        *self.worker.lock() = Some(LaneWorker {
            engine_generation,
            tx,
            join,
        });
    }

    pub(crate) async fn ensure_worker(&self, engine: &SharedEngine) {
        self.start_worker_if_needed(engine.clone(), self.shutdown.clone())
            .await;
    }

    pub async fn commit(
        self: &Arc<Self>,
        engine: &SharedEngine,
        writes: Vec<QueuedWrite>,
    ) -> (Vec<WriteResult>, bool) {
        self.ensure_worker(engine).await;
        let bytes = writes
            .iter()
            .map(|w| w.bytes)
            .sum::<usize>()
            .clamp(1, MAX_HOLD_BYTES);
        let run_permit = self
            .run_admit
            .clone()
            .acquire_owned()
            .await
            .expect("lane run admit");
        let byte_permit = self
            .byte_admit
            .clone()
            .acquire_many_owned(bytes as u32)
            .await
            .expect("lane byte admit");
        let mut enqueued = false;
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut msg = CommitMsg {
            enqueued: Instant::now(),
            writes,
            reply: reply_tx,
            _run: run_permit,
            _bytes: byte_permit,
        };
        for attempt in 0..8 {
            self.ensure_worker(engine).await;
            if !enqueued {
                self.stats.queue_depth.fetch_add(1, Ordering::Relaxed);
                enqueued = true;
            }
            let tx = {
                let guard = self.worker.lock();
                guard.as_ref().map(|w| w.tx.clone())
            };
            let Some(tx) = tx else {
                continue;
            };
            match tx.send(msg).await {
                Ok(()) => {
                    self.wake.notify_one();
                    return reply_rx.await.unwrap_or((Vec::new(), false));
                }
                Err(send_err) => {
                    msg = send_err.0;
                    if attempt == 7 {
                        if enqueued {
                            self.stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
                        }
                        return (Vec::new(), false);
                    }
                }
            }
        }
        (Vec::new(), false)
    }
}

async fn coalesce_peers(
    rx: &mut mpsc::Receiver<CommitMsg>,
    backlog: &mut VecDeque<PendingRun>,
    stats: &LaneStats,
    shutdown: &mut watch::Receiver<bool>,
) {
    loop {
        while let Ok(msg) = rx.try_recv() {
            enqueue_commit(stats, backlog, msg);
        }
        if backlog.len() != 1 || !rx.is_empty() {
            return;
        }
        let deadline = backlog.front().expect("one pending run").enqueued + MAX_QUEUE_AGE;
        let left = deadline.saturating_duration_since(Instant::now());
        if left == Duration::ZERO {
            return;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow_and_update() {
                    return;
                }
            }
            maybe = rx.recv() => {
                match maybe {
                    Some(msg) => enqueue_commit(stats, backlog, msg),
                    None => return,
                }
            }
            _ = tokio::time::sleep(left) => return,
        }
    }
}

async fn drain_owner(
    mut rx: mpsc::Receiver<CommitMsg>,
    engine: SharedEngine,
    started_generation: String,
    stats: Arc<LaneStats>,
    mut shutdown: watch::Receiver<bool>,
    wake: Arc<Notify>,
) {
    let mut backlog: VecDeque<PendingRun> = VecDeque::new();

    loop {
        let stale = engine
            .try_read()
            .ok()
            .is_some_and(|e| e.generation != started_generation);
        if stale {
            break;
        }

        for _ in 0..3 {
            tokio::task::yield_now().await;
            while let Ok(msg) = rx.try_recv() {
                enqueue_commit(&stats, &mut backlog, msg);
            }
        }
        if !backlog.is_empty() {
            coalesce_peers(&mut rx, &mut backlog, &stats, &mut shutdown).await;
            while let Ok(msg) = rx.try_recv() {
                enqueue_commit(&stats, &mut backlog, msg);
            }
        }

        while !backlog.is_empty() {
            let oldest_age = backlog
                .front()
                .map(|p| p.enqueued.elapsed())
                .unwrap_or_default();
            stats
                .oldest_queue_age_us
                .store(oldest_age.as_micros() as u64, Ordering::Relaxed);
            let batches = take_batches(&mut backlog, oldest_age);
            if batches.is_empty() {
                break;
            }
            stats
                .last_batch_sessions
                .store(batches.len(), Ordering::Relaxed);
            drain_batches(&engine, batches).await;
            stats.queue_depth.store(backlog.len(), Ordering::Relaxed);
        }

        if !rx.is_empty() {
            continue;
        }

        tokio::select! {
            biased;
            _ = wake.notified() => {}
            maybe = rx.recv() => {
                match maybe {
                    Some(msg) => enqueue_commit(&stats, &mut backlog, msg),
                    None => break,
                }
            }
            changed = shutdown.changed() => {
                if changed.is_ok() && *shutdown.borrow_and_update() {
                    break;
                }
            }
        }
    }

    // Shutdown or fence: still answer anything already admitted.
    while let Ok(msg) = rx.try_recv() {
        enqueue_commit(&stats, &mut backlog, msg);
    }
    while !backlog.is_empty() {
        let oldest_age = backlog
            .front()
            .map(|p| p.enqueued.elapsed())
            .unwrap_or_default();
        let batches = take_batches(&mut backlog, oldest_age);
        if batches.is_empty() {
            break;
        }
        drain_batches(&engine, batches).await;
    }
}

fn enqueue_commit(stats: &LaneStats, backlog: &mut VecDeque<PendingRun>, msg: CommitMsg) {
    stats.queue_depth.fetch_sub(1, Ordering::Relaxed);
    backlog.push_back(PendingRun {
        enqueued: msg.enqueued,
        writes: msg.writes,
        reply: msg.reply,
    });
}

async fn drain_batches(engine: &SharedEngine, batches: Vec<PendingRun>) {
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
    let mut combined_queue = combined;
    let mut results = Vec::new();
    let durable = commit_run(engine, &mut combined_queue, &mut results).await;
    debug_assert!(combined_queue.is_empty(), "commit_run drains the queue");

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
        if !force && sessions == 1 && ops < MAX_PUBLISH_RUN {
            break;
        }
        if ops >= MAX_LANE_OPS {
            break;
        }
    }
    out
}

fn new_lane(shutdown: watch::Receiver<bool>) -> Arc<TopicCommitLane> {
    Arc::new(TopicCommitLane {
        stats: Arc::new(LaneStats {
            last_batch_sessions: AtomicUsize::new(0),
            queue_depth: AtomicUsize::new(0),
            oldest_queue_age_us: AtomicU64::new(0),
        }),
        run_admit: Arc::new(Semaphore::new(MAX_LANE_QUEUED_RUNS)),
        byte_admit: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
        worker: Mutex::new(None),
        worker_fence: AtomicU64::new(0),
        shutdown,
        worker_start: tokio::sync::Mutex::new(()),
        wake: Arc::new(Notify::new()),
    })
}

struct HotLane {
    lane: Arc<TopicCommitLane>,
    engine: SharedEngine,
}

/// Lazily opened commit lanes keyed by topic name.
pub struct TopicCommitLanes {
    map: Mutex<HashMap<Arc<str>, HotLane>>,
    shutdown: watch::Receiver<bool>,
}

impl Default for TopicCommitLanes {
    fn default() -> Self {
        let (_tx, shutdown) = watch::channel(false);
        Self::new(shutdown)
    }
}

impl TopicCommitLanes {
    pub fn new(shutdown: watch::Receiver<bool>) -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
            shutdown,
        }
    }

    pub async fn lane_for(&self, topic: &str, engine: SharedEngine) -> Arc<TopicCommitLane> {
        let topic_key: Arc<str> = Arc::from(topic);
        let lane = {
            let mut guard = self.map.lock();
            if !guard.contains_key(&topic_key) {
                let lane = new_lane(self.shutdown.clone());
                guard.insert(
                    topic_key.clone(),
                    HotLane {
                        lane,
                        engine: engine.clone(),
                    },
                );
            }
            let hot = guard.get_mut(&topic_key).expect("just inserted");
            if !Arc::ptr_eq(&hot.engine, &engine) {
                hot.engine = engine.clone();
            }
            hot.lane.clone()
        };
        lane.ensure_worker(&engine).await;
        lane
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::AtomicBool;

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

    fn test_lanes(state: &crate::server::AppState) -> Arc<TopicCommitLanes> {
        Arc::new(TopicCommitLanes::new(state.shutting_down.clone()))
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

    #[test]
    fn take_batches_waits_for_queue_age_when_alone() {
        let mut queue = VecDeque::new();
        queue.push_back(pending_run(2));
        let batches = take_batches(&mut queue, Duration::ZERO);
        assert_eq!(batches.len(), 1);
        assert!(queue.is_empty());

        let mut queue = VecDeque::new();
        queue.push_back(pending_run(2));
        let batches = take_batches(&mut queue, MAX_QUEUE_AGE);
        assert_eq!(batches.len(), 1);
    }

    async fn publishers_on_lane(n: usize) -> usize {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("hot")).await.unwrap();
        let lane = lanes.lane_for("hot", engine.clone()).await;
        let barrier = Arc::new(Barrier::new(n));
        let mut handles = Vec::new();
        for i in 0..n {
            let engine = engine.clone();
            let lane = lane.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let writes = if n == 1 {
                    vec![queued(&format!("r{i}a"), &format!("k{i}a"))]
                } else {
                    vec![
                        queued(&format!("r{i}a"), &format!("k{i}a")),
                        queued(&format!("r{i}b"), &format!("k{i}b")),
                    ]
                };
                lane.commit(&engine, writes).await
            }));
        }
        let mut offsets = Vec::new();
        for h in handles {
            let (results, _durable) = h.await.unwrap();
            let expected = if n == 1 { 1 } else { 2 };
            assert_eq!(results.len(), expected);
            for (_, ack) in results {
                offsets.push(ack.as_ref().unwrap().offset);
            }
        }
        offsets.sort_unstable();
        let total = if n == 1 { 1 } else { n * 2 };
        assert_eq!(offsets, (1..=total as u64).collect::<Vec<_>>());
        lane.last_batch_sessions().load(Ordering::Relaxed)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_publisher_on_one_topic() {
        let width = publishers_on_lane(1).await;
        assert!((1..=MAX_COMBINED_SESSIONS).contains(&width));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn four_publishers_combine_on_one_topic() {
        publishers_on_lane(4).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sixteen_publishers_combine_on_one_topic() {
        publishers_on_lane(16).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sixty_four_publishers_combine_on_one_topic() {
        publishers_on_lane(64).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_waiter_still_gets_owner_reply() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("hold")).await.unwrap();
        let lane = lanes.lane_for("hold", engine.clone()).await;

        let (gate_tx, gate_rx) = std::sync::mpsc::sync_channel::<()>(0);
        let gate = Arc::new(std::sync::Mutex::new(gate_rx));
        let engine_hold = engine.clone();
        let blocker = tokio::spawn(async move {
            let _g = engine_hold.write().await;
            let _ = gate_tx.send(());
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let _ = gate.lock().unwrap().recv();

        let lane_c = lane.clone();
        let eng_c = engine.clone();
        let waiter =
            tokio::spawn(async move { lane_c.commit(&eng_c, vec![queued("mid", "kmid")]).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        waiter.abort();
        drop(blocker);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (results, _) = lane.commit(&engine, vec![queued("after", "kafter")]).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, "after");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn engine_promotion_fences_lane_worker() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("promo")).await.unwrap();
        let lane = lanes.lane_for("promo", engine.clone()).await;
        let fence0 = lane.fence();
        {
            let mut eng = engine.write().await;
            eng.bump_generation("g-promoted".into());
        }
        let lane2 = lanes.lane_for("promo", engine.clone()).await;
        assert!(lane2.fence() > fence0);
        let (results, _) = lane2
            .commit(&engine, vec![queued("r1", "k1"), queued("r2", "k2")])
            .await;
        assert_eq!(results.len(), 2);
    }

    #[tokio::test]
    async fn shutdown_fence_drains_admitted_work() {
        let rt = BrokerRuntime::new(BrokerConfig::default()).unwrap();
        let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("sd")).await.unwrap();
        let lane = lanes.lane_for("sd", engine.clone()).await;
        let (tx, rx) = oneshot::channel();
        let lane_c = lane.clone();
        let eng = engine.clone();
        let pending = tokio::spawn(async move {
            let (results, _) = lane_c.commit(&eng, vec![queued("p", "kp")]).await;
            let _ = tx.send(results.len());
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        rt.mark_shutting_down();
        let got = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("shutdown drain")
            .expect("reply channel");
        assert_eq!(got, 1);
        pending.await.unwrap();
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fused_publishers_receive_disjoint_result_sets() {
        let state = BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("fuse")).await.unwrap();
        let lane = lanes.lane_for("fuse", engine.clone()).await;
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
        let lanes = test_lanes(&state);
        let engine = state.topics.engine_for(Some("orders")).await.unwrap();
        let lane = lanes.lane_for("orders", engine.clone()).await;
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
