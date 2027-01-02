//! Background persistence: SOW checkpoints and the service snapshot.
//!
//! An `APPLIED` ACK needs neither. It follows the journal write; the journal's fsync is
//! group-committed (see [`crate::wal_sync`]).

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tracing::error;

use crate::checkpoint_policy::{
    checkpoint_due, maybe_checkpoint_lane, CheckpointPolicy, CheckpointWhen,
};
use crate::durable_lane::{DurableLane, WalSyncQueue};
use crate::durable_service::{
    persist_service_snapshot, service_revision_unchanged, service_snapshot_path,
    ServiceRevisionVector,
};
use crate::engine::{Engine, SharedEngine};
use crate::metrics::Counters;
use crate::server::AppState;

/// Checkpoints written at the same time. A second one keeps small topics going while a
/// large one is written.
const CHECKPOINTS_AT_ONCE: usize = 2;
/// Earliest scheduler wake for reconciliation when no lane is due yet.
const RECONCILE_EVERY: Duration = Duration::from_millis(500);
const RETRY_AFTER: Duration = Duration::from_secs(5);

/// Checkpoints every lane that has entries no checkpoint covers once the policy says so,
/// whoever wrote them: clients, expirations or a replication primary. Lanes are listed by
/// their writes, so a topic that has gone quiet is still checkpointed.
pub(crate) struct CheckpointScheduler {
    policy: CheckpointPolicy,
    counters: Arc<Counters>,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct LaneKey(PathBuf);

struct Waiting {
    lane: Weak<DurableLane>,
    /// Retry backoff after a failure.
    not_before: Option<Instant>,
    /// Earliest time interval/count policy allows a cut.
    due_at: Instant,
    generation: u64,
}

#[derive(Eq, PartialEq)]
struct DueLane {
    due: Instant,
    key: LaneKey,
}

impl Ord for DueLane {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.due.cmp(&other.due)
    }
}

impl PartialOrd for DueLane {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl CheckpointScheduler {
    pub(crate) fn new(policy: CheckpointPolicy, counters: Arc<Counters>) -> Self {
        Self { policy, counters }
    }

    fn lane_key(lane: &DurableLane) -> LaneKey {
        LaneKey(lane.partition_dir.clone())
    }

    fn lane_generation(lane: &Arc<DurableLane>) -> u64 {
        Arc::as_ptr(lane) as usize as u64
    }

    fn schedule_lane(
        waiting: &mut HashMap<LaneKey, Waiting>,
        heap: &mut BinaryHeap<Reverse<DueLane>>,
        lane: Weak<DurableLane>,
        not_before: Option<Instant>,
    ) {
        let Some(lane) = lane.upgrade() else {
            return;
        };
        let key = Self::lane_key(&lane);
        let gen = Self::lane_generation(&lane);
        let due_at = not_before.unwrap_or_else(Instant::now);
        match waiting.entry(key.clone()) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(Waiting {
                    lane: Arc::downgrade(&lane),
                    not_before,
                    due_at,
                    generation: gen,
                });
                heap.push(Reverse(DueLane { due: due_at, key }));
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let w = e.get_mut();
                if gen < w.generation {
                    return;
                }
                w.generation = gen;
                w.lane = Arc::downgrade(&lane);
                w.not_before = not_before;
                w.due_at = due_at;
                heap.push(Reverse(DueLane { due: due_at, key }));
            }
        }
    }

    fn refresh_due(
        waiting: &mut HashMap<LaneKey, Waiting>,
        heap: &mut BinaryHeap<Reverse<DueLane>>,
        key: &LaneKey,
        policy: &CheckpointPolicy,
    ) {
        let Some(w) = waiting.get_mut(key) else {
            return;
        };
        let Some(lane) = w.lane.upgrade() else {
            waiting.remove(key);
            return;
        };
        if Self::lane_generation(&lane) != w.generation {
            waiting.remove(key);
            return;
        }
        let now = Instant::now();
        let (Ok(part), Ok(st)) = (lane.partition.try_lock(), lane.checkpoint.try_lock()) else {
            w.due_at = now + Duration::from_millis(50);
            heap.push(Reverse(DueLane {
                due: w.due_at,
                key: key.clone(),
            }));
            return;
        };
        let new_commits = part.committed_offset().saturating_sub(st.last_offset);
        let spacing = Duration::from_secs(policy.interval_secs);
        let mut due_at = st.last_at + spacing;
        if new_commits >= policy.every_commits {
            due_at =
                due_at.max(st.last_at + crate::checkpoint_policy::MIN_COMMIT_TRIGGERED_SPACING);
        }
        if new_commits == 0 {
            due_at = now + RECONCILE_EVERY;
        }
        if let Some(nb) = w.not_before {
            due_at = due_at.max(nb);
        }
        w.due_at = due_at;
        heap.push(Reverse(DueLane {
            due: due_at,
            key: key.clone(),
        }));
    }

    pub(crate) async fn run(self, queue: Arc<WalSyncQueue>) {
        let mut waiting: HashMap<LaneKey, Waiting> = HashMap::new();
        let mut due_heap: BinaryHeap<Reverse<DueLane>> = BinaryHeap::new();
        let mut running = JoinSet::new();
        let mut next_reconcile = Instant::now() + RECONCILE_EVERY;
        loop {
            let sleep_until = due_heap
                .peek()
                .map(|Reverse(d)| d.due)
                .filter(|t| *t > Instant::now())
                .unwrap_or(next_reconcile);
            tokio::select! {
                Some(done) = running.join_next() => {
                    if let Ok((lane, result)) = done {
                        if let Some(w) = self.finished(lane, result) {
                            Self::schedule_lane(&mut waiting, &mut due_heap, w.lane, w.not_before);
                        }
                    }
                }
                _ = queue.uncheckpointed_added(), if waiting.is_empty() => {}
                _ = tokio::time::sleep_until(sleep_until.into()) => {}
            }
            for lane in queue.take_uncheckpointed() {
                Self::schedule_lane(&mut waiting, &mut due_heap, lane, None);
            }
            let now = Instant::now();
            if now >= next_reconcile {
                for key in waiting.keys().cloned().collect::<Vec<_>>() {
                    Self::refresh_due(&mut waiting, &mut due_heap, &key, &self.policy);
                }
                next_reconcile = now + RECONCILE_EVERY;
            }
            waiting.retain(|_, w| w.lane.upgrade().is_some());
            while running.len() < CHECKPOINTS_AT_ONCE {
                let Some(Reverse(top)) = due_heap.pop() else {
                    break;
                };
                if top.due > now {
                    due_heap.push(Reverse(top));
                    break;
                }
                let Some(w) = waiting.get(&top.key) else {
                    continue;
                };
                if w.due_at != top.due {
                    continue;
                }
                let Some(lane) = w.lane.upgrade() else {
                    waiting.remove(&top.key);
                    continue;
                };
                if w.not_before.is_some_and(|at| now < at) {
                    due_heap.push(Reverse(top));
                    break;
                }
                if !checkpoint_due(&lane, &self.policy) {
                    Self::refresh_due(&mut waiting, &mut due_heap, &top.key, &self.policy);
                    continue;
                }
                waiting.remove(&top.key);
                let policy = self.policy.clone();
                running.spawn(async move {
                    let result = blocking_checkpoint(&lane, policy, CheckpointWhen::Due).await;
                    (lane, result)
                });
            }
        }
    }

    /// Returns the lane if it has to be tried again.
    fn finished(&self, lane: Arc<DurableLane>, result: io::Result<bool>) -> Option<Waiting> {
        match result {
            Ok(written) => {
                let count = u64::from(written);
                self.counters
                    .checkpoints
                    .fetch_add(count, Ordering::Relaxed);
                lane.checkpoint_settled();
                None
            }
            Err(e) => {
                error!(partition = %lane.partition_dir.display(), error = %e, "checkpoint failed");
                let failures = &self.counters.checkpoint_failures;
                failures.fetch_add(1, Ordering::Relaxed);
                Some(Waiting {
                    lane: Arc::downgrade(&lane),
                    not_before: Some(Instant::now() + RETRY_AFTER),
                    due_at: Instant::now() + RETRY_AFTER,
                    generation: Self::lane_generation(&lane),
                })
            }
        }
    }
}

async fn blocking_checkpoint(
    lane: &Arc<DurableLane>,
    policy: CheckpointPolicy,
    when: CheckpointWhen,
) -> io::Result<bool> {
    let lane = lane.clone();
    tokio::task::spawn_blocking(move || maybe_checkpoint_lane(&lane, &policy, when))
        .await
        .map_err(io::Error::other)?
}

/// Flush every lane and checkpoint those behind their journal. Returns what failed.
pub(crate) async fn checkpoint_for_shutdown(
    lanes: Vec<Arc<DurableLane>>,
    policy: &CheckpointPolicy,
) -> Vec<String> {
    futures_util::stream::iter(lanes)
        .map(|lane| async move {
            let flush = lane.clone();
            let done = tokio::task::spawn_blocking(move || flush.flush_wal())
                .await
                .map_err(|e| e.to_string())
                .and_then(|r| r.map_err(|e| e.to_string()));
            let done = match done {
                Ok(()) => blocking_checkpoint(&lane, policy.clone(), CheckpointWhen::Behind)
                    .await
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e),
            };
            done.err()
                .map(|e| format!("{}: {e}", lane.partition_dir.display()))
        })
        .buffer_unordered(CHECKPOINTS_AT_ONCE)
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// Coalescing window for the service snapshot after commits.
pub const PERSIST_DEBOUNCE: Duration = Duration::from_millis(250);

/// Tracks the last revision vector that reached disk (S24).
#[derive(Debug, Default)]
pub struct ServicePersistTracker {
    last_saved: Mutex<Option<ServiceRevisionVector>>,
    // One temporary filename per data directory. Hold this lock through
    // rename and revision publication, never across an async engine read.
    writer: Mutex<u64>,
}

impl ServicePersistTracker {
    fn generation(&self) -> u64 {
        *crate::sync::lock_unpoisoned(&self.writer)
    }

    fn publish_capture(
        &self,
        generation: u64,
        path: &std::path::Path,
        snap: &crate::durable_service::ServiceSnapshot,
        revision: ServiceRevisionVector,
    ) -> io::Result<bool> {
        let mut writer = crate::sync::lock_unpoisoned(&self.writer);
        if *writer != generation {
            return Ok(false);
        }
        persist_service_snapshot(path, snap)?;
        self.record_saved(revision);
        *writer += 1;
        Ok(true)
    }

    pub fn record_saved(&self, rev: ServiceRevisionVector) {
        *crate::sync::lock_unpoisoned(&self.last_saved) = Some(rev);
    }

    pub fn last_saved(&self) -> Option<ServiceRevisionVector> {
        crate::sync::lock_unpoisoned(&self.last_saved).clone()
    }
}

/// Saves the service snapshot in one background task, at most every [`PERSIST_DEBOUNCE`].
pub struct PersistScheduler {
    started: AtomicBool,
    notify: Notify,
    pub tracker: Arc<ServicePersistTracker>,
}

impl Default for PersistScheduler {
    fn default() -> Self {
        Self::new(Arc::new(ServicePersistTracker::default()))
    }
}

impl PersistScheduler {
    pub fn new(tracker: Arc<ServicePersistTracker>) -> Self {
        Self {
            started: AtomicBool::new(false),
            notify: Notify::new(),
            tracker,
        }
    }

    pub fn request(&self, state: &AppState) {
        if state.data_dir.is_none() {
            return;
        }
        if !self.started.swap(true, Ordering::AcqRel) {
            let st = state.clone();
            let tracker = self.tracker.clone();
            tokio::spawn(async move {
                let sched = st.persist.clone();
                let mut failing = false;
                loop {
                    sched.notify.notified().await;
                    tokio::time::sleep(PERSIST_DEBOUNCE).await;
                    let saved = persist_app_state(&st, &st.topics.default_engine(), &tracker).await;
                    if let (Err(e), false) = (&saved, failing) {
                        error!(error = %e, "saving the service state failed");
                    }
                    failing = saved.is_err();
                }
            });
        }
        self.notify.notify_one();
    }
}

pub(crate) async fn capture_service_revision(
    state: &AppState,
    engine: &SharedEngine,
) -> ServiceRevisionVector {
    let eng = engine.read().await;
    let cut = eng.committed_offset();
    let checksum = eng.restore_live_views_checksum(cut);
    if eng.durable_lane().is_some() {
        let mut d = crate::sync::lock_unpoisoned(&state.service.derived);
        d.source_cursor = cut;
        d.published_watermark = eng.live_views.join.published_watermark();
        d.plan_revision = crate::sync::lock_unpoisoned(&state.service.policy).revision();
    }
    state.service.revision_vector(&checksum, cut)
}

async fn persist_app_state(
    state: &AppState,
    engine: &SharedEngine,
    tracker: &Arc<ServicePersistTracker>,
) -> io::Result<()> {
    let Some(ref data_dir) = state.data_dir else {
        return Ok(());
    };
    const MAX_CAPTURE_RETRIES: usize = 8;
    for _ in 0..MAX_CAPTURE_RETRIES {
        let generation = tracker.generation();
        let rev_before = capture_service_revision(state, engine).await;
        if tracker
            .last_saved()
            .as_ref()
            .is_some_and(|saved| service_revision_unchanged(saved, &rev_before))
        {
            state
                .counters
                .service_snapshot_skipped
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let checksum = rev_before.live_views_checksum.clone();
        let snap = state.service.to_snapshot(&checksum);
        let rev_after = capture_service_revision(state, engine).await;
        if !service_revision_unchanged(&rev_before, &rev_after) {
            continue;
        }
        let path = service_snapshot_path(data_dir);
        let writer = tracker.clone();
        let published = tokio::task::spawn_blocking(move || {
            writer.publish_capture(generation, &path, &snap, rev_before)
        })
        .await
        .map_err(io::Error::other)??;
        if published {
            return Ok(());
        }
        // Another writer won during capture. Re-read the current revision
        // instead of replacing its snapshot with stale bytes.
    }
    Err(io::Error::other(
        "service snapshot revision advanced during capture; retry on next debounce",
    ))
}

/// Blocking save used at shutdown with the same revision-vector skip as the background task.
pub fn save_service_state_if_changed(
    service: &crate::service_state::ServiceState,
    engine: &Engine,
    data_dir: &std::path::Path,
    tracker: &ServicePersistTracker,
) -> io::Result<bool> {
    // Invalidate pending captures even on an unchanged final revision.
    let mut writer = crate::sync::lock_unpoisoned(&tracker.writer);
    *writer += 1;
    let cut = engine.committed_offset();
    let checksum = engine.restore_live_views_checksum(cut);
    if engine.durable_lane().is_some() {
        let mut d = crate::sync::lock_unpoisoned(&service.derived);
        d.source_cursor = cut;
        d.published_watermark = engine.live_views.join.published_watermark();
        d.plan_revision = crate::sync::lock_unpoisoned(&service.policy).revision();
    }
    let rev = service.revision_vector(&checksum, cut);
    if tracker
        .last_saved()
        .as_ref()
        .is_some_and(|saved| service_revision_unchanged(saved, &rev))
    {
        return Ok(false);
    }
    let snap = service.to_snapshot(&checksum);
    persist_service_snapshot(&service_snapshot_path(data_dir), &snap)?;
    tracker.record_saved(rev);
    Ok(true)
}

pub(crate) type SharedPersist = Arc<PersistScheduler>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use serde_json::json;
    use std::path::Path;

    fn topic(dir: &Path, queue: &Arc<WalSyncQueue>) -> (Engine, Arc<DurableLane>) {
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            Arc::default(),
            1024,
            64,
            64,
        );
        let lane = DurableLane::open(dir, "g", 1 << 20).unwrap();
        lane.serve_with(queue.clone());
        eng.attach_durable(lane.clone());
        (eng, lane)
    }

    fn write(eng: &mut Engine, n: usize) {
        for i in 0..n {
            let data = json!({ "qty": i });
            eng.publish(format!("k{i}"), Some(data), false, None, "p")
                .unwrap();
        }
    }

    fn policy() -> CheckpointPolicy {
        CheckpointPolicy {
            interval_secs: 1,
            ..CheckpointPolicy::default()
        }
    }

    async fn until(what: &str, ok: impl Fn() -> bool) {
        for _ in 0..1_000 {
            if ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{what} did not happen within 10 s");
    }

    #[tokio::test]
    async fn quiet_topics_are_checkpointed_and_one_failing_does_not_stop_another() {
        let (bad_dir, good_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let queue = Arc::new(WalSyncQueue::default());
        let (mut bad_topic, bad) = topic(bad_dir.path(), &queue);
        let (mut good_topic, good) = topic(good_dir.path(), &queue);
        write(&mut bad_topic, 5);
        write(&mut good_topic, 7);
        let in_the_way = bad.partition_dir.join(".checkpoint-5.tmp");
        std::fs::create_dir(&in_the_way).unwrap();
        let counters = Arc::new(Counters::default());
        let scheduler = CheckpointScheduler::new(policy(), counters.clone());
        tokio::spawn(scheduler.run(queue));

        // A lane is covered slightly before its checkpoint is counted, so wait for the count.
        let written = || counters.checkpoints.load(Ordering::Relaxed);
        until("the good checkpoint", || written() == 1).await;
        assert_eq!(good.uncheckpointed_entries(), 0);
        let failed = || counters.checkpoint_failures.load(Ordering::Relaxed);
        until("the bad one failing", || failed() > 0).await;
        assert_eq!(bad.uncheckpointed_entries(), 5);
        assert!(bad.checkpoint.lock().unwrap().last_error.is_some());
        assert_eq!(written(), 1);

        std::fs::remove_dir(&in_the_way).unwrap();
        until("the retry", || written() == 2).await;
        assert_eq!(bad.uncheckpointed_entries(), 0);
        assert!(bad.checkpoint.lock().unwrap().last_error.is_none());

        // Listed again by the next write.
        write(&mut good_topic, 1);
        until("the next one", || written() == 3).await;
        assert_eq!(good.uncheckpointed_entries(), 0);
    }

    #[test]
    fn background_capture_cannot_replace_shutdown_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = service_snapshot_path(dir.path());
        let tracker = ServicePersistTracker::default();
        let service = crate::service_state::ServiceState::default();
        let engine = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            Arc::new(Counters::default()),
            1024,
            16,
            64,
        );
        let generation = tracker.generation();
        let stale = service.to_snapshot("older");
        let revision = stale.revision_vector();
        assert!(save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap());
        let final_bytes = std::fs::read(&path).unwrap();
        let final_revision = tracker.last_saved().unwrap();
        assert_ne!(revision, final_revision);
        assert!(!tracker
            .publish_capture(generation, &path, &stale, revision)
            .unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), final_bytes);
        assert_eq!(tracker.last_saved(), Some(final_revision));
    }

    #[test]
    fn lease_renewal_prevents_unchanged_service_snapshot_skip() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = ServicePersistTracker::default();
        let service = crate::service_state::ServiceState::default();
        let counters = Arc::new(Counters::default());
        let engine = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters,
            1024,
            16,
            64,
        );
        let lease = {
            let mut q = crate::sync::lock_unpoisoned(&service.queue);
            q.enqueue(volts_storage::queue::QueueItem {
                id: "job".into(),
                queue: "q".into(),
                priority: 0,
                enqueue_offset: 1,
                eligible_at_ns: 0,
                payload_digest: "job".into(),
                attempts: 0,
            });
            q.receive("worker", 1, 0, 1).remove(0)
        };
        assert!(save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap());
        assert!(
            !save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap(),
            "unchanged queue must skip"
        );
        {
            let mut q = crate::sync::lock_unpoisoned(&service.queue);
            assert!(q.renew_lease("worker", "job", lease.nonce, 5));
        }
        assert!(
            save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap(),
            "renewal-only queue change must force another snapshot"
        );
    }

    #[test]
    fn unchanged_service_revision_skips_a_second_snapshot_write() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = ServicePersistTracker::default();
        let service = crate::service_state::ServiceState::default();
        let counters = Arc::new(Counters::default());
        let engine = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters,
            1024,
            16,
            64,
        );
        assert!(save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap());
        assert!(tracker.last_saved().is_some());
        let path = service_snapshot_path(dir.path());
        let first_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        assert!(!save_service_state_if_changed(&service, &engine, dir.path(), &tracker).unwrap());
        let second_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
        assert_eq!(first_mtime, second_mtime);
    }

    #[tokio::test]
    async fn shutdown_checkpoints_each_topic_once_and_reports_every_failure() {
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let queue = Arc::new(WalSyncQueue::default());
        let (_topics, lanes): (Vec<_>, Vec<_>) = dirs
            .iter()
            .map(|dir| {
                let (mut eng, lane) = topic(dir.path(), &queue);
                write(&mut eng, 4);
                (eng, lane)
            })
            .unzip();
        let in_the_way = lanes[0].partition_dir.join(".checkpoint-4.tmp");
        std::fs::create_dir(&in_the_way).unwrap();
        let failures = checkpoint_for_shutdown(lanes.clone(), &policy()).await;
        let bad = lanes[0].partition_dir.display().to_string();
        assert!(
            failures.len() == 1 && failures[0].starts_with(&bad),
            "{failures:?}"
        );
        for lane in &lanes[1..] {
            assert_eq!(lane.uncheckpointed_entries(), 0);
            let again = maybe_checkpoint_lane(lane, &policy(), CheckpointWhen::Behind);
            assert!(!again.unwrap(), "nothing left to cover");
        }
    }
}
