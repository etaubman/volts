//! Background persistence: SOW checkpoints and the service snapshot.
//!
//! An `APPLIED` ACK needs neither. It follows the journal write; the journal's fsync is
//! group-committed (see [`crate::wal_sync`]).

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tracing::error;

use crate::checkpoint_policy::{
    checkpoint_due, maybe_checkpoint_lane, CheckpointPolicy, CheckpointWhen,
};
use crate::durable_lane::{DurableLane, WalSyncQueue};
use crate::durable_service::{persist_service_snapshot, service_snapshot_path};
use crate::engine::SharedEngine;
use crate::metrics::Counters;
use crate::server::AppState;

/// Checkpoints written at the same time. A second one keeps small topics going while a
/// large one is written.
const CHECKPOINTS_AT_ONCE: usize = 2;
/// How often lanes behind their checkpoint are held against the policy.
const CHECK_EVERY: Duration = Duration::from_millis(500);
const RETRY_AFTER: Duration = Duration::from_secs(5);

/// Checkpoints every lane that has entries no checkpoint covers once the policy says so,
/// whoever wrote them: clients, expirations or a replication primary. Lanes are listed by
/// their writes, so a topic that has gone quiet is still checkpointed.
pub(crate) struct CheckpointScheduler {
    policy: CheckpointPolicy,
    counters: Arc<Counters>,
}

struct Waiting {
    lane: Weak<DurableLane>,
    not_before: Option<Instant>,
}

impl CheckpointScheduler {
    pub(crate) fn new(policy: CheckpointPolicy, counters: Arc<Counters>) -> Self {
        Self { policy, counters }
    }

    pub(crate) async fn run(self, queue: Arc<WalSyncQueue>) {
        // Longest listed first; a lane goes to the back once it was checkpointed.
        let mut waiting: Vec<Waiting> = Vec::new();
        let mut running = JoinSet::new();
        loop {
            tokio::select! {
                Some(done) = running.join_next() => {
                    if let Ok((lane, result)) = done {
                        waiting.extend(self.finished(lane, result));
                    }
                }
                _ = queue.uncheckpointed_added(), if waiting.is_empty() => {}
                _ = tokio::time::sleep(CHECK_EVERY), if !waiting.is_empty() => {}
            }
            let new = queue.take_uncheckpointed().into_iter();
            waiting.extend(new.map(|lane| Waiting {
                lane,
                not_before: None,
            }));
            let now = Instant::now();
            waiting.retain(|w| {
                let Some(lane) = w.lane.upgrade() else {
                    return false;
                };
                let held_back = w.not_before.is_some_and(|at| now < at);
                if held_back
                    || running.len() >= CHECKPOINTS_AT_ONCE
                    || !checkpoint_due(&lane, &self.policy)
                {
                    return true;
                }
                let policy = self.policy.clone();
                running.spawn(async move {
                    let result = blocking_checkpoint(&lane, policy, CheckpointWhen::Due).await;
                    (lane, result)
                });
                false
            });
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

/// Saves the service snapshot in one background task, at most every [`PERSIST_DEBOUNCE`].
#[derive(Default)]
pub struct PersistScheduler {
    started: AtomicBool,
    notify: Notify,
}

impl PersistScheduler {
    pub fn request(&self, state: &AppState) {
        if state.data_dir.is_none() {
            return;
        }
        if !self.started.swap(true, Ordering::AcqRel) {
            let st = state.clone();
            tokio::spawn(async move {
                let sched = st.persist.clone();
                let mut failing = false;
                loop {
                    sched.notify.notified().await;
                    tokio::time::sleep(PERSIST_DEBOUNCE).await;
                    let saved = persist_app_state(&st, &st.topics.default_engine()).await;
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

async fn persist_app_state(state: &AppState, engine: &SharedEngine) -> io::Result<()> {
    let Some(ref data_dir) = state.data_dir else {
        return Ok(());
    };
    let checksum = {
        let eng = engine.read().await;
        let cut = eng.committed_offset();
        let checksum = eng.restore_live_views_checksum(cut);
        if eng.durable_lane().is_some() {
            let mut d = crate::sync::lock_unpoisoned(&state.service.derived);
            d.source_cursor = cut;
            d.published_watermark = eng.live_views.join.published_watermark();
            d.plan_revision = crate::sync::lock_unpoisoned(&state.service.policy).revision();
        }
        checksum
    };
    let snap = state.service.to_snapshot(&checksum);
    let path = service_snapshot_path(data_dir);
    tokio::task::spawn_blocking(move || persist_service_snapshot(&path, &snap))
        .await
        .map_err(io::Error::other)?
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
