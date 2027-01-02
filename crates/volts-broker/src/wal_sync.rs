//! Background WAL fsync for durable lanes.
//!
//! A write lists its lane in a [`WalSyncQueue`]. The flusher visits the listed lanes at each
//! interval, and at once when one has filled a group-commit batch, taking no topic's lock.
//!
//! Each lane has at most one sync job in flight (the journal refuses to hand out a second),
//! so a lane's syncs complete in order; jobs for different lanes run concurrently up to a
//! bound, so one slow disk or failing lane does not delay the others. A failed sync is
//! retried once, then the lane is fenced: it rejects further publishes until reopened.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use volts_storage::journal::SyncJob;

use crate::durable_lane::{DurableLane, WalSyncQueue};
use crate::metrics::Counters;

/// Lanes whose fsyncs may run at once.
pub(crate) const DEFAULT_WAL_SYNC_CONCURRENCY: usize = 4;

pub(crate) type SyncRunner =
    Arc<dyn Fn(&DurableLane, &SyncJob) -> std::io::Result<()> + Send + Sync>;

pub(crate) struct WalSyncFlusher {
    max_wait: Duration,
    permits: Arc<Semaphore>,
    run: SyncRunner,
    counters: Arc<Counters>,
}

impl WalSyncFlusher {
    pub(crate) fn new(max_wait: Duration, concurrency: usize, counters: Arc<Counters>) -> Self {
        Self::with_runner(
            max_wait,
            concurrency,
            counters,
            Arc::new(|_, job| job.run()),
        )
    }

    pub(crate) fn with_runner(
        max_wait: Duration,
        concurrency: usize,
        counters: Arc<Counters>,
        run: SyncRunner,
    ) -> Self {
        Self {
            max_wait,
            permits: Arc::new(Semaphore::new(concurrency.max(1))),
            run,
            counters,
        }
    }

    /// Serve the lanes listed in `queue` for as long as the broker runs.
    pub(crate) async fn run(self, queue: Arc<WalSyncQueue>) {
        let mut interval = tokio::time::interval(self.max_wait);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = queue.woken() => {}
            }
            self.tick(&queue.take());
        }
    }

    /// Start a sync job for every lane that owes one and has none in flight, and list again
    /// those still owing. Returns the started jobs so callers (tests) can await them; the
    /// flusher loop drops them.
    pub(crate) fn tick(&self, lanes: &[Arc<DurableLane>]) -> Vec<JoinHandle<()>> {
        let mut started = Vec::new();
        for lane in lanes {
            let (stats, owes, due) = {
                let part = crate::sync::lock_unpoisoned(&lane.partition);
                (
                    part.wal_sync_stats(),
                    part.owes_wal_sync(),
                    part.wal_idle_sync_due(self.max_wait),
                )
            };
            let counted = lane
                .sync
                .inline_syncs
                .swap(stats.inline_syncs, Ordering::Relaxed);
            self.counters
                .wal
                .inline_syncs
                .fetch_add(stats.inline_syncs - counted, Ordering::Relaxed);
            if stats.fenced.is_some() {
                // A fenced lane takes no more writes, so it is not listed again.
                if !lane.sync.fenced.swap(true, Ordering::Relaxed) {
                    self.counters
                        .wal
                        .fenced_lanes
                        .fetch_add(1, Ordering::Relaxed);
                }
                continue;
            }
            if owes {
                lane.list_for_sync();
            }
            if !due {
                continue;
            }
            let Some(reservation) = lane.try_reserve_sync_spawn() else {
                continue;
            };
            started.push(self.spawn(lane.clone(), reservation));
        }
        started
    }

    fn spawn(
        &self,
        lane: Arc<DurableLane>,
        reservation: crate::durable_lane::SyncSpawnReservation,
    ) -> JoinHandle<()> {
        let permits = self.permits.clone();
        let run = self.run.clone();
        let counters = self.counters.clone();
        let max_wait = self.max_wait;
        tokio::spawn(async move {
            let _reservation = reservation;
            let Ok(permit) = permits.acquire_owned().await else {
                return;
            };
            let (job, through) = {
                let mut part = crate::sync::lock_unpoisoned(&lane.partition);
                match part.take_idle_wal_sync(max_wait) {
                    Ok(Some(job)) => {
                        let through = job.through;
                        lane.publish_receipt_progress(part.wal_receipt_progress().version);
                        lane.sync_claimed();
                        (job, through)
                    }
                    Ok(None) => {
                        drop(permit);
                        return;
                    }
                    Err(e) => {
                        tracing::warn!(
                            partition = %lane.partition_dir.display(),
                            error = %e,
                            "wal idle sync claim failed; retaining sync obligation"
                        );
                        lane.list_for_sync();
                        drop(permit);
                        return;
                    }
                }
            };
            let worker = lane.clone();
            let result = tokio::task::spawn_blocking(move || {
                #[cfg(feature = "strict-crash-tests")]
                if through == 1 && worker.wal_sync_stats().written_through == through {
                    volts_storage::failpoint::crash_boundary(&worker.partition_dir, "written");
                }
                let first = run(&worker, &job);
                #[cfg(feature = "strict-crash-tests")]
                if through == 1 && first.is_ok() {
                    volts_storage::failpoint::crash_boundary(&worker.partition_dir, "synced");
                }
                let result = match first {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        counters.wal.sync_retries.fetch_add(1, Ordering::Relaxed);
                        run(&worker, &job)
                    }
                };
                match &result {
                    Ok(()) => counters
                        .wal
                        .background_syncs
                        .fetch_add(1, Ordering::Relaxed),
                    Err(_) => counters.wal.sync_failures.fetch_add(1, Ordering::Relaxed),
                };
                result
            })
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(format!("sync worker: {e}"))));
            drop(permit);
            if let Err(e) = &result {
                tracing::error!(
                    partition = %lane.partition_dir.display(),
                    through,
                    error = %e,
                    "wal fsync failed twice; fencing the lane"
                );
            }
            lane.complete_wal_sync(through, result);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex;
    use std::time::Instant;

    use crate::engine::Engine;

    fn new_engine(topic: &str) -> Engine {
        Engine::new(
            "g".into(),
            topic.into(),
            topic.into(),
            Arc::new(Counters::default()),
            64,
            64,
            64,
        )
    }

    fn lane_engine(dir: &std::path::Path, topic: &str) -> Engine {
        let mut eng = new_engine(topic);
        eng.attach_durable(DurableLane::open(dir, "g", 1 << 20).unwrap());
        eng
    }

    fn publish(eng: &mut Engine, n: usize) -> Vec<serde_json::Value> {
        (0..n)
            .map(|i| {
                eng.publish(
                    format!("k{i}"),
                    Some(serde_json::json!({"i": i})),
                    false,
                    None,
                    &format!("r{i}"),
                )
                .unwrap()
            })
            .collect()
    }

    fn lane(eng: &Engine) -> Arc<DurableLane> {
        eng.durable_lane().unwrap().clone()
    }

    fn stats(eng: &Engine) -> volts_storage::journal::WalSyncStats {
        lane(eng).wal_sync_stats()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_lane_does_not_delay_the_others_and_keeps_its_own_order() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut a, mut b) = (lane_engine(da.path(), "a"), lane_engine(db.path(), "b"));
        let release = Arc::new(AtomicBool::new(false));
        let slow_dir = da.path().to_path_buf();
        let gate = release.clone();
        let counters = Arc::new(Counters::default());
        let flusher = WalSyncFlusher::with_runner(
            Duration::ZERO,
            4,
            counters.clone(),
            Arc::new(move |lane, job| {
                if lane.partition_dir.starts_with(&slow_dir) {
                    while !gate.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(2));
                    }
                }
                job.run()
            }),
        );
        let acks = publish(&mut a, 3);
        publish(&mut b, 3);
        let lanes = [lane(&a), lane(&b)];
        let jobs = flusher.tick(&lanes);
        assert_eq!(jobs.len(), 2);
        let deadline = Instant::now() + Duration::from_secs(5);
        while stats(&b).synced_through < 3 {
            assert!(
                Instant::now() < deadline,
                "fast lane waited on the slow one"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let slow = stats(&a);
        assert_eq!((slow.submitted_through, slow.synced_through), (3, 0));
        assert!(slow.in_flight && slow.oldest_unsynced_ms.is_some());
        // ACKs never claim more than APPLIED while the fsync is outstanding.
        assert!(acks.iter().all(|a| a["level"] == "APPLIED"), "{acks:?}");
        // The slow lane gets no second job until the first settles; the fast one does.
        publish(&mut a, 2);
        publish(&mut b, 2);
        let more = flusher.tick(&lanes);
        assert_eq!(more.len(), 1, "one in-flight job per lane");
        release.store(true, Ordering::Release);
        for j in jobs.into_iter().chain(more) {
            j.await.unwrap();
        }
        assert_eq!(stats(&a).synced_through, 3, "a's first job settled first");
        for j in flusher.tick(&lanes) {
            j.await.unwrap();
        }
        assert_eq!((stats(&a).synced_through, stats(&b).synced_through), (5, 5));
        assert!(flusher.tick(&lanes).is_empty(), "empty jobs are skipped");
        assert_eq!(counters.wal.background_syncs.load(Ordering::Relaxed), 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lane_that_fails_twice_is_fenced_and_the_others_keep_publishing() {
        let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut a, mut b) = (lane_engine(da.path(), "a"), lane_engine(db.path(), "b"));
        let bad = da.path().to_path_buf();
        let counters = Arc::new(Counters::default());
        let attempts = Arc::new(Mutex::new(0));
        let seen = attempts.clone();
        let flusher = WalSyncFlusher::with_runner(
            Duration::ZERO,
            2,
            counters.clone(),
            Arc::new(move |lane, job| {
                if lane.partition_dir.starts_with(&bad) {
                    *seen.lock().unwrap() += 1;
                    return Err(std::io::Error::other("EIO"));
                }
                job.run()
            }),
        );
        publish(&mut a, 1);
        publish(&mut b, 2);
        let big = serde_json::json!({"v": 1, "pad": "p".repeat(4_000)});
        a.publish("big".into(), Some(big), false, None, "x")
            .unwrap();
        let lanes = [lane(&a), lane(&b)];
        for j in flusher.tick(&lanes) {
            j.await.unwrap();
        }
        assert_eq!(*attempts.lock().unwrap(), 2, "retried once before fencing");
        let fenced = stats(&a);
        assert!(
            fenced.fenced.as_deref().unwrap().contains("EIO"),
            "{fenced:?}"
        );
        assert_eq!((fenced.synced_through, fenced.sync_failures), (0, 1));
        let err = a
            .publish("late".into(), Some(serde_json::json!({})), false, None, "x")
            .unwrap_err();
        let volts_types::VoltsError::Coded {
            code, retryable, ..
        } = err;
        assert_eq!(code, volts_types::ErrorCode::CorruptLog);
        assert!(!retryable, "a fenced lane does not recover by retrying");
        // A refused write leaves the document it would have changed as it was.
        let amend = serde_json::json!({"v": 2, "added": true});
        assert!(a
            .publish("big".into(), Some(amend), false, None, "x")
            .is_err());
        assert!(a.publish("big".into(), None, true, None, "x").is_err());
        let (value, text) = a.stored_doc("big").unwrap();
        assert_eq!(value["v"], 1);
        assert!(value.get("added").is_none());
        assert_eq!(serde_json::to_string(value).unwrap(), text);
        publish(&mut b, 1);
        flusher.tick(&lanes);
        assert_eq!(counters.wal.sync_failures.load(Ordering::Relaxed), 1);
        assert_eq!(counters.wal.sync_retries.load(Ordering::Relaxed), 1);
        assert_eq!(counters.wal.fenced_lanes.load(Ordering::Relaxed), 1);
        assert!(a.stats()["durable"]["walSync"]["fenced"].is_string());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stuck_sync_crosses_the_backstop_and_counts_inline_syncs() {
        let dir = tempfile::tempdir().unwrap();
        let mut eng = new_engine("t");
        eng.attach_durable(DurableLane::open(dir.path(), "g", 4 * 1024).unwrap());
        let counters = Arc::new(Counters::default());
        let claimed = Arc::new(tokio::sync::Notify::new());
        let started = claimed.clone();
        // Dropping the sender also releases spawn_blocking on test panic.
        // A worker left waiting here would prevent runtime shutdown.
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let flusher = WalSyncFlusher::with_runner(
            Duration::ZERO,
            1,
            counters.clone(),
            Arc::new(move |_, job| {
                started.notify_one();
                let wait = gate.lock().unwrap().recv_timeout(Duration::from_secs(10));
                assert_ne!(wait, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
                job.run()
            }),
        );
        publish(&mut eng, 1);
        let lanes = [lane(&eng)];
        let stuck = flusher.tick(&lanes);
        assert_eq!(stuck.len(), 1);
        // tick only schedules the claim. Starting the burst earlier permits
        // the backstop to sync inline before the worker owns the first job.
        tokio::time::timeout(Duration::from_secs(5), claimed.notified())
            .await
            .expect("worker failed to claim the first WAL sync");
        assert_eq!(stats(&eng).submitted_through, 1);
        let pad = "x".repeat(1_024);
        for i in 0..40 {
            eng.publish(
                format!("p{i}"),
                Some(serde_json::json!({"pad": pad})),
                false,
                None,
                "p",
            )
            .unwrap();
        }
        let s = stats(&eng);
        assert!(s.in_flight, "{s:?}");
        assert_eq!((s.synced_through, s.inline_syncs), (0, 0), "{s:?}");
        flusher.tick(&lanes);
        assert_eq!(
            counters.wal.inline_syncs.load(Ordering::Relaxed),
            s.inline_syncs
        );
        drop(release);
        for j in stuck {
            j.await.unwrap();
        }
        for _ in 0..100 {
            if !stats(&eng).in_flight {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!stats(&eng).in_flight, "{:?}", stats(&eng));
        assert!(stats(&eng).synced_through >= 1, "{:?}", stats(&eng));
        assert!(stats(&eng).appended_through > 1, "{:?}", stats(&eng));
    }

    #[test]
    fn deferred_append_stays_applied_until_buffer_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let mut eng = new_engine("t");
        let lane = DurableLane::open(dir.path(), "g", 1 << 20).unwrap();
        eng.attach_durable(lane.clone());
        {
            let mut part = crate::sync::lock_unpoisoned(&lane.partition);
            part.set_deferred_writes(true).unwrap();
        }
        eng.begin_wal_batch();
        eng.publish("k".into(), Some(serde_json::json!({})), false, None, "r")
            .unwrap();
        let snap = eng
            .durable_lane()
            .unwrap()
            .partition
            .lock()
            .unwrap()
            .wal_receipt_progress();
        assert_eq!(snap.stats.appended_through, 1);
        assert_eq!(snap.stats.written_through, 0);
        assert_eq!(
            volts_storage::partition::ReceiptLevel::for_wal_offset(&snap.stats, 1),
            volts_storage::partition::ReceiptLevel::Applied
        );
        if let Some(handle) = eng.end_wal_batch() {
            handle.finish_blocking().unwrap();
        }
        let written = lane.partition.lock().unwrap().wal_receipt_progress();
        assert_eq!(written.stats.written_through, 1);
        assert_eq!(
            volts_storage::partition::ReceiptLevel::for_wal_offset(&written.stats, 1),
            volts_storage::partition::ReceiptLevel::Written
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_spawn_relists_dirty_lane_after_refused_claim() {
        std::env::set_var("VOLTS_WAL_BOUND_SYNC_SPAWN", "1");
        let dir = tempfile::tempdir().unwrap();
        let mut eng = lane_engine(dir.path(), "bound");
        publish(&mut eng, 1);
        let lane = lane(&eng);
        let queue = Arc::new(crate::durable_lane::WalSyncQueue::default());
        lane.serve_with(queue.clone());
        let gate = Arc::new(AtomicBool::new(false));
        let wait = gate.clone();
        let flusher = WalSyncFlusher::with_runner(
            Duration::ZERO,
            2,
            Arc::new(Counters::default()),
            Arc::new(move |_, job| {
                while !wait.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                job.run()
            }),
        );
        let lanes = [lane.clone()];
        let first = flusher.tick(&lanes);
        assert_eq!(first.len(), 1);
        let second = flusher.tick(&lanes);
        assert!(second.is_empty(), "one queued waiter per lane");
        gate.store(true, Ordering::Release);
        for j in first {
            j.await.unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while stats(&eng).synced_through < 1 {
            for j in flusher.tick(&lanes) {
                j.await.unwrap();
            }
            assert!(Instant::now() < deadline, "{:?}", stats(&eng));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        std::env::remove_var("VOLTS_WAL_BOUND_SYNC_SPAWN");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn strict_demand_relists_lane_when_sync_completes_while_more_owed() {
        std::env::set_var("VOLTS_WAL_STRICT_SYNC_BATCH", "2");
        std::env::set_var("VOLTS_WAL_BOUND_SYNC_SPAWN", "1");
        let dir = tempfile::tempdir().unwrap();
        let mut eng = lane_engine(dir.path(), "demand");
        for _ in 0..4 {
            publish(&mut eng, 1);
        }
        let lane = lane(&eng);
        let queue = Arc::new(crate::durable_lane::WalSyncQueue::default());
        lane.serve_with(queue.clone());
        lane.note_strict_receipt_demand(4, 4);
        let flusher = WalSyncFlusher::new(Duration::from_secs(8), 1, Arc::new(Counters::default()));
        let first = flusher.tick(&[lane.clone()]);
        assert_eq!(first.len(), 1);
        publish(&mut eng, 2);
        lane.note_strict_receipt_demand(6, 2);
        for j in first {
            j.await.unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while stats(&eng).synced_through < 4 {
            for j in flusher.tick(&[lane.clone()]) {
                j.await.unwrap();
            }
            assert!(Instant::now() < deadline, "{:?}", stats(&eng));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(stats(&eng).synced_through >= 4);
        std::env::remove_var("VOLTS_WAL_STRICT_SYNC_BATCH");
        std::env::remove_var("VOLTS_WAL_BOUND_SYNC_SPAWN");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fenced_sync_never_advances_synced_through() {
        let dir = tempfile::tempdir().unwrap();
        let mut eng = lane_engine(dir.path(), "fence");
        publish(&mut eng, 1);
        let lane = lane(&eng);
        lane.complete_wal_sync(1, Err(std::io::Error::other("EIO")));
        lane.complete_wal_sync(1, Err(std::io::Error::other("EIO")));
        let s = stats(&eng);
        assert!(s.fenced.is_some());
        assert_eq!(s.synced_through, 0);
        assert!(!volts_storage::partition::ReceiptLevel::satisfies(
            volts_storage::partition::ReceiptLevel::for_wal_offset(&s, 1),
            volts_storage::partition::ReceiptLevel::Durable
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coherent_progress_version_forces_refresh_after_sync() {
        let dir = tempfile::tempdir().unwrap();
        let mut eng = lane_engine(dir.path(), "coh");
        publish(&mut eng, 1);
        let lane = lane(&eng);
        let snap = lane.partition.lock().unwrap().wal_receipt_progress();
        assert!(
            lane.receipt_level_for_offset(&snap, 1)
                >= volts_storage::partition::ReceiptLevel::Written
        );
        lane.complete_wal_sync(1, Ok(()));
        assert_ne!(lane.receipt_progress_version(), snap.version);
        assert_eq!(
            lane.receipt_level_for_offset(&snap, 1),
            volts_storage::partition::ReceiptLevel::Durable
        );
    }
}
