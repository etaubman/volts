//! Durable partition lane attached to the live broker engine.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use volts_storage::journal::{JournalError, WalReceiptProgress};
use volts_storage::partition::ReceiptLevel;
use volts_storage::partition::{generation_from_str, DurablePartition, ShadowState};
use volts_storage::time_index::SegmentTimes;

use crate::engine::Bookmark;

#[derive(Debug)]
pub(crate) struct LaneCheckpointState {
    pub last_at: Instant,
    /// Committed offset covered by the newest checkpoint.
    pub last_offset: u64,
    /// Copy of the partition store (and row extras) as of the newest checkpoint, advanced
    /// from the WAL for the next one so checkpoints never clone the live store under the
    /// partition lock.
    pub shadow: Option<ShadowState>,
    /// Why the last attempt failed, until one succeeds.
    pub last_error: Option<String>,
}

/// Persistence resources for a single topic. The partition serializes
/// journal updates. A separate checkpoint shadow advances from journal
/// entries so checkpoint encoding does not have to borrow the live store.
pub struct DurableLane {
    pub partition_dir: PathBuf,
    pub partition: Mutex<DurablePartition>,
    pub service_snapshot_path: PathBuf,
    pub producer_seq: AtomicU64,
    /// Highest offset in the journal file, for readers of it that hold no lock.
    written: AtomicU64,
    pub(crate) checkpoint: Mutex<LaneCheckpointState>,
    /// Held while a checkpoint is taken, so a lane never takes two at once. Never take it
    /// while holding any other lock of the lane.
    pub(crate) checkpointing: Mutex<()>,
    /// Serializes checkpoint file cleanup (pruning, manifest, WAL compaction), which runs
    /// without the partition lock. Never take `partition` while holding it.
    pub(crate) checkpoint_io: Mutex<()>,
    /// Held for a whole lookup, so concurrent ones read each segment once.
    times: Mutex<SegmentTimes>,
    pub(crate) sync: LaneSync,
}

/// A lane's place in the background fsync schedule.
#[derive(Default)]
pub(crate) struct LaneSync {
    /// Where the lane announces new writes; unset while no flusher serves it.
    queue: OnceLock<Arc<WalSyncQueue>>,
    queued: AtomicBool,
    /// The flusher was woken for a full batch it has not claimed yet.
    woken: AtomicBool,
    /// Notified when the flusher claims a batch or a sync ends.
    progress: Notify,
    /// The checkpoint scheduler knows this lane has writes no checkpoint covers.
    uncheckpointed: AtomicBool,
    /// What the broker-wide counters already include.
    pub inline_syncs: AtomicU64,
    pub fenced: AtomicBool,
    /// Acquire-loaded generation paired with [`WalReceiptProgress::version`].
    receipt_progress_version: AtomicU64,
    /// A background fsync task is queued or waiting on a permit.
    sync_spawn_pending: AtomicBool,
    /// Bumped when sync scheduling state changes; pairs with `sync_spawn_pending`.
    sync_schedule_generation: AtomicU64,
}

/// Lanes with writes that are not yet on stable storage, each listed once, so the flusher
/// finds them without visiting any topic.
#[derive(Default)]
pub struct WalSyncQueue {
    dirty: Mutex<Vec<Weak<DurableLane>>>,
    wake: Notify,
    /// Lanes with writes no checkpoint covers, for the checkpoint scheduler.
    uncheckpointed: Mutex<Vec<Weak<DurableLane>>>,
    uncheckpointed_added: Notify,
}

impl WalSyncQueue {
    /// Take every listed lane. One written to from here on lists itself again.
    pub(crate) fn take(&self) -> Vec<Arc<DurableLane>> {
        let dirty = std::mem::take(&mut *crate::sync::lock_unpoisoned(&self.dirty));
        let lanes: Vec<_> = dirty.iter().filter_map(Weak::upgrade).collect();
        for lane in &lanes {
            lane.sync.queued.store(false, Ordering::SeqCst);
        }
        lanes
    }

    /// Take the lanes newly behind their checkpoint. Each lists itself again only after
    /// [`DurableLane::checkpoint_settled`].
    pub(crate) fn take_uncheckpointed(&self) -> Vec<Weak<DurableLane>> {
        std::mem::take(&mut *crate::sync::lock_unpoisoned(&self.uncheckpointed))
    }

    /// Completes when a lane was listed for [`Self::take_uncheckpointed`].
    pub(crate) async fn uncheckpointed_added(&self) {
        self.uncheckpointed_added.notified().await
    }

    /// Completes when a lane has filled a group-commit batch.
    pub(crate) async fn woken(&self) {
        self.wake.notified().await
    }
}

impl DurableLane {
    /// Recover the partition under `data_dir` or create an empty one. This
    /// performs filesystem I/O. Open a cold lane outside any topic-directory
    /// lock so unrelated lookups can continue.
    pub fn open(
        data_dir: &std::path::Path,
        generation: &str,
        wal_group_commit_bytes: u64,
    ) -> Result<Arc<Self>, volts_storage::partition::DurableError> {
        Self::open_with_retention(data_dir, generation, wal_group_commit_bytes, 0, 0)
    }

    /// Like [`Self::open`], deleting WAL segments behind checkpoints once more than
    /// `wal_retain_entries` newer entries exist (0 keeps the whole WAL), and rolling
    /// segments at `wal_segment_bytes` (0 keeps the 8 MiB default).
    pub fn open_with_retention(
        data_dir: &std::path::Path,
        generation: &str,
        wal_group_commit_bytes: u64,
        wal_retain_entries: u64,
        wal_segment_bytes: u64,
    ) -> Result<Arc<Self>, volts_storage::partition::DurableError> {
        std::fs::create_dir_all(data_dir)?;
        let part_dir = data_dir.join("partition");
        let gen = generation_from_str(generation);
        let mut partition = DurablePartition::open(&part_dir, gen)?;
        partition.configure_group_commit(wal_group_commit_bytes);
        let background = !matches!(
            crate::wal_lane::effective_for_data_dir(true)
                .unwrap_or(crate::wal_lane::WalSyncMode::BackgroundDeferred),
            crate::wal_lane::WalSyncMode::Inline
        );
        partition.set_background_wal_sync(background);
        partition.set_wal_retention(wal_retain_entries);
        if wal_segment_bytes > 0 {
            partition.set_wal_segment_bytes(wal_segment_bytes);
        }
        let last_offset = partition.latest_checkpoint().map(|c| c.offset).unwrap_or(0);
        let written = AtomicU64::new(partition.committed_offset());
        // Shadow is rebuilt from checkpoint + WAL on first checkpoint (S09).
        let shadow = None;
        Ok(Arc::new(Self {
            partition_dir: part_dir,
            partition: Mutex::new(partition),
            service_snapshot_path: data_dir.join("service_snapshot.json"),
            producer_seq: AtomicU64::new(1),
            written,
            checkpoint: Mutex::new(LaneCheckpointState {
                last_at: Instant::now(),
                last_offset,
                shadow,
                last_error: None,
            }),
            checkpointing: Mutex::new(()),
            checkpoint_io: Mutex::new(()),
            times: Mutex::default(),
            sync: LaneSync::default(),
        }))
    }

    /// Bookmark replaying every journaled entry committed at or after `ts_ns`, from those up
    /// to offset `committed` (exact; blocking).
    pub fn bookmark_at_time(&self, ts_ns: u64, committed: u64) -> Result<Bookmark, JournalError> {
        let first = crate::sync::lock_unpoisoned(&self.times).first_at_or_after(
            &self.partition_dir,
            ts_ns,
            committed,
        )?;
        Ok(match first {
            Some(o) if o > 1 => Bookmark::After(o - 1),
            Some(_) => Bookmark::Epoch,
            None => Bookmark::Now,
        })
    }

    pub fn now_ns() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }

    pub fn maybe_flush_idle(
        &self,
        max_wait: std::time::Duration,
    ) -> Result<(), volts_storage::partition::DurableError> {
        let mut part = crate::sync::lock_unpoisoned(&self.partition);
        part.maybe_flush_idle(max_wait)
    }

    pub fn complete_wal_sync(&self, through: u64, result: std::io::Result<()>) {
        self.disarm_sync_spawn_before_complete();
        let (requested, strict_wake) = {
            let mut part = crate::sync::lock_unpoisoned(&self.partition);
            part.complete_wal_sync(through, result);
            self.publish_receipt_progress(part.wal_receipt_progress().version);
            self.bump_sync_schedule_generation();
            let requested = part.wal_sync_requested();
            let strict_wake =
                part.owes_wal_sync() && part.wal_idle_sync_due(Duration::from_micros(1));
            (requested, strict_wake)
        };
        self.sync.progress.notify_waiters();
        if requested || strict_wake {
            // The batch that filled meanwhile is due now, not at the next interval.
            self.wake_flusher();
        }
    }

    /// Clear a queued fsync spawn reservation before re-evaluating owed sync work.
    pub(crate) fn disarm_sync_spawn_before_complete(&self) {
        if crate::wal_lane::bound_sync_spawn_enabled() {
            self.sync.sync_spawn_pending.store(false, Ordering::Release);
            self.bump_sync_schedule_generation();
        }
    }

    /// Strict receipt installs uncovered offsets: may wake the WAL flusher early.
    pub(crate) fn note_strict_receipt_demand(self: &Arc<Self>, max_offset: u64, count: u64) {
        let wake = {
            let mut part = crate::sync::lock_unpoisoned(&self.partition);
            part.note_strict_wal_demand(max_offset, count)
        };
        if wake && !self.sync.woken.swap(true, Ordering::SeqCst) {
            self.wake_flusher();
        }
    }

    /// Announce this lane's writes to `queue` from now on.
    pub(crate) fn serve_with(self: &Arc<Self>, queue: Arc<WalSyncQueue>) {
        if self.sync.queue.set(queue).is_ok() {
            self.list_for_sync();
            self.list_uncheckpointed();
        }
    }

    fn list_uncheckpointed(self: &Arc<Self>) {
        if let Some(queue) = self.sync.queue.get() {
            if !self.sync.uncheckpointed.swap(true, Ordering::SeqCst) {
                crate::sync::lock_unpoisoned(&queue.uncheckpointed).push(Arc::downgrade(self));
                queue.uncheckpointed_added.notify_one();
            }
        }
    }

    /// The scheduler is done with this lane: it lists itself again if a write came after
    /// the checkpoint, or when the next one comes.
    pub(crate) fn checkpoint_settled(self: &Arc<Self>) {
        self.sync.uncheckpointed.store(false, Ordering::SeqCst);
        if self.uncheckpointed_entries() > 0 {
            self.list_uncheckpointed();
        }
    }

    /// Entries only the journal holds.
    pub(crate) fn uncheckpointed_entries(&self) -> u64 {
        let committed = crate::sync::lock_unpoisoned(&self.partition).committed_offset();
        let covered = crate::sync::lock_unpoisoned(&self.checkpoint).last_offset;
        committed.saturating_sub(covered)
    }

    pub(crate) fn list_for_sync(self: &Arc<Self>) {
        if self.sync.queued.load(Ordering::Acquire) {
            return;
        }
        if let Some(queue) = self.sync.queue.get() {
            if !self.sync.queued.swap(true, Ordering::SeqCst) {
                crate::sync::lock_unpoisoned(&queue.dirty).push(Arc::downgrade(self));
            }
        }
    }

    /// After an append to `part`, this lane's partition.
    pub(crate) fn note_append(self: &Arc<Self>, part: &DurablePartition) {
        self.list_for_sync();
        self.list_uncheckpointed();
        if part.wal_sync_requested() && !self.sync.woken.swap(true, Ordering::SeqCst) {
            self.wake_flusher();
        }
    }

    /// Every entry of `part`, this lane's partition, is in the journal file.
    pub(crate) fn note_written(&self, part: &DurablePartition) {
        self.written
            .store(part.committed_offset(), Ordering::Release);
    }

    pub(crate) fn written_through(&self) -> u64 {
        self.written.load(Ordering::Acquire)
    }

    fn wake_flusher(&self) {
        if let Some(queue) = self.sync.queue.get() {
            queue.wake.notify_one();
        }
    }

    /// The flusher claimed what was unsynced.
    pub(crate) fn sync_claimed(&self) {
        self.sync.woken.store(false, Ordering::SeqCst);
        self.sync.progress.notify_waiters();
    }

    /// Notified when WAL sync progress may have advanced (claim, complete, or inline).
    pub(crate) fn receipt_progress(&self) -> &Notify {
        &self.sync.progress
    }

    /// Wait, without holding the topic, until this lane can take more writes without an
    /// fsync running under one of them.
    pub(crate) async fn sync_room(&self) {
        if self.sync.queue.get().is_none() {
            return;
        }
        loop {
            let progress = self.sync.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if !crate::sync::lock_unpoisoned(&self.partition).wal_sync_behind() {
                return;
            }
            progress.await;
        }
    }

    /// Read the journal watermarks used to determine a write’s achieved receipt level.
    pub fn wal_sync_stats(&self) -> volts_storage::journal::WalSyncStats {
        crate::sync::lock_unpoisoned(&self.partition).wal_sync_stats()
    }

    pub(crate) fn publish_receipt_progress(&self, version: u64) {
        self.sync
            .receipt_progress_version
            .store(version, Ordering::Release);
    }

    pub(crate) fn receipt_progress_version(&self) -> u64 {
        self.sync.receipt_progress_version.load(Ordering::Acquire)
    }

    pub(crate) fn receipt_level_for_offset(
        &self,
        progress: &WalReceiptProgress,
        offset: u64,
    ) -> ReceiptLevel {
        let mut snapshot = progress.clone();
        Self::receipt_level_with_coherent_snapshot(
            self,
            crate::wal_lane::coherent_receipt_progress_enabled(),
            &mut snapshot,
            offset,
        )
    }

    /// Classify `offset` using a coherent install snapshot when enabled.
    ///
    /// When coherent mode is off, always reads fresh [`Self::wal_sync_stats`]. When it is
    /// on, compares the acquire-loaded receipt version to `progress.version` and refreshes
    /// `progress` from the partition lock once per version bump.
    fn receipt_level_with_coherent_snapshot(
        lane: &Self,
        coherent: bool,
        progress: &mut WalReceiptProgress,
        offset: u64,
    ) -> ReceiptLevel {
        if !coherent {
            return ReceiptLevel::for_wal_offset(&lane.wal_sync_stats(), offset);
        }
        if lane.receipt_progress_version() != progress.version {
            lane.refresh_coherent_receipt_progress(progress);
        }
        ReceiptLevel::for_wal_offset(&progress.stats, offset)
    }

    fn refresh_coherent_receipt_progress(&self, progress: &mut WalReceiptProgress) {
        let part = crate::sync::lock_unpoisoned(&self.partition);
        *progress = part.wal_receipt_progress();
        #[cfg(test)]
        COHERENT_RECEIPT_REFRESHES.with(|count| count.set(count.get() + 1));
    }

    fn bump_sync_schedule_generation(&self) {
        self.sync
            .sync_schedule_generation
            .fetch_add(1, Ordering::AcqRel);
    }

    /// Reserve a slot for one queued-or-waiting fsync task for this schedule generation.
    pub(crate) fn try_reserve_sync_spawn(self: &Arc<Self>) -> Option<SyncSpawnReservation> {
        if !crate::wal_lane::bound_sync_spawn_enabled() {
            return Some(SyncSpawnReservation::noop());
        }
        let generation = self.sync.sync_schedule_generation.load(Ordering::Acquire);
        if self.sync.sync_spawn_pending.swap(true, Ordering::AcqRel) {
            return None;
        }
        Some(SyncSpawnReservation {
            lane: Some(Arc::clone(self)),
            generation,
        })
    }

    fn clear_sync_spawn(self: &Arc<Self>, generation: u64) {
        let current = self.sync.sync_schedule_generation.load(Ordering::Acquire);
        if current != generation {
            self.sync.sync_spawn_pending.store(false, Ordering::Release);
            return;
        }
        self.sync.sync_spawn_pending.store(false, Ordering::Release);
        let owes = crate::sync::lock_unpoisoned(&self.partition).owes_wal_sync();
        if owes {
            self.list_for_sync();
            self.wake_flusher();
        }
    }

    pub fn flush_wal(&self) -> Result<(), volts_storage::partition::DurableError> {
        self.block_until_background_sync_idle();
        let mut part = crate::sync::lock_unpoisoned(&self.partition);
        let result = part.flush_wal();
        self.publish_receipt_progress(part.wal_receipt_progress().version);
        self.bump_sync_schedule_generation();
        result
    }

    /// Wait until no background fsync job holds this journal's retired segments.
    pub(crate) fn block_until_background_sync_idle(&self) {
        loop {
            if !crate::sync::lock_unpoisoned(&self.partition)
                .wal_sync_stats()
                .in_flight
            {
                return;
            }
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.block_on(self.wait_background_sync_idle());
                return;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    pub(crate) async fn wait_background_sync_idle(&self) {
        loop {
            let notified = self.receipt_progress().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !crate::sync::lock_unpoisoned(&self.partition)
                .wal_sync_stats()
                .in_flight
            {
                return;
            }
            notified.await;
        }
    }

    /// Write deferred journal bytes to the WAL file without fsync (W1 install step).
    pub(crate) fn install_buffered_writes(
        self: &Arc<Self>,
    ) -> Result<volts_storage::journal::WalReceiptProgress, volts_storage::partition::DurableError>
    {
        let mut part = crate::sync::lock_unpoisoned(&self.partition);
        part.write_buffered()?;
        self.note_written(&part);
        let progress = part.wal_receipt_progress();
        self.publish_receipt_progress(progress.version);
        self.bump_sync_schedule_generation();
        self.list_for_sync();
        self.list_uncheckpointed();
        Ok(progress)
    }

    /// Stable lane identity for coalescing install jobs (pointer bits).
    pub(crate) fn lane_install_id(self: &Arc<Self>) -> u64 {
        Arc::as_ptr(self) as usize as u64
    }
}

/// Clears a lane's queued fsync reservation and re-lists it when still dirty.
pub(crate) struct SyncSpawnReservation {
    lane: Option<Arc<DurableLane>>,
    generation: u64,
}

impl SyncSpawnReservation {
    fn noop() -> Self {
        Self {
            lane: None,
            generation: 0,
        }
    }
}

impl Drop for SyncSpawnReservation {
    fn drop(&mut self) {
        if let Some(lane) = self.lane.take() {
            lane.clear_sync_spawn(self.generation);
        }
    }
}

/// Receipt levels for every ACK in one coalesced commit hold.
///
/// [`crate::wal_lane::coherent_receipt_progress_enabled`] is read once when the hold
/// classifier is constructed (each hold gets a fresh env read; overrides apply between
/// holds, not on every ACK).
pub(crate) struct HoldReceiptClassifier<'a> {
    lane: &'a DurableLane,
    coherent: bool,
    progress: WalReceiptProgress,
}

impl<'a> HoldReceiptClassifier<'a> {
    pub fn new(lane: &'a DurableLane, install_progress: WalReceiptProgress) -> Self {
        Self {
            lane,
            coherent: crate::wal_lane::coherent_receipt_progress_enabled(),
            progress: install_progress,
        }
    }

    pub fn classify(&mut self, offset: u64) -> ReceiptLevel {
        DurableLane::receipt_level_with_coherent_snapshot(
            self.lane,
            self.coherent,
            &mut self.progress,
            offset,
        )
    }
}

#[cfg(test)]
thread_local! {
    static COHERENT_RECEIPT_REFRESHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn take_coherent_refresh_count() -> u64 {
    COHERENT_RECEIPT_REFRESHES.with(|count| {
        let seen = count.get();
        count.set(0);
        seen
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use crate::metrics::Counters;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    fn test_engine(dir: &std::path::Path) -> Engine {
        test_engine_with_generation(dir, "g")
    }

    fn test_engine_with_generation(dir: &std::path::Path, generation: &str) -> Engine {
        let mut eng = Engine::new(
            generation.into(),
            "t".into(),
            "t".into(),
            Arc::new(Counters::default()),
            64,
            64,
            64,
        );
        eng.attach_durable(DurableLane::open(dir, generation, 1 << 20).unwrap());
        eng
    }

    fn install_after_batch(eng: &mut Engine, keys: &[&str]) -> WalReceiptProgress {
        eng.begin_wal_batch();
        for (i, key) in keys.iter().enumerate() {
            eng.publish(
                (*key).into(),
                Some(serde_json::json!({"i": i})),
                false,
                None,
                &format!("r{i}"),
            )
            .unwrap();
        }
        let handle = eng.end_wal_batch().expect("durable batch");
        handle.finish_blocking().unwrap().expect("install progress")
    }

    fn conservative_levels(lane: &DurableLane, offsets: &[u64]) -> Vec<ReceiptLevel> {
        offsets
            .iter()
            .map(|&offset| ReceiptLevel::for_wal_offset(&lane.wal_sync_stats(), offset))
            .collect()
    }

    fn coherent_env(on: bool) {
        if on {
            std::env::set_var("VOLTS_WAL_COHERENT_RECEIPTS", "1");
        } else {
            std::env::set_var("VOLTS_WAL_COHERENT_RECEIPTS", "0");
        }
    }

    fn clear_coherent_env() {
        std::env::remove_var("VOLTS_WAL_COHERENT_RECEIPTS");
    }

    #[test]
    fn hold_classifier_matches_conservative_across_hold_sizes() {
        coherent_env(true);
        for n in [1usize, 8, 16, 64] {
            let dir = tempfile::tempdir().unwrap();
            let mut eng = test_engine(dir.path());
            let lane = eng.durable_lane().unwrap().clone();
            let keys: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
            let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
            let progress = install_after_batch(&mut eng, &key_refs);
            // Mixed success offsets, deliberate duplicates, and gaps (rejections skip classification).
            let offsets: Vec<u64> = (0..n)
                .flat_map(|i| {
                    let off = (i as u64) + 1;
                    if i % 5 == 0 {
                        vec![off, off]
                    } else if i % 7 == 0 {
                        Vec::new()
                    } else {
                        vec![off]
                    }
                })
                .collect();
            let expected = conservative_levels(&lane, &offsets);
            let mut classifier = HoldReceiptClassifier::new(&lane, progress);
            for (&offset, &level) in offsets.iter().zip(&expected) {
                assert_eq!(classifier.classify(offset), level, "n={n} offset={offset}");
            }
        }
        clear_coherent_env();
    }

    #[test]
    fn hoisted_hold_classifier_shares_one_coherent_refresh_across_runs() {
        coherent_env(true);
        let _ = take_coherent_refresh_count();
        let dir = tempfile::tempdir().unwrap();
        let mut eng = test_engine(dir.path());
        let lane = eng.durable_lane().unwrap().clone();
        let keys: Vec<String> = (0..8).map(|i| format!("k{i}")).collect();
        let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let stale = install_after_batch(&mut eng, &key_refs);
        lane.complete_wal_sync(8, Ok(()));
        let run_a: Vec<u64> = (1..=4).collect();
        let run_b: Vec<u64> = (5..=8).collect();
        let expected = conservative_levels(&lane, &(1..=8).collect::<Vec<_>>());
        let mut hoisted = HoldReceiptClassifier::new(&lane, stale.clone());
        for offset in run_a.iter().chain(run_b.iter()) {
            assert_eq!(hoisted.classify(*offset), expected[(*offset as usize) - 1]);
        }
        assert_eq!(
            take_coherent_refresh_count(),
            1,
            "one coherent refresh for the whole hold"
        );
        let _ = take_coherent_refresh_count();
        for offsets in [&run_a[..], &run_b[..]] {
            let mut per_run = HoldReceiptClassifier::new(&lane, stale.clone());
            for &offset in offsets {
                assert_eq!(per_run.classify(offset), expected[(offset as usize) - 1]);
            }
        }
        assert_eq!(
            take_coherent_refresh_count(),
            2,
            "per-run classifiers repeat the version refresh"
        );
        clear_coherent_env();
    }

    #[test]
    fn hold_classifier_refreshes_once_after_sync_version_bumps() {
        coherent_env(true);
        let _ = take_coherent_refresh_count();
        let dir = tempfile::tempdir().unwrap();
        let mut eng = test_engine(dir.path());
        let lane = eng.durable_lane().unwrap().clone();
        let keys: Vec<String> = (0..64).map(|i| format!("k{i}")).collect();
        let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let stale = install_after_batch(&mut eng, &key_refs);
        lane.complete_wal_sync(64, Ok(()));
        let offsets: Vec<u64> = (1..=64).collect();
        let expected = conservative_levels(&lane, &offsets);
        let mut classifier = HoldReceiptClassifier::new(&lane, stale);
        for (&offset, &level) in offsets.iter().zip(&expected) {
            assert_eq!(classifier.classify(offset), level);
        }
        assert_eq!(
            take_coherent_refresh_count(),
            1,
            "one partition refresh for the version bump, not per ACK"
        );
        clear_coherent_env();
    }

    #[test]
    fn hold_classifier_coherent_disabled_reads_fresh_stats_each_ack() {
        clear_coherent_env();
        coherent_env(false);
        let _ = take_coherent_refresh_count();
        let dir = tempfile::tempdir().unwrap();
        let mut eng = test_engine(dir.path());
        let lane = eng.durable_lane().unwrap().clone();
        let progress = install_after_batch(&mut eng, &["a", "b", "c"]);
        lane.complete_wal_sync(3, Ok(()));
        let mut classifier = HoldReceiptClassifier::new(&lane, progress);
        for offset in 1..=3 {
            assert_eq!(
                classifier.classify(offset),
                ReceiptLevel::Durable,
                "conservative path after sync"
            );
        }
        assert_eq!(take_coherent_refresh_count(), 0);
        clear_coherent_env();
    }

    #[test]
    fn coherent_snapshot_never_promotes_written_from_appended_alone() {
        coherent_env(true);
        let dir = tempfile::tempdir().unwrap();
        let mut eng = test_engine(dir.path());
        let lane = eng.durable_lane().unwrap().clone();
        {
            let mut part = crate::sync::lock_unpoisoned(&lane.partition);
            part.set_deferred_writes(true).unwrap();
        }
        eng.begin_wal_batch();
        eng.publish("k".into(), Some(serde_json::json!({})), false, None, "r")
            .unwrap();
        let buffered = crate::sync::lock_unpoisoned(&lane.partition).wal_receipt_progress();
        assert_eq!(buffered.stats.appended_through, 1);
        assert_eq!(buffered.stats.written_through, 0);
        let mut classifier = HoldReceiptClassifier::new(&lane, buffered);
        assert_eq!(classifier.classify(1), ReceiptLevel::Applied);
        let handle = eng.end_wal_batch().unwrap();
        let installed = handle.finish_blocking().unwrap().unwrap();
        let mut classifier = HoldReceiptClassifier::new(&lane, installed);
        assert_eq!(classifier.classify(1), ReceiptLevel::Written);
        clear_coherent_env();
    }

    #[test]
    fn stale_install_snapshot_refreshes_after_fencing() {
        coherent_env(true);
        let dir = tempfile::tempdir().unwrap();
        let mut eng = test_engine(dir.path());
        let lane = eng.durable_lane().unwrap().clone();
        let stale = install_after_batch(&mut eng, &["k"]);
        lane.complete_wal_sync(1, Err(std::io::Error::other("EIO")));
        lane.complete_wal_sync(1, Err(std::io::Error::other("EIO")));
        let stats = lane.wal_sync_stats();
        assert!(stats.fenced.is_some(), "{stats:?}");
        let mut classifier = HoldReceiptClassifier::new(&lane, stale);
        assert_eq!(
            classifier.classify(1),
            ReceiptLevel::for_wal_offset(&stats, 1),
            "fenced stats replace a pre-fence install snapshot"
        );
        clear_coherent_env();
    }

    #[test]
    fn reopened_lane_does_not_classify_from_prior_generation_snapshot() {
        coherent_env(true);
        let dir = tempfile::tempdir().unwrap();
        let mut eng_a = test_engine_with_generation(dir.path(), "gen-a");
        let lane_a = eng_a.durable_lane().unwrap().clone();
        let prior_snap = install_after_batch(&mut eng_a, &["k"]);
        lane_a.publish_receipt_progress(prior_snap.version);
        drop(eng_a);
        drop(lane_a);

        let eng_b = test_engine_with_generation(dir.path(), "gen-b");
        let lane_b = eng_b.durable_lane().unwrap().clone();
        let mut classifier = HoldReceiptClassifier::new(&lane_b, prior_snap);
        assert_eq!(
            classifier.classify(1),
            ReceiptLevel::for_wal_offset(&lane_b.wal_sync_stats(), 1),
            "reopened lane must not trust another generation's snapshot"
        );
        clear_coherent_env();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn receipt_progress_notified_on_complete_wal_sync() {
        let dir = tempfile::tempdir().unwrap();
        let lane = DurableLane::open(dir.path(), "g", 0).unwrap();
        let woke = Arc::new(AtomicBool::new(false));
        let woke_wait = woke.clone();
        let lane_wait = lane.clone();
        let waiter = tokio::spawn(async move {
            let progress = lane_wait.receipt_progress().notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            progress.await;
            woke_wait.store(true, Ordering::SeqCst);
        });
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!waiter.is_finished());
        lane.complete_wal_sync(1, Ok(()));
        let _ = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("progress should wake");
        assert!(woke.load(Ordering::SeqCst));
    }
}
