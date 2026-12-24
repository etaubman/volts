//! Throttled SOW checkpoint scheduling (decoupled from per-publish journal append).

use std::sync::Arc;
use std::time::{Duration, Instant};

use volts_storage::partition::{
    rebuild_shadow, shadow_checkpoint_job, CheckpointJob, ShadowCut, ShadowState,
};

use crate::durable_lane::DurableLane;

/// Commit-count triggers never checkpoint more often than this, bounding checkpoint duty
/// cycle at high publish rates (the journal is the durability barrier, not the checkpoint).
const MIN_COMMIT_TRIGGERED_SPACING: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct CheckpointPolicy {
    pub interval_secs: u64,
    pub every_commits: u64,
    pub retain: usize,
}

impl Default for CheckpointPolicy {
    fn default() -> Self {
        Self {
            interval_secs: 30,
            every_commits: 5000,
            retain: 2,
        }
    }
}

fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

enum Capture {
    Clone(CheckpointJob),
    Shadow(ShadowCut, ShadowState),
    /// Journal-only lane without a shadow: rebuild one from the newest checkpoint.
    Rebuild(ShadowCut),
}

/// When [`maybe_checkpoint_lane`] takes a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointWhen {
    /// The policy says it is time.
    Due,
    /// Any entry is not covered by one.
    Behind,
    Always,
}

impl CheckpointPolicy {
    fn is_due(&self, new_commits: u64, since_last: Duration) -> bool {
        (new_commits >= self.every_commits && since_last >= MIN_COMMIT_TRIGGERED_SPACING)
            || (new_commits > 0 && since_last >= Duration::from_secs(self.interval_secs))
    }
}

/// Whether `lane` should be checkpointed now; `false` when the lane is too busy to say.
pub(crate) fn checkpoint_due(lane: &DurableLane, policy: &CheckpointPolicy) -> bool {
    let (Ok(part), Ok(st)) = (lane.partition.try_lock(), lane.checkpoint.try_lock()) else {
        return false;
    };
    let new_commits = part.committed_offset().saturating_sub(st.last_offset);
    policy.is_due(new_commits, st.last_at.elapsed())
}

/// Take a full SOW checkpoint if `when` says so. Returns whether it did.
///
/// Checkpoints only capture the cut under the partition lock and advance a shadow copy of
/// the store from the WAL, so publishers are not blocked by store size. A lane without a
/// shadow rebuilds one from its newest checkpoint (journal-only lanes, whose partition holds
/// no store) or clones the partition store under the lock. Serialization and fsync always
/// run outside the lock.
pub fn maybe_checkpoint_lane(
    lane: &Arc<DurableLane>,
    policy: &CheckpointPolicy,
    when: CheckpointWhen,
) -> std::io::Result<bool> {
    let _one_at_a_time = crate::sync::lock_unpoisoned(&lane.checkpointing);
    let done = checkpoint_lane(lane, policy, when);
    let mut st = crate::sync::lock_unpoisoned(&lane.checkpoint);
    match &done {
        Ok(true) => st.last_error = None,
        Ok(false) => {}
        Err(e) => st.last_error = Some(e.to_string()),
    }
    done
}

fn checkpoint_lane(
    lane: &Arc<DurableLane>,
    policy: &CheckpointPolicy,
    when: CheckpointWhen,
) -> std::io::Result<bool> {
    let started = Instant::now();
    let waited;
    let (capture, journal_only) = {
        let mut part = lane.partition.lock().map_err(io_err)?;
        waited = started.elapsed();
        let committed = part.committed_offset();
        let mut st = lane.checkpoint.lock().map_err(io_err)?;
        let new_commits = committed.saturating_sub(st.last_offset);
        let wanted = match when {
            CheckpointWhen::Due => policy.is_due(new_commits, st.last_at.elapsed()),
            CheckpointWhen::Behind => new_commits > 0,
            CheckpointWhen::Always => true,
        };
        if !wanted {
            return Ok(false);
        }
        let capture = match st.shadow.take() {
            Some(shadow) => Capture::Shadow(part.begin_shadow_checkpoint(), shadow),
            None if part.is_journal_only() => Capture::Rebuild(part.begin_shadow_checkpoint()),
            None => Capture::Clone(part.begin_checkpoint()),
        };
        (capture, part.is_journal_only())
    };
    let held = started.elapsed() - waited;
    let shadow = matches!(capture, Capture::Shadow(..));
    let rebuild = |lane: &DurableLane| -> std::io::Result<CheckpointJob> {
        let cut = lane
            .partition
            .lock()
            .map_err(io_err)?
            .begin_shadow_checkpoint();
        let shadow = rebuild_shadow(&lane.partition_dir).map_err(io_err)?;
        shadow_checkpoint_job(shadow, cut).map_err(io_err)
    };
    let job = match capture {
        Capture::Clone(job) => job,
        Capture::Rebuild(cut) => {
            let shadow = rebuild_shadow(&lane.partition_dir).map_err(io_err)?;
            shadow_checkpoint_job(shadow, cut).map_err(io_err)?
        }
        Capture::Shadow(cut, shadow) => match shadow_checkpoint_job(shadow, cut) {
            Ok(job) => job,
            Err(_) if journal_only => rebuild(lane)?,
            Err(_) => lane.partition.lock().map_err(io_err)?.begin_checkpoint(),
        },
    };
    let built = started.elapsed();
    let written = job.write().map_err(io_err)?;
    let wrote = started.elapsed();
    let cut = written.cut;
    let cleanup = lane
        .partition
        .lock()
        .map_err(io_err)?
        .install_checkpoint(written, policy.retain);
    {
        let _io = lane.checkpoint_io.lock().map_err(io_err)?;
        cleanup.run().map_err(io_err)?;
    }
    let mut st = lane.checkpoint.lock().map_err(io_err)?;
    st.last_offset = st.last_offset.max(cut);
    st.last_at = Instant::now();
    if st
        .shadow
        .as_ref()
        .is_none_or(|s| s.store.committed_offset() < cut)
    {
        st.shadow = Some(job.into_shadow());
    }
    tracing::debug!(
        cut,
        shadow,
        waited_us = waited.as_micros() as u64,
        held_us = held.as_micros() as u64,
        built_us = built.as_micros() as u64,
        wrote_us = wrote.as_micros() as u64,
        total_us = started.elapsed().as_micros() as u64,
        "checkpoint"
    );
    Ok(true)
}
