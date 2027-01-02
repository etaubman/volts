//! Bounded topic commit owner: combine independent publisher sessions on one hot topic (R03).
//!
//! Each topic has one worker task that commits every publish run sent to the topic, in
//! arrival order. Runs that arrive while the worker is committing are taken together on its
//! next pass, so load alone decides how many sessions share a drain. There is no batching
//! timer: a lone publisher never waits for company that may not come.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use volts_types::{ErrorCode, VoltsError};

use crate::engine::{
    i5_lane_input_may_speculate, i5_prepared_may_speculate, i5_wide_preencode_enabled,
    topic_commit_hold_time, topic_lane_recv_limit, SharedEngine, WIDE_REPLACE_MAX_BYTES,
};
use crate::runtime_tuning::{
    bounded_commit_runs, commit_run_max_hold, commit_run_max_items, dedicated_topic_owner_enabled,
    topic_owner_post_run_yield, topic_owner_recv_max_items, topic_owner_turn_max_items,
};
use crate::server::{
    commit_run_for_reply, run_writes_remaining, CoalescedCommitRun, CommitHoldScratch,
    QueuedWriteSlot, WriteResult,
};
use crate::topic_owner::spawn_topic_owner;

mod schedule;

/// Max publisher runs fused into one drain.
pub const MAX_COMBINED_SESSIONS: usize = 16;
/// Runs queued behind the drain in progress before publishers wait to enqueue.
pub const MAX_LANE_QUEUED_RUNS: usize = 64;
/// Bytes admitted, queued and draining together, before publishers wait to enqueue.
pub const MAX_LANE_QUEUED_BYTES: usize = 4 * 1024 * 1024;
/// Speculative wide-replace encode buffers charged across queued runs (I5).
pub const MAX_LANE_SPECULATIVE_BYTES: usize = 1024 * 1024;

/// Max queued writes kept in a recycled session run buffer (matches [`crate::server::MAX_PUBLISH_RUN`]).
pub(crate) const RUN_WRITES_CAP: usize = crate::server::MAX_PUBLISH_RUN;

/// Session-facing outcome of one publish run through a topic lane.
pub(crate) struct CommitReply {
    retired: crate::engine::RetiredValues,
    pub results: Vec<WriteResult>,
    pub journaled: bool,
    // Informational only. A session may shorten its next run after sharing a drain.
    pub contended: bool,
    /// Empty write buffer for reuse on the next run (capacity capped).
    pub writes: Vec<QueuedWriteSlot>,
}

/// Drop excess capacity after a run so steady-state RSS stays flat.
pub(crate) fn cap_run_writes_buffer(mut buf: Vec<QueuedWriteSlot>) -> Vec<QueuedWriteSlot> {
    buf.clear();
    if buf.capacity() > RUN_WRITES_CAP {
        buf.shrink_to(RUN_WRITES_CAP);
    }
    buf
}

/// Tests make the worker panic by committing a write with this request ID.
#[cfg(test)]
const PANIC_RID: &str = "panic";

/// The worker failed while it was committing this run: some of its writes may be applied.
#[derive(Debug)]
pub struct OutcomeUnknown;

pub(crate) struct QueuedRun {
    submitted: Instant,
    /// Carried per run so that an idle lane does not keep a closed topic's storage alive,
    /// and so that runs for two instances of a topic are never committed as one batch.
    engine: SharedEngine,
    writes: Vec<QueuedWriteSlot>,
    // Reuse the session's empty outcome storage across owner handoffs.
    results: Vec<WriteResult>,
    reply: oneshot::Sender<CommitReply>,
    _bytes: OwnedSemaphorePermit,
    // Dropped with this run on success, refusal, cancellation or unwind.
    _speculative: Option<OwnedSemaphorePermit>,
}

#[derive(Default)]
pub(crate) struct LaneStats {
    last_batch_sessions: std::sync::atomic::AtomicUsize,
    max_fused_runs: std::sync::atomic::AtomicUsize,
    bounded_yields: AtomicU64,
    waits: schedule::WaitCounts,
    last_queue_age_us: AtomicU64,
    max_queue_age_us: AtomicU64,
    /// Admission-to-reply for the first run committed in the last fused drain.
    last_first_run_reply_us: AtomicU64,
    max_first_run_reply_us: AtomicU64,
    /// Fused drains that committed more than one publisher run (not one flattened commit).
    multi_run_drains: AtomicU64,
    /// ~1/256 runs: queue age at reply send (hashed first request id).
    last_sampled_reply_us: AtomicU64,
}

/// Cheap keyed sample for optional reply-stage telemetry (no allocation).
fn sample_reply_telemetry(rid: &str) -> bool {
    let mut hash = 0u64;
    for b in rid.bytes().take(32) {
        hash = hash.wrapping_mul(0x100000001b3).wrapping_add(b as u64);
    }
    hash & 0xFF == 0
}

/// Handle to one topic's worker. The worker exits once every handle is gone and the runs
/// already queued are committed.
pub struct TopicCommitLane {
    runs: mpsc::Sender<QueuedRun>,
    bytes: Arc<Semaphore>,
    stats: Arc<LaneStats>,
    speculative: Arc<Semaphore>,
    registered: bool,
    compact_fields: crate::doc::CompactFields,
}

impl TopicCommitLane {
    /// Start the lane's worker on the current Tokio runtime.
    fn spawn(topic: &str, registered: bool) -> Arc<Self> {
        let (runs, queue) = mpsc::channel(MAX_LANE_QUEUED_RUNS);
        let stats = Arc::new(LaneStats::default());
        let speculative = Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES));
        let name = format!("volts-tpc-{topic}");
        spawn_topic_owner(
            name,
            run_topic_owner_loop(topic.to_string(), queue, stats.clone()),
        );
        Arc::new(Self {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats,
            speculative,
            registered,
            compact_fields: Default::default(),
        })
    }

    /// Commit `writes` in order; one outcome per write, and whether the topic is journaled.
    ///
    /// Waits while the lane is full. Dropping the future before the run is enqueued leaves
    /// it uncommitted; after that the worker commits it whether or not anyone is waiting.
    #[cfg(test)]
    pub async fn commit(
        &self,
        engine: &SharedEngine,
        writes: Vec<QueuedWriteSlot>,
    ) -> Result<CommitReply, OutcomeUnknown> {
        self.commit_reusing(engine, writes, Vec::new()).await
    }

    pub(crate) async fn commit_reusing(
        &self,
        engine: &SharedEngine,
        mut writes: Vec<QueuedWriteSlot>,
        mut results: Vec<WriteResult>,
    ) -> Result<CommitReply, OutcomeUnknown> {
        debug_assert!(results.is_empty());
        if results.capacity() > RUN_WRITES_CAP {
            results = Vec::new();
        }
        let submitted = Instant::now();
        let base = writes
            .iter()
            .flatten()
            .fold(0usize, |n, w| n.saturating_add(w.bytes));
        // Application record validation needs the exact submitted document.
        // The compact encoder can otherwise synthesize missing model fields.
        let speculative = if i5_wide_preencode_enabled() && !self.registered {
            charge_compact(&self.compact_fields, &self.speculative, &mut writes, base)
                .or_else(|| charge_wide_preencode(&self.speculative, &mut writes, base))
        } else {
            None
        };
        let extra = speculative.as_ref().map_or(0, |p| p.num_permits());
        let bytes = base.saturating_add(extra).clamp(1, MAX_LANE_QUEUED_BYTES);
        // Bytes first: whoever holds them needs only a queue slot, and the worker frees slots
        // without waiting for bytes, so the two waits cannot deadlock.
        let permit = self
            .bytes
            .clone()
            .acquire_many_owned(bytes as u32)
            .await
            .expect("lane byte budget is never closed");
        let Ok(slot) = self.runs.reserve().await else {
            return Ok(refuse(writes));
        };
        let (reply, committed) = oneshot::channel();
        slot.send(QueuedRun {
            submitted,
            engine: engine.clone(),
            writes,
            results,
            reply,
            _bytes: permit,
            _speculative: speculative,
        });
        let mut answer = committed.await.map_err(|_| OutcomeUnknown)?;
        // Release even if downstream receipt processing stalls.
        drop(std::mem::take(&mut answer.retired));
        Ok(answer)
    }

    fn stats_json(&self, topic: &str) -> Value {
        json!({
            "topic": topic,
            "dedicatedTopicOwner": dedicated_topic_owner_enabled(),
            "ownerRecvMaxItems": topic_owner_recv_max_items(),
            "ownerTurnMaxItems": topic_owner_turn_max_items(),
            "ownerPostRunYield": topic_owner_post_run_yield(),
            "boundedCommitRuns": bounded_commit_runs(),
            "commitRunMaxItems": if bounded_commit_runs() {
                commit_run_max_items()
            } else {
                MAX_COMBINED_SESSIONS
            },
            "commitRunMaxHoldUs": commit_run_max_hold().as_micros(),
            "queuedRuns": self.runs.max_capacity() - self.runs.capacity(),
            "lastFusedRuns": self.stats.last_batch_sessions.load(Ordering::Relaxed),
            "boundedYields": self.stats.bounded_yields.load(Ordering::Relaxed),
            "ownerSpinHits": self.stats.waits.hits.load(Ordering::Relaxed),
            "ownerSpinMisses": self.stats.waits.misses.load(Ordering::Relaxed),
            "lastQueueAgeUs": self.stats.last_queue_age_us.load(Ordering::Relaxed),
            "maxQueueAgeUs": self.stats.max_queue_age_us.load(Ordering::Relaxed),
            "lastFirstRunReplyUs": self.stats.last_first_run_reply_us.load(Ordering::Relaxed),
            "maxFirstRunReplyUs": self.stats.max_first_run_reply_us.load(Ordering::Relaxed),
            "multiRunDrains": self.stats.multi_run_drains.load(Ordering::Relaxed),
            "lastSampledReplyUs": self.stats.last_sampled_reply_us.load(Ordering::Relaxed),
            "failed": self.runs.is_closed(),
        })
    }
}

/// The only consumer of a topic's runs, from the lane's creation to its end.
pub(crate) async fn run_topic_owner_loop(
    topic: String,
    mut queue: mpsc::Receiver<QueuedRun>,
    stats: Arc<LaneStats>,
) {
    let mut taken = Vec::with_capacity(topic_lane_recv_limit().max(MAX_COMBINED_SESSIONS));
    let mut failed = false;
    let mut wait = schedule::OwnerWait::new(crate::runtime_tuning::owner_spin());
    while !failed {
        wait.before_receive(&queue, &stats.waits);
        if queue.recv_many(&mut taken, topic_lane_recv_limit()).await == 0 {
            break;
        }
        while !taken.is_empty() {
            if failed {
                let run = taken.remove(0);
                let _ = run.reply.send(refuse(run.writes));
                continue;
            }
            let engine = taken[0].engine.clone();
            let mut end = 1usize;
            while end < taken.len() && Arc::ptr_eq(&taken[end].engine, &engine) {
                end += 1;
            }
            #[cfg(feature = "route-counters")]
            volts_storage::routes::OWNER_BATCH.record(end > 1);
            if end == 1 {
                let run = taken.remove(0);
                failed = AssertUnwindSafe(drain_one_run(&engine, run, &stats))
                    .catch_unwind()
                    .await
                    .is_err();
            } else {
                let batch = taken.drain(0..end);
                failed = AssertUnwindSafe(drain_batch(&engine, batch, &stats))
                    .catch_unwind()
                    .await
                    .is_err();
            }
        }
    }
    if !failed {
        return;
    }
    // The panic may have left the topic half-updated: accept no more writes to it. `recv`
    // returns `None` only after every slot reserved before the close has been used or given
    // up, so no publisher is left waiting.
    tracing::error!(topic, "topic commit worker failed; refusing further writes");
    queue.close();
    while let Some(run) = queue.recv().await {
        let _ = run.reply.send(refuse(run.writes));
    }
}

/// Outcomes for writes a failed lane never started.
fn refuse(mut writes: Vec<QueuedWriteSlot>) -> CommitReply {
    let refused = writes
        .drain(..)
        .flatten()
        .map(|w| {
            let err = VoltsError::coded(
                ErrorCode::Busy,
                "the topic stopped accepting writes after an internal failure",
                true,
            );
            (w.rid, Err(err))
        })
        .collect();
    CommitReply {
        retired: Default::default(),
        results: refused,
        contended: false,
        journaled: false,
        writes: cap_run_writes_buffer(writes),
    }
}

/// Keep compact and wide reservations disjoint. Mixed runs use the wide path.
/// Never wait for spare encoding capacity or charge beyond the lane limit.
fn charge_compact(
    shape: &crate::doc::CompactFields,
    budget: &Arc<Semaphore>,
    writes: &mut [QueuedWriteSlot],
    base: usize,
) -> Option<OwnedSemaphorePermit> {
    const LIMIT: usize = 1024;
    let reserve = writes.len().checked_mul(LIMIT)?;
    if !i5_wide_preencode_enabled()
        || reserve == 0
        || reserve > MAX_LANE_QUEUED_BYTES.saturating_sub(base)
        || writes
            .iter()
            .flatten()
            .any(|w| i5_lane_input_may_speculate(w.bytes))
    {
        return None;
    }
    let mut permit = budget.clone().try_acquire_many_owned(reserve as u32).ok()?;
    let used: usize = writes
        .iter_mut()
        .flatten()
        // Producer identity needs the publisher's original object before normalization.
        .filter(|w| w.producer.is_none())
        .filter_map(|w| w.write.as_mut().ok())
        .map(|prep| prep.encode_compact(LIMIT, shape))
        .sum();
    if used == 0 {
        return None;
    }
    permit.split(used)
}

/// Reserve encoded text credits before constructing candidates. Track RSS separately.
/// A reservation miss goes directly to the authoritative merge path.
fn charge_wide_preencode(
    budget: &Arc<Semaphore>,
    writes: &mut [QueuedWriteSlot],
    base: usize,
) -> Option<OwnedSemaphorePermit> {
    if !i5_wide_preencode_enabled() {
        return None;
    }
    let eligible = writes
        .iter()
        .flatten()
        .filter(|w| {
            i5_lane_input_may_speculate(w.bytes)
                && w.write.as_ref().ok().is_some_and(i5_prepared_may_speculate)
        })
        .count();
    if eligible == 0 {
        return None;
    }
    // An availability snapshot only trims the request. The try-acquire enforces the cap.
    let reserve = eligible
        .saturating_mul(WIDE_REPLACE_MAX_BYTES)
        .min(MAX_LANE_QUEUED_BYTES.saturating_sub(base))
        .min(budget.available_permits());
    if reserve < WIDE_REPLACE_MAX_BYTES {
        return None;
    }
    let mut permit = budget.clone().try_acquire_many_owned(reserve as u32).ok()?;
    let mut extra = 0;
    for slot in writes {
        let Some(w) = slot else {
            continue;
        };
        if reserve - extra < WIDE_REPLACE_MAX_BYTES {
            break;
        }
        if !i5_lane_input_may_speculate(w.bytes) {
            continue;
        }
        let Ok(prep) = &mut w.write else {
            continue;
        };
        if !i5_prepared_may_speculate(prep) {
            continue;
        }
        prep.speculate_wide_replace();
        let charged = prep.wide_preencode_charge();
        if charged > WIDE_REPLACE_MAX_BYTES {
            prep.clear_wide_preencode();
            continue;
        }
        extra += charged;
    }
    if extra == 0 {
        return None;
    }
    // Return only the exact charge. The unused remainder drops before any await.
    Some(permit.split(extra).expect("reserved candidate text bytes"))
}

async fn drain_one_run(engine: &SharedEngine, run: QueuedRun, stats: &LaneStats) {
    stats.last_batch_sessions.store(1, Ordering::Relaxed);
    stats.max_fused_runs.fetch_max(1, Ordering::Relaxed);
    let started = Instant::now();
    let age_us = started.duration_since(run.submitted).as_micros() as u64;
    stats.last_queue_age_us.store(age_us, Ordering::Relaxed);
    stats.max_queue_age_us.fetch_max(age_us, Ordering::Relaxed);

    let sample = run
        .writes
        .iter()
        .flatten()
        .next()
        .map(|w| sample_reply_telemetry(&w.rid))
        .unwrap_or(false);
    let submitted = run.submitted;
    let reply = run.reply;
    let mut writes = run.writes;
    if volts_instrument::pipeline_recording_enabled() {
        volts_instrument::record_stage_instant(
            volts_instrument::PublishPipelineStage::OwnerStart,
            submitted,
        );
    }
    if let Some(hub) = crate::stage_trace::recording_global() {
        let tokens: Vec<_> = writes
            .iter()
            .flatten()
            .filter_map(|w| w.trace_token)
            .collect();
        crate::stage_trace::mark_lane_dequeued(hub, &tokens);
    }
    let mut results = run.results;
    results.reserve_exact(writes.len());
    let mut meta = run_meta(submitted, sample, reply);
    let journaled =
        commit_run_for_reply(engine, &mut writes, &mut results, &mut meta.retired).await;
    #[cfg(test)]
    assert!(results.iter().all(|(rid, _)| rid != PANIC_RID), "injected");
    let writes = cap_run_writes_buffer(writes);
    let mut first_reply_in_drain = true;
    send_run_reply(
        meta,
        &mut first_reply_in_drain,
        stats,
        results,
        writes,
        journaled,
    );
    // A fairness yield is a scheduling boundary, not part of an admitted run.
    drop((run._speculative, run._bytes));
    if topic_owner_post_run_yield() && started.elapsed() >= topic_commit_hold_time() {
        tokio::task::yield_now().await;
        stats.bounded_yields.fetch_add(1, Ordering::Relaxed);
    }
}

async fn drain_batch(
    engine: &SharedEngine,
    batch: std::vec::Drain<'_, QueuedRun>,
    stats: &LaneStats,
) {
    let hold_deadline = topic_commit_hold_time();
    let mut hold_started = Instant::now();
    // Runs arrive in submission order, give or take a wait for admission.
    let oldest = batch.as_slice().iter().map(|r| r.submitted.elapsed()).max();
    let age_us = oldest.unwrap_or_default().as_micros() as u64;
    stats.last_queue_age_us.store(age_us, Ordering::Relaxed);
    stats.max_queue_age_us.fetch_max(age_us, Ordering::Relaxed);
    stats
        .last_batch_sessions
        .store(batch.len(), Ordering::Relaxed);
    stats
        .max_fused_runs
        .fetch_max(batch.len(), Ordering::Relaxed);
    if batch.len() > 1 {
        stats.multi_run_drains.fetch_add(1, Ordering::Relaxed);
    }

    let journal_coalesce = batch.len() > 1 && engine.read().await.durable_lane().is_some();
    if journal_coalesce {
        drain_batch_coalesced(engine, batch, stats, hold_started, hold_deadline).await;
        return;
    }

    let mut first_reply_in_drain = true;
    for run in batch {
        let sample = run
            .writes
            .iter()
            .flatten()
            .next()
            .map(|w| sample_reply_telemetry(&w.rid))
            .unwrap_or(false);
        let submitted = run.submitted;
        let reply = run.reply;
        let mut writes = run.writes;
        if volts_instrument::pipeline_recording_enabled() {
            volts_instrument::record_stage_instant(
                volts_instrument::PublishPipelineStage::OwnerStart,
                submitted,
            );
        }
        if let Some(hub) = crate::stage_trace::recording_global() {
            let tokens: Vec<_> = writes
                .iter()
                .flatten()
                .filter_map(|w| w.trace_token)
                .collect();
            crate::stage_trace::mark_lane_dequeued(hub, &tokens);
        }
        let mut results = run.results;
        results.reserve_exact(writes.len());
        let mut meta = run_meta(submitted, sample, reply);
        let journaled =
            commit_run_for_reply(engine, &mut writes, &mut results, &mut meta.retired).await;
        #[cfg(test)]
        assert!(results.iter().all(|(rid, _)| rid != PANIC_RID), "injected");
        let writes = cap_run_writes_buffer(writes);
        send_run_reply(
            meta,
            &mut first_reply_in_drain,
            stats,
            results,
            writes,
            journaled,
        );
        drop((run._speculative, run._bytes));
        if topic_owner_post_run_yield() && hold_started.elapsed() >= hold_deadline {
            tokio::task::yield_now().await;
            stats.bounded_yields.fetch_add(1, Ordering::Relaxed);
            hold_started = Instant::now();
        }
    }
}

struct RunReplyMeta {
    retired: crate::engine::RetiredValues,
    submitted: Instant,
    sample: bool,
    reply: Option<oneshot::Sender<CommitReply>>,
}

fn run_meta(submitted: Instant, sample: bool, reply: oneshot::Sender<CommitReply>) -> RunReplyMeta {
    RunReplyMeta {
        submitted,
        sample,
        retired: Default::default(),
        reply: Some(reply),
    }
}

fn send_run_reply(
    meta: RunReplyMeta,
    first_reply_in_drain: &mut bool,
    stats: &LaneStats,
    results: Vec<WriteResult>,
    writes: Vec<QueuedWriteSlot>,
    journaled: bool,
) {
    if *first_reply_in_drain {
        let lead = meta.submitted.elapsed().as_micros() as u64;
        stats.last_first_run_reply_us.store(lead, Ordering::Relaxed);
        stats
            .max_first_run_reply_us
            .fetch_max(lead, Ordering::Relaxed);
        *first_reply_in_drain = false;
    }
    if meta.sample {
        stats.last_sampled_reply_us.store(
            meta.submitted.elapsed().as_micros() as u64,
            Ordering::Relaxed,
        );
    }
    if let Some(reply) = meta.reply {
        let _ = reply.send(CommitReply {
            retired: meta.retired,
            results,
            journaled,
            // Only this owner updates the current drain width. Piggyback the hint
            // on its reply instead of making publishers poll a shared cache line.
            contended: !journaled && stats.last_batch_sessions.load(Ordering::Relaxed) > 1,
            writes,
        });
    }
}

async fn drain_batch_coalesced(
    engine: &SharedEngine,
    batch: std::vec::Drain<'_, QueuedRun>,
    stats: &LaneStats,
    hold_started: Instant,
    hold_deadline: Duration,
) {
    struct PendingRun {
        meta: RunReplyMeta,
        writes: Vec<QueuedWriteSlot>,
        results: Vec<WriteResult>,
        head: usize,
        // A fused run still owns its admitted writes across lock and WAL waits.
        bytes: Option<OwnedSemaphorePermit>,
        speculative: Option<OwnedSemaphorePermit>,
    }
    let mut pending: Vec<PendingRun> = Vec::with_capacity(batch.len());
    for run in batch {
        let sample = run
            .writes
            .iter()
            .flatten()
            .next()
            .map(|w| sample_reply_telemetry(&w.rid))
            .unwrap_or(false);
        if volts_instrument::pipeline_recording_enabled() {
            volts_instrument::record_stage_instant(
                volts_instrument::PublishPipelineStage::OwnerStart,
                run.submitted,
            );
        }
        if let Some(hub) = crate::stage_trace::recording_global() {
            let tokens: Vec<_> = run
                .writes
                .iter()
                .flatten()
                .filter_map(|w| w.trace_token)
                .collect();
            crate::stage_trace::mark_lane_dequeued(hub, &tokens);
        }
        let mut results = run.results;
        results.reserve_exact(run.writes.len());
        pending.push(PendingRun {
            meta: run_meta(run.submitted, sample, run.reply),
            writes: run.writes,
            results,
            head: 0,
            bytes: Some(run._bytes),
            speculative: run._speculative,
        });
    }
    let mut first_reply_in_drain = true;
    let run_count = pending.len();
    let mut replied = vec![false; run_count];
    let mut scratch = CommitHoldScratch::default();
    let mut coalesced_buf_capacity = run_count;
    while pending
        .iter()
        .any(|p| run_writes_remaining(&p.writes, p.head))
    {
        let (journaled, completed) = {
            let mut coalesced: Vec<CoalescedCommitRun<'_>> =
                Vec::with_capacity(coalesced_buf_capacity);
            for p in pending.iter_mut() {
                coalesced.push(CoalescedCommitRun {
                    retired: &mut p.meta.retired,
                    writes: &mut p.writes,
                    results: &mut p.results,
                    head: &mut p.head,
                });
            }
            coalesced_buf_capacity = coalesced.capacity().min(MAX_COMBINED_SESSIONS);
            crate::server::commit_coalesced_one_hold(
                engine,
                &mut coalesced,
                &mut replied,
                &mut scratch,
            )
            .await
        };
        for i in completed {
            #[cfg(test)]
            assert!(
                pending[i].results.iter().all(|(rid, _)| rid != PANIC_RID),
                "injected"
            );
            let out = std::mem::take(&mut pending[i].results);
            let writes = cap_run_writes_buffer(std::mem::take(&mut pending[i].writes));
            let meta = RunReplyMeta {
                submitted: pending[i].meta.submitted,
                sample: pending[i].meta.sample,
                retired: std::mem::take(&mut pending[i].meta.retired),
                reply: pending[i].meta.reply.take(),
            };
            send_run_reply(
                meta,
                &mut first_reply_in_drain,
                stats,
                out,
                writes,
                journaled,
            );
            // Release this run alone. Cancellation and unwind drop any still held.
            drop(pending[i].speculative.take());
            drop(pending[i].bytes.take());
        }
    }
    debug_assert!(replied.iter().all(|r| *r));
    debug_assert_eq!(run_count, pending.len());
    if topic_owner_post_run_yield() && hold_started.elapsed() >= hold_deadline {
        tokio::task::yield_now().await;
        stats.bounded_yields.fetch_add(1, Ordering::Relaxed);
    }
}

/// Commit lanes keyed by topic name, each opened by the topic's first publish.
#[derive(Default)]
pub struct TopicCommitLanes {
    schemas: crate::manifest::Catalog,
    map: Mutex<HashMap<Arc<str>, Arc<TopicCommitLane>>>,
}

impl TopicCommitLanes {
    pub(crate) fn with_schemas(schemas: crate::manifest::Catalog) -> Self {
        Self {
            schemas,
            ..Self::default()
        }
    }

    pub fn lane(&self, topic: &Arc<str>) -> Arc<TopicCommitLane> {
        let mut map = self.map.lock();
        if let Some(lane) = map.get(topic) {
            return lane.clone();
        }
        let lane = TopicCommitLane::spawn(topic, self.schemas.contains_key(topic.as_ref()));
        map.insert(topic.clone(), lane.clone());
        lane
    }

    /// Aggregate scheduling counters on the diagnostic path. Never enumerate
    /// topic names or format JSON under the map lock.
    pub(crate) fn scheduling(&self) -> Value {
        let mut hits = 0u64;
        let mut misses = 0u64;
        let mut shared = 0u64;
        let mut yields = 0u64;
        for lane in self.map.lock().values() {
            let stats = &lane.stats;
            hits = hits.saturating_add(stats.waits.hits.load(Ordering::Relaxed));
            misses = misses.saturating_add(stats.waits.misses.load(Ordering::Relaxed));
            shared = shared.saturating_add(stats.multi_run_drains.load(Ordering::Relaxed));
            yields = yields.saturating_add(stats.bounded_yields.load(Ordering::Relaxed));
        }
        json!({"spinHits": hits, "spinMisses": misses, "multiRunDrains": shared, "boundedYields": yields})
    }

    /// Fusion width and queue age of `topic`'s lane, or of every lane ordered by topic.
    pub fn stats(&self, topic: Option<&str>) -> Vec<Value> {
        let mut lanes: Vec<_> = {
            let map = self.map.lock();
            map.iter()
                .filter(|(t, _)| topic.is_none_or(|topic| topic == t.as_ref()))
                .map(|(t, l)| (t.clone(), l.clone()))
                .collect()
        };
        lanes.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        lanes.iter().map(|(t, l)| l.stats_json(t)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use tokio::sync::Barrier;

    use crate::config::BrokerConfig;
    use crate::engine::PreparedWrite;
    use crate::server::{AppState, BrokerRuntime, QueuedWrite};

    fn queued(rid: &str, key: &str) -> QueuedWriteSlot {
        Some(QueuedWrite {
            rid: rid.into(),
            write: PreparedWrite::publish(key.into(), Some(json!({"qty": 1})), false, None, None),
            receipt_floor: None,
            producer: None,
            bytes: 64,
            trace_token: None,
        })
    }

    fn state() -> AppState {
        BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None)
    }

    fn durable_state(data_dir: &std::path::Path) -> AppState {
        let config = BrokerConfig {
            data_dir: Some(data_dir.to_path_buf()),
            ..BrokerConfig::default()
        };
        BrokerRuntime::new(config)
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None)
    }

    async fn open(state: &AppState, topic: &str) -> (SharedEngine, Arc<TopicCommitLane>) {
        let engine = state.topics.engine_for(Some(topic)).await.unwrap();
        (engine, state.commit_lanes.lane(&Arc::from(topic)))
    }

    /// Poll `ready` until it holds.
    async fn eventually(what: &str, ready: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn queued_runs(lane: &TopicCommitLane) -> usize {
        lane.runs.max_capacity() - lane.runs.capacity()
    }

    fn offsets(reply: &CommitReply) -> Vec<u64> {
        reply
            .results
            .iter()
            .map(|(_, r)| r.as_ref().unwrap().offset)
            .collect()
    }

    #[tokio::test]
    async fn reused_outcome_capacity_stays_bounded_when_the_run_grows() {
        let state = state();
        let (engine, lane) = open(&state, "reuse-growth").await;
        let mut storage = Vec::new();
        let mut offset = 0u64;
        for width in [40, 64, 1] {
            let jobs = (0..width)
                .map(|n| queued(&format!("w{width}-{n}"), "same"))
                .collect();
            let reply = lane.commit_reusing(&engine, jobs, storage).await.unwrap();
            assert!(reply.results.capacity() <= RUN_WRITES_CAP);
            for (i, (rid, result)) in reply.results.iter().enumerate() {
                offset += 1;
                assert_eq!(rid, &format!("w{width}-{i}"));
                assert_eq!(result.as_ref().unwrap().offset, offset);
            }
            storage = reply.results;
            storage.clear();
        }
        assert_eq!(offset, 105);
    }

    #[tokio::test]
    async fn owner_returns_the_same_outcome_storage_with_a_fresh_ledger() {
        let state = state();
        let (engine, lane) = open(&state, "reuse").await;
        let mut storage = Vec::with_capacity(16);
        let address = storage.as_ptr() as usize;
        for n in 1..=32 {
            let rid = format!("r{n}");
            let reply = lane
                .commit_reusing(&engine, vec![queued(&rid, &rid)], storage)
                .await
                .unwrap();
            assert_eq!(reply.results.as_ptr() as usize, address);
            assert_eq!(offsets(&reply), vec![n]);
            assert_eq!(reply.results[0].0, rid);
            storage = reply.results;
            storage.clear();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_publisher_gets_its_own_results_in_order() {
        const ROUNDS: usize = 20;
        for publishers in [1usize, 4, 16, 64] {
            let state = state();
            let (engine, lane) = open(&state, "hot").await;
            let barrier = Arc::new(Barrier::new(publishers));
            let tasks: Vec<_> = (0..publishers)
                .map(|p| {
                    let (engine, lane, barrier) = (engine.clone(), lane.clone(), barrier.clone());
                    tokio::spawn(async move {
                        barrier.wait().await;
                        let mut mine = Vec::new();
                        for n in 0..ROUNDS {
                            // Run lengths differ, so a misplaced split would show.
                            let rids: Vec<String> =
                                (0..1 + p % 3).map(|w| format!("p{p}-{n}-{w}")).collect();
                            let run = rids.iter().map(|r| queued(r, r)).collect();
                            let reply = lane.commit(&engine, run).await.unwrap();
                            let got: Vec<_> =
                                reply.results.iter().map(|(r, _)| r.clone()).collect();
                            assert_eq!(got, rids);
                            mine.extend(offsets(&reply));
                        }
                        assert!(mine.is_sorted(), "one publisher's writes stay in order");
                        mine
                    })
                })
                .collect();
            let mut all = Vec::new();
            for t in tasks {
                all.extend(t.await.unwrap());
            }
            all.sort_unstable();
            let total = all.len() as u64;
            assert_eq!(all, (1..=total).collect::<Vec<_>>());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn admission_and_drain_width_are_bounded() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "64");
        // The owner can take a full batch before blocking on the engine.
        // Leave enough runs to fill the queue even in that schedule.
        const PUBLISHERS: usize = 2 * MAX_LANE_QUEUED_RUNS + 1;
        let state = state();
        let (engine, lane) = open(&state, "hot").await;
        let hold = engine.write().await;
        let tasks: Vec<_> = (0..PUBLISHERS)
            .map(|p| {
                let (engine, lane) = (engine.clone(), lane.clone());
                let rid = format!("r{p}");
                tokio::spawn(async move { lane.commit(&engine, vec![queued(&rid, &rid)]).await })
            })
            .collect();
        eventually("the queue to fill", || {
            queued_runs(&lane) == MAX_LANE_QUEUED_RUNS
        })
        .await;
        drop(hold);
        for t in tasks {
            assert_eq!(t.await.unwrap().unwrap().results.len(), 1);
        }
        assert!(
            lane.stats.max_fused_runs.load(Ordering::Relaxed) <= 64,
            "recv width cap is independent of dedicated owner thread mode"
        );
        assert!(lane.stats.max_queue_age_us.load(Ordering::Relaxed) > 0);
        assert_eq!(engine.read().await.committed_offset(), PUBLISHERS as u64);
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn runs_queued_behind_a_drain_are_fused() {
        // The owner reads its receive limit on another thread. Protect the
        // whole drain against tests that temporarily narrow it to two runs.
        let _guard = crate::runtime_tuning::tuning_env_lock();
        assert!(topic_lane_recv_limit() >= MAX_COMBINED_SESSIONS);
        let state = state();
        let (engine, lane) = open(&state, "hot").await;
        let hold = engine.write().await;
        let commit = |rid: String| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(&rid, &rid)]).await })
        };
        let parked = commit("parked".into());
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let behind: Vec<_> = (0..MAX_COMBINED_SESSIONS)
            .map(|i| commit(format!("b{i}")))
            .collect();
        eventually("the batch to queue", || {
            queued_runs(&lane) == MAX_COMBINED_SESSIONS
        })
        .await;
        drop(hold);
        parked.await.unwrap().unwrap();
        for t in behind {
            t.await.unwrap().unwrap();
        }
        assert_eq!(
            lane.stats.last_batch_sessions.load(Ordering::Relaxed),
            MAX_COMBINED_SESSIONS
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fused_runs_reply_at_each_run_boundary_not_after_the_whole_fusion() {
        let state = state();
        let (engine, lane) = open(&state, "boundaries").await;
        let hold = engine.write().await;
        let commit = |rid: &'static str, n: usize| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move {
                let run = (0..n).map(|i| queued(&format!("{rid}-{i}"), rid)).collect();
                lane.commit(&engine, run).await
            })
        };
        let park = commit("park", 1);
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let fast = commit("fast", 1);
        let slow = commit("slow", 512);
        eventually("the fused batch to queue", || queued_runs(&lane) >= 2).await;
        drop(hold);
        park.await.unwrap().unwrap();
        let (fast_done, slow_done) = tokio::join!(fast, slow);
        let fast_reply = fast_done.unwrap().unwrap();
        assert_eq!(fast_reply.results.len(), 1);
        assert_eq!(fast_reply.results[0].0, "fast-0");
        let slow_reply = slow_done.unwrap().unwrap();
        assert_eq!(slow_reply.results.len(), 512);
        assert!(
            lane.stats.last_first_run_reply_us.load(Ordering::Relaxed) > 0,
            "first-run reply telemetry recorded"
        );
        assert!(lane.stats.multi_run_drains.load(Ordering::Relaxed) >= 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn first_fused_run_replies_before_a_later_heavy_run_finishes() {
        let state = state();
        let (engine, lane) = open(&state, "early").await;
        let hold = engine.write().await;
        let (early_tx, early_rx) = oneshot::channel::<()>();
        let engine0 = engine.clone();
        let lane0 = lane.clone();
        let park = {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move {
                lane.commit(&engine, vec![queued("park", "park")])
                    .await
                    .unwrap()
            })
        };
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let early = tokio::spawn(async move {
            let reply = lane0
                .commit(&engine0, vec![queued("early", "early")])
                .await
                .unwrap();
            let _ = early_tx.send(());
            reply
        });
        let slow_writes: Vec<_> = (0..512)
            .map(|i| queued(&format!("slow-{i}"), "slow"))
            .collect();
        let slow = {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, slow_writes).await.unwrap() })
        };
        eventually("both runs to queue", || queued_runs(&lane) >= 2).await;
        drop(hold);
        park.await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), early_rx)
            .await
            .expect("early run should reply before slow run times out")
            .unwrap();
        assert_eq!(early.await.unwrap().results[0].0, "early");
        assert_eq!(slow.await.unwrap().results.len(), 512);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runs_larger_than_the_byte_budget_still_commit() {
        let state = state();
        let (engine, lane) = open(&state, "big").await;
        let tasks: Vec<_> = (0..8)
            .map(|p| {
                let (engine, lane) = (engine.clone(), lane.clone());
                tokio::spawn(async move {
                    let mut write = queued(&format!("r{p}"), &format!("k{p}"));
                    write.as_mut().unwrap().bytes = [64, MAX_LANE_QUEUED_BYTES * 2][p % 2];
                    lane.commit(&engine, vec![write]).await
                })
            })
            .collect();
        for t in tasks {
            let reply = tokio::time::timeout(Duration::from_secs(10), t).await;
            assert_eq!(reply.unwrap().unwrap().unwrap().results.len(), 1);
        }
        eventually("the bytes to be returned", || {
            lane.bytes.available_permits() == MAX_LANE_QUEUED_BYTES
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_publisher_does_not_cancel_its_enqueued_run() {
        let state = state();
        let (engine, lane) = open(&state, "hold").await;
        let hold = engine.write().await;
        let commit = |rid: &'static str| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(rid, rid)]).await })
        };
        // One run in the worker's hands, one still queued; both publishers go away.
        let mid_hold = commit("mid");
        eventually("the worker to take the first run", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let in_queue = commit("queued");
        eventually("the second run to queue", || queued_runs(&lane) == 1).await;
        for t in [mid_hold, in_queue] {
            t.abort();
            let err = t.await;
            assert!(err.is_err());
            assert!(err.err().unwrap().is_cancelled());
        }
        drop(hold);
        let reply = lane.commit(&engine, vec![queued("after", "after")]).await;
        assert_eq!(offsets(&reply.unwrap()), [3]);
        eventually("the bytes to be returned", || {
            lane.bytes.available_permits() == MAX_LANE_QUEUED_BYTES
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_worker_serves_a_topic_across_generations_and_instances() {
        let state = state();
        let (old, lane) = open(&state, "promo").await;
        let hold = old.write().await;
        let commit = |engine: &SharedEngine, rid: &'static str| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(rid, rid)]).await })
        };
        let first = commit(&old, "old-1");
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let second = commit(&old, "old-2");
        eventually("old-2 to queue", || queued_runs(&lane) == 1).await;
        let new = self::state()
            .topics
            .engine_for(Some("promo"))
            .await
            .unwrap();
        let third = commit(&new, "new-1");
        eventually("new-1 to queue", || queued_runs(&lane) == 2).await;
        assert!(!third.is_finished(), "the old instance still owns the lane");
        let mut hold = hold;
        hold.bump_generation("g-promoted".into());
        drop(hold);

        assert_eq!(offsets(&first.await.unwrap().unwrap()), [1]);
        assert_eq!(offsets(&second.await.unwrap().unwrap()), [2]);
        assert_eq!(offsets(&third.await.unwrap().unwrap()), [1]);
        assert_eq!(new.read().await.committed_offset(), 1);
        assert_eq!(old.read().await.committed_offset(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_the_lane_commits_what_is_queued_and_releases_the_engine() {
        let state = state();
        let engine = state.topics.engine_for(Some("bye")).await.unwrap();
        let lanes = TopicCommitLanes::default();
        let lane = lanes.lane(&Arc::from("bye"));
        let handles = Arc::strong_count(&engine);
        let hold = engine.write().await;
        let tasks: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|rid| {
                let (engine, lane) = (engine.clone(), lane.clone());
                tokio::spawn(async move { lane.commit(&engine, vec![queued(rid, rid)]).await })
            })
            .collect();
        let stats = lane.stats.clone();
        eventually("both runs to be enqueued", || {
            stats.last_batch_sessions.load(Ordering::Relaxed) + queued_runs(&lane) >= 2
        })
        .await;
        for t in &tasks {
            t.abort();
        }
        drop((lane, lanes));
        drop(hold);
        eventually("the worker to exit", || {
            Arc::strong_count(&engine) == handles && Arc::strong_count(&stats) == 1
        })
        .await;
        assert_eq!(engine.read().await.committed_offset(), 2);
    }

    fn wide_queued(rid: &str, pad_len: usize) -> QueuedWriteSlot {
        let pad = "q".repeat(pad_len);
        Some(QueuedWrite {
            rid: rid.into(),
            write: PreparedWrite::publish(
                rid.into(),
                Some(json!({"touch": 1, "pad": pad})),
                false,
                None,
                None,
            ),
            receipt_floor: None,
            producer: None,
            bytes: pad_len.saturating_add(128),
            trace_token: None,
        })
    }

    #[test]
    fn compact_credit_is_exact_and_falls_back_under_pressure() {
        let budget = Arc::new(Semaphore::new(2048));
        let mut writes = [queued("a", "a"), queued("b", "b")];
        let blocker = budget.try_acquire().unwrap();
        assert!(charge_compact(&Default::default(), &budget, &mut writes, 128).is_none());
        drop(blocker);
        assert!(charge_compact(
            &Default::default(),
            &budget,
            &mut writes,
            MAX_LANE_QUEUED_BYTES
        )
        .is_none());
        let charge = charge_compact(&Default::default(), &budget, &mut writes, 128);
        let bytes: usize = writes
            .iter()
            .flatten()
            .map(|w| w.write.as_ref().unwrap().wide_preencode_charge())
            .sum();
        assert_eq!(bytes > 0, i5_wide_preencode_enabled());
        assert_eq!(budget.available_permits() + bytes, 2048);
        drop(charge);
        assert_eq!(budget.available_permits(), 2048);
    }

    #[test]
    fn i5_gate_controls_candidate_construction() {
        let budget = Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES));
        let mut writes = vec![wide_queued("g", 2048)];
        let base = writes[0].as_ref().unwrap().bytes;
        let permit = charge_wide_preencode(&budget, &mut writes, base);
        assert_eq!(permit.is_some(), i5_wide_preencode_enabled());
        let extra = permit.as_ref().map_or(0, |p| p.num_permits());
        assert_eq!(
            writes[0]
                .as_ref()
                .unwrap()
                .write
                .as_ref()
                .unwrap()
                .wide_preencode_charge(),
            extra
        );
        assert_eq!(
            budget.available_permits(),
            MAX_LANE_SPECULATIVE_BYTES - extra
        );
        drop((writes, permit));
        assert_eq!(budget.available_permits(), MAX_LANE_SPECULATIVE_BYTES);
    }

    #[test]
    fn speculative_budget_drops_candidates_that_would_exceed_cap() {
        for (credits, base) in [
            (400, 0),
            (MAX_LANE_SPECULATIVE_BYTES, MAX_LANE_QUEUED_BYTES),
        ] {
            let budget = Arc::new(Semaphore::new(credits));
            let mut writes = vec![wide_queued("a", 2048), wide_queued("b", 2048)];
            assert!(charge_wide_preencode(&budget, &mut writes, base).is_none());
            assert!(writes
                .iter()
                .flatten()
                .all(|w| { w.write.as_ref().unwrap().wide_preencode_charge() == 0 }));
            assert_eq!(budget.available_permits(), credits);
        }
    }

    #[test]
    fn i5_small_row_charge_skips_wide_preencode() {
        let budget = Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES));
        let mut writes = vec![queued("small", "small")];
        let base = writes[0].as_ref().unwrap().bytes;
        assert!(charge_wide_preencode(&budget, &mut writes, base).is_none());
        assert_eq!(
            writes[0]
                .as_ref()
                .unwrap()
                .write
                .as_ref()
                .unwrap()
                .wide_preencode_charge(),
            0
        );
        assert_eq!(budget.available_permits(), MAX_LANE_SPECULATIVE_BYTES);
    }

    #[test]
    fn i5_small_input_frame_skips_before_speculative_encode() {
        use crate::engine::I5_INPUT_SKIP_BYTES;

        let budget = Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES));
        let mut writes = vec![queued("small", "small")];
        assert!(writes[0].as_ref().unwrap().bytes < I5_INPUT_SKIP_BYTES);
        assert!(!writes[0]
            .as_ref()
            .unwrap()
            .write
            .as_ref()
            .unwrap()
            .i5_may_speculate());
        let base = writes[0].as_ref().unwrap().bytes;
        assert!(charge_wide_preencode(&budget, &mut writes, base).is_none());
        assert_eq!(
            writes[0]
                .as_ref()
                .unwrap()
                .write
                .as_ref()
                .unwrap()
                .wide_preencode_charge(),
            0
        );
        assert_eq!(budget.available_permits(), MAX_LANE_SPECULATIVE_BYTES);
    }

    #[test]
    fn i5_concurrent_candidates_cannot_overbook_the_last_reservation() {
        if !i5_wide_preencode_enabled() {
            return;
        }
        let budget = Arc::new(Semaphore::new(WIDE_REPLACE_MAX_BYTES));
        let start = std::sync::Barrier::new(8);
        let held = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let mut writes = vec![wide_queued("a", 2048)];
                        let base = writes[0].as_ref().unwrap().bytes;
                        start.wait();
                        let permit = charge_wide_preencode(&budget, &mut writes, base);
                        (writes, permit)
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(held.iter().filter(|(_, p)| p.is_some()).count(), 1);
        let charged: usize = held
            .iter()
            .map(|(w, _)| {
                w[0].as_ref()
                    .unwrap()
                    .write
                    .as_ref()
                    .unwrap()
                    .wide_preencode_charge()
            })
            .sum();
        assert_eq!(budget.available_permits() + charged, WIDE_REPLACE_MAX_BYTES);
        drop(held);
        assert_eq!(budget.available_permits(), WIDE_REPLACE_MAX_BYTES);
    }

    #[tokio::test]
    async fn durable_coalesced_runs_hold_admission_until_completion_or_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let state = durable_state(dir.path());
        let engine = state.topics.engine_for(Some("charges")).await.unwrap();
        // Control dequeue explicitly so both real admissions reach the same drain.
        let (runs, mut queue) = mpsc::channel(2);
        let lane = TopicCommitLane {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats: Arc::new(LaneStats::default()),
            speculative: Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES)),
            registered: false,
            compact_fields: Default::default(),
        };
        let available = || {
            (
                lane.bytes.available_permits(),
                lane.speculative.available_permits(),
            )
        };
        let full = (MAX_LANE_QUEUED_BYTES, MAX_LANE_SPECULATIVE_BYTES);
        for cancel_drain in [true, false] {
            let mut first = Box::pin(lane.commit(&engine, vec![wide_queued("a", 2048)]));
            let mut second = Box::pin(lane.commit(&engine, vec![wide_queued("b", 2048)]));
            assert!(first.as_mut().now_or_never().is_none());
            assert!(second.as_mut().now_or_never().is_none());
            let mut batch = vec![queue.try_recv().unwrap(), queue.try_recv().unwrap()];
            let charged = available();
            assert!(charged.0 < full.0);
            assert_eq!(charged.1 < full.1, i5_wide_preencode_enabled());

            // The durable-lane probe can read. The first write hold must wait.
            let hold = engine.read().await;
            assert!(hold.durable_lane().is_some());
            let mut drain = Box::pin(drain_batch(&engine, batch.drain(..), &lane.stats));
            assert!(drain.as_mut().now_or_never().is_none());
            assert_eq!(available(), charged);
            drop(first);
            assert_eq!(available(), charged, "publisher drop cannot release a run");
            drop(hold);
            if cancel_drain {
                drop(drain);
                assert!(matches!(second.await, Err(OutcomeUnknown)));
                assert_eq!(engine.read().await.committed_offset(), 0);
            } else {
                drain.await;
                let reply = second.await.unwrap();
                assert!(reply.journaled);
                assert!(!reply.contended);
                assert_eq!(offsets(&reply), vec![2]);
                assert_eq!(engine.read().await.committed_offset(), 2);
            }
            assert_eq!(available(), full);
        }
    }

    #[tokio::test]
    async fn i5_cancel_before_enqueue_and_refuse_after_close_return_once() {
        if !i5_wide_preencode_enabled() {
            return;
        }
        let state = state();
        let engine = state.topics.engine_for(Some("i5")).await.unwrap();
        let (runs, rx) = mpsc::channel(1);
        let lane = TopicCommitLane {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats: Arc::new(LaneStats::default()),
            speculative: Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES)),
            registered: false,
            compact_fields: Default::default(),
        };
        for block_bytes in [true, false] {
            let lock = if block_bytes {
                Some(
                    lane.bytes
                        .try_acquire_many(MAX_LANE_QUEUED_BYTES as u32)
                        .unwrap(),
                )
            } else {
                None
            };
            let slot = if block_bytes {
                None
            } else {
                Some(lane.runs.try_reserve().unwrap())
            };
            let mut pending = Box::pin(lane.commit(&engine, vec![wide_queued("a", 2048)]));
            assert!(pending.as_mut().now_or_never().is_none());
            assert!(lane.speculative.available_permits() < MAX_LANE_SPECULATIVE_BYTES);
            drop(pending);
            drop((lock, slot));
            assert_eq!(
                lane.speculative.available_permits(),
                MAX_LANE_SPECULATIVE_BYTES
            );
            assert_eq!(lane.bytes.available_permits(), MAX_LANE_QUEUED_BYTES);
        }
        drop(rx);
        let rows = lane
            .commit(&engine, vec![wide_queued("b", 2048)])
            .await
            .unwrap();
        assert_eq!(
            rows.results[0].1.as_ref().unwrap_err().code(),
            ErrorCode::Busy
        );
        assert_eq!(
            lane.speculative.available_permits(),
            MAX_LANE_SPECULATIVE_BYTES
        );
        assert_eq!(engine.read().await.committed_offset(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn i5_queued_owner_survives_publisher_drop_and_worker_unwind() {
        if !i5_wide_preencode_enabled() {
            return;
        }
        let state = state();
        // A worker may dequeue before waiting for the engine lock. Start it
        // only after the publisher has dropped its still-queued request.
        let engine = state.topics.engine_for(Some("i5-panic")).await.unwrap();
        let (runs, queue) = mpsc::channel(MAX_LANE_QUEUED_RUNS);
        let lane = TopicCommitLane {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats: Arc::new(LaneStats::default()),
            speculative: Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES)),
            registered: false,
            compact_fields: Default::default(),
        };
        let hold = engine.write().await;
        let mut pending = Box::pin(lane.commit(&engine, vec![wide_queued(PANIC_RID, 2048)]));
        assert!(pending.as_mut().now_or_never().is_none());
        assert_eq!(queued_runs(&lane), 1);
        drop(pending);
        assert!(lane.speculative.available_permits() < MAX_LANE_SPECULATIVE_BYTES);
        spawn_topic_owner(
            "volts-tpc-i5-panic".into(),
            run_topic_owner_loop("i5-panic".into(), queue, lane.stats.clone()),
        );
        drop(hold);
        eventually("worker to stop", || lane.runs.is_closed()).await;
        assert_eq!(
            lane.speculative.available_permits(),
            MAX_LANE_SPECULATIVE_BYTES
        );
        assert_eq!(lane.bytes.available_permits(), MAX_LANE_QUEUED_BYTES);
        assert_eq!(engine.read().await.committed_offset(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn i5_lane_releases_speculative_budget_after_commit() {
        if !i5_wide_preencode_enabled() {
            return;
        }
        let state = state();
        let (engine, lane) = open(&state, "parity").await;
        lane.commit(&engine, vec![queued("s", "s")]).await.unwrap();
        eventually("speculative budget after small commit", || {
            lane.speculative.available_permits() == MAX_LANE_SPECULATIVE_BYTES
        })
        .await;
        lane.commit(&engine, vec![wide_queued("w", 2048)])
            .await
            .unwrap();
        eventually("speculative budget after wide commit", || {
            lane.speculative.available_permits() == MAX_LANE_SPECULATIVE_BYTES
        })
        .await;
        assert_eq!(engine.read().await.committed_offset(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn bounded_recv_caps_fused_runs_under_burst() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "4");
        let state = state();
        let (engine, lane) = open(&state, "bounded-cap").await;
        let hold = engine.write().await;
        let commit = |rid: String| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(&rid, &rid)]).await })
        };
        let parked = commit("parked".into());
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let behind: Vec<_> = (0..12).map(|i| commit(format!("b{i}"))).collect();
        eventually("the batch to queue", || queued_runs(&lane) >= 8).await;
        drop(hold);
        parked.await.unwrap().unwrap();
        for t in behind {
            t.await.unwrap().unwrap();
        }
        assert!(
            lane.stats.max_fused_runs.load(Ordering::Relaxed) <= 4,
            "bounded fusion width"
        );
        assert_eq!(engine.read().await.committed_offset(), 13);
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn cold_topic_commits_while_hot_lane_drains_a_burst() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "2");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "50");
        let state = state();
        let (hot, hot_lane) = open(&state, "fair-hot").await;
        let (cold, cold_lane) = open(&state, "fair-cold").await;
        let hold = hot.write().await;
        let flood: Vec<_> = (0..24)
            .map(|i| {
                let (engine, lane) = (hot.clone(), hot_lane.clone());
                let rid = format!("h{i}");
                tokio::spawn(async move { lane.commit(&engine, vec![queued(&rid, &rid)]).await })
            })
            .collect();
        eventually("hot queue to backlog", || queued_runs(&hot_lane) >= 4).await;
        let cold_done = {
            let (engine, lane) = (cold.clone(), cold_lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued("c0", "c0")]).await })
        };
        let cold_reply = tokio::time::timeout(Duration::from_secs(5), cold_done)
            .await
            .expect("cold topic should commit while hot is still draining")
            .unwrap()
            .unwrap();
        assert_eq!(cold_reply.results[0].0, "c0");
        drop(hold);
        for t in flood {
            t.await.unwrap().unwrap();
        }
        assert_eq!(cold.read().await.committed_offset(), 1);
        assert_eq!(hot.read().await.committed_offset(), 24);
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn bounded_and_legacy_paths_match_offsets_for_same_load() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        const N: usize = 48;
        async fn run_load(bounded: bool) -> u64 {
            if bounded {
                std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
                std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "3");
                std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "100");
            } else {
                std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "0");
            }
            let state = state();
            let (engine, lane) = open(&state, "offset-parity").await;
            let barrier = Arc::new(Barrier::new(8));
            let tasks: Vec<_> = (0..8)
                .map(|p| {
                    let (engine, lane, barrier) = (engine.clone(), lane.clone(), barrier.clone());
                    tokio::spawn(async move {
                        barrier.wait().await;
                        for n in 0..N / 8 {
                            let rid = format!("p{p}-{n}");
                            lane.commit(&engine, vec![queued(&rid, &rid)])
                                .await
                                .unwrap();
                        }
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            let off = engine.read().await.committed_offset();
            std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
            std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
            std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
            off
        }
        let legacy = run_load(false).await;
        let bounded = run_load(true).await;
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        assert_eq!(legacy, N as u64);
        assert_eq!(bounded, N as u64);
        assert_eq!(legacy, bounded);
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn durable_bounded_burst_preserves_wal_offsets() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "2");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "200");
        let dir = tempfile::tempdir().unwrap();
        let config = BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        };
        let state = BrokerRuntime::new(config)
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let (engine, lane) = open(&state, "orders-durable").await;
        let mut offsets = Vec::new();
        for i in 0..32u64 {
            let rid = format!("w{i}");
            let reply = lane
                .commit(
                    &engine,
                    vec![Some(QueuedWrite {
                        rid: rid.clone(),
                        write: PreparedWrite::publish(
                            rid.clone(),
                            Some(json!({"i": i})),
                            false,
                            None,
                            None,
                        ),
                        receipt_floor: None,
                        producer: None,
                        bytes: 96,
                        trace_token: None,
                    })],
                )
                .await
                .unwrap();
            assert!(reply.journaled);
            offsets.push(reply.results[0].1.as_ref().unwrap().offset);
        }
        assert_eq!(offsets, (1..=32).collect::<Vec<_>>());
        assert_eq!(engine.read().await.committed_offset(), 32);
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_worker_refuses_what_it_never_started() {
        let state = state();
        let (engine, lane) = open(&state, "bad").await;
        let hold = engine.write().await;
        let commit = |rid: &'static str| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(rid, rid)]).await })
        };
        let started = commit(PANIC_RID);
        eventually("the worker to park", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        // More than one batch, and more than the queue holds.
        let waiting: Vec<_> = (0..MAX_LANE_QUEUED_RUNS + 8).map(|_| commit("w")).collect();
        eventually("the queue to fill", || {
            queued_runs(&lane) == MAX_LANE_QUEUED_RUNS
        })
        .await;
        drop(hold);

        assert!(started.await.unwrap().is_err(), "outcome is unknown");
        for t in waiting {
            let reply = tokio::time::timeout(Duration::from_secs(10), t).await;
            let reply = reply.unwrap().unwrap().unwrap();
            assert!(!reply.journaled);
            assert_eq!(reply.results[0].0, "w");
            assert_eq!(
                reply.results[0].1.as_ref().unwrap_err().code(),
                ErrorCode::Busy
            );
        }
        let late = lane.commit(&engine, vec![queued("l", "l")]).await.unwrap();
        assert!(late.results[0].1.is_err());
        assert_eq!(state.commit_lanes.stats(Some("bad"))[0]["failed"], true);
        eventually("the bytes to be returned", || {
            lane.bytes.available_permits() == MAX_LANE_QUEUED_BYTES
        })
        .await;
    }

    fn queued_producer(rid: &str, key: &str, producer: (&str, u64)) -> QueuedWriteSlot {
        Some(QueuedWrite {
            rid: rid.into(),
            write: PreparedWrite::publish(key.into(), Some(json!({"n": 1})), false, None, None),
            receipt_floor: None,
            producer: Some((producer.0.into(), producer.1)),
            bytes: 64,
            trace_token: None,
        })
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_coalesced_runs_preserve_producer_identity_and_order() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "64");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "64");
        let dir = tempfile::tempdir().unwrap();
        let state = durable_state(dir.path());
        let (engine, lane) = open(&state, "w1-producers").await;
        let hold = engine.write().await;
        let commit = |rid: &'static str, producer_id: &str, seq: u64| {
            let (engine, lane) = (engine.clone(), lane.clone());
            let id = producer_id.to_string();
            let rid2 = format!("{rid}-2");
            tokio::spawn(async move {
                lane.commit(
                    &engine,
                    vec![
                        queued_producer(rid, rid, (&id, seq)),
                        queued_producer(&rid2, rid, (&id, seq)),
                    ],
                )
                .await
            })
        };
        let park = commit("park", "p0", 1);
        eventually("worker parked", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let tasks = [
            ("a", commit("a", "pa", 10)),
            ("b", commit("b", "pb", 20)),
            ("c", commit("c", "pc", 30)),
        ];
        eventually("fused backlog", || queued_runs(&lane) >= 3).await;
        drop(hold);
        park.await.unwrap().unwrap();
        for (prefix, t) in tasks {
            let rows = t.await.unwrap().unwrap();
            assert_eq!(rows.results.len(), 2);
            assert_eq!(rows.results[0].0, prefix);
            assert_eq!(rows.results[1].0, format!("{prefix}-2"));
            assert!(rows.results[0].1.is_ok());
            assert!(rows.results[1].1.is_ok());
        }
        assert!(lane.stats.multi_run_drains.load(Ordering::Relaxed) >= 1);
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_coalesced_hold_isolates_validation_errors() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "8");
        let dir = tempfile::tempdir().unwrap();
        let state = durable_state(dir.path());
        let (engine, lane) = open(&state, "w1-validate").await;
        let hold = engine.write().await;
        let bad = VoltsError::coded(ErrorCode::InvalidFrame, "injected validation", false);
        let commit = |rid: &'static str, ok: bool| {
            let (engine, lane) = (engine.clone(), lane.clone());
            let write = if ok {
                PreparedWrite::publish(rid.into(), Some(json!({"n": 1})), false, None, None)
            } else {
                Err(bad.clone())
            };
            tokio::spawn(async move {
                lane.commit(
                    &engine,
                    vec![Some(QueuedWrite {
                        rid: rid.into(),
                        write,
                        receipt_floor: None,
                        producer: None,
                        bytes: 64,
                        trace_token: None,
                    })],
                )
                .await
            })
        };
        let park = commit("park", true);
        eventually("worker parked", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let good = commit("good", true);
        let evil = commit("evil", false);
        eventually("queued pair", || queued_runs(&lane) >= 2).await;
        drop(hold);
        park.await.unwrap().unwrap();
        let good_rows = good.await.unwrap().unwrap();
        let evil_rows = evil.await.unwrap().unwrap();
        assert!(good_rows.results[0].1.is_ok());
        assert_eq!(
            evil_rows.results[0].1.as_ref().unwrap_err().code(),
            ErrorCode::InvalidFrame
        );
        assert_eq!(engine.read().await.committed_offset(), 2);
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_coalesced_hold_cap_preserves_fifo() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "2");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES", "1000000");
        let dir = tempfile::tempdir().unwrap();
        let state = durable_state(dir.path());
        let (engine, lane) = open(&state, "w1-cap").await;
        let hold = engine.write().await;
        let commit = |rid: &'static str, n: usize| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move {
                let run = (0..n)
                    .map(|i| queued(&format!("{rid}-{i}"), rid))
                    .collect::<Vec<_>>();
                lane.commit(&engine, run).await
            })
        };
        let park = commit("park", 1);
        eventually("worker parked", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let heavy = commit("heavy", 5);
        let tail = commit("tail", 1);
        eventually("fused queue", || queued_runs(&lane) >= 2).await;
        drop(hold);
        park.await.unwrap().unwrap();
        let heavy_rows = heavy.await.unwrap().unwrap();
        let tail_rows = tail.await.unwrap().unwrap();
        assert_eq!(
            heavy_rows
                .results
                .iter()
                .map(|(r, _)| r.as_str())
                .collect::<Vec<_>>(),
            (0..5).map(|i| format!("heavy-{i}")).collect::<Vec<_>>()
        );
        assert_eq!(tail_rows.results[0].0, "tail-0");
        assert_eq!(&offsets(&heavy_rows), &(2..=6).collect::<Vec<_>>());
        assert_eq!(tail_rows.results[0].1.as_ref().unwrap().offset, 7);
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn coalesced_hold_classifies_all_runs_with_shared_receipt_snapshot() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        crate::wal_lane::TEST_COHERENT.set(Some(true));
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "16");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "1000000");
        let dir = tempfile::tempdir().unwrap();
        let state = durable_state(dir.path());
        let (engine, _) = open(&state, "w2-classifier").await;
        let mut first_writes: Vec<_> = (0..4).map(|i| queued(&format!("a{i}"), "ka")).collect();
        let mut second_writes: Vec<_> = (0..4).map(|i| queued(&format!("b{i}"), "kb")).collect();
        let mut first_results = Vec::new();
        let mut second_results = Vec::new();
        let mut first_head = 0usize;
        let mut second_head = 0usize;
        let mut replied = [false, false];
        let mut scratch = CommitHoldScratch::default();
        let lane = engine.read().await.durable_lane().unwrap().clone();
        let (_, done) = {
            let mut coalesced = [
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut first_writes,
                    results: &mut first_results,
                    head: &mut first_head,
                },
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut second_writes,
                    results: &mut second_results,
                    head: &mut second_head,
                },
            ];
            crate::server::commit_coalesced_one_hold(
                &engine,
                &mut coalesced,
                &mut replied,
                &mut scratch,
            )
            .await
        };
        assert_eq!(done, vec![0, 1]);
        let journal = lane.wal_sync_stats();
        for (_, result) in first_results
            .iter()
            .chain(second_results.iter())
            .filter(|(_, r)| r.is_ok())
        {
            let ack = result.as_ref().unwrap();
            assert_eq!(
                ack.achieved,
                volts_storage::ReceiptLevel::for_wal_offset(&journal, ack.offset),
                "shared hold classifier must match conservative levels"
            );
        }
        assert!(first_writes.is_empty() && second_writes.is_empty());
        crate::wal_lane::TEST_COHERENT.set(None);
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_coalesced_wal_failure_attributes_only_dependent_holds() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "1");
        let dir = tempfile::tempdir().unwrap();
        let config = BrokerConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..BrokerConfig::default()
        };
        let state = BrokerRuntime::new(config)
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None);
        let engine = state.topics.engine_for(Some("w1-wal-unit")).await.unwrap();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        let mut first_writes = vec![queued("a0", "a0")];
        let mut first_results = Vec::new();
        let mut second_writes = vec![queued("b0", "b0")];
        let mut second_results = Vec::new();
        let mut first_head = 0usize;
        let mut second_head = 0usize;
        let mut replied = [false, false];
        let mut scratch = CommitHoldScratch::default();
        let (_, done0) = {
            let mut coalesced = [
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut first_writes,
                    results: &mut first_results,
                    head: &mut first_head,
                },
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut second_writes,
                    results: &mut second_results,
                    head: &mut second_head,
                },
            ];
            crate::server::commit_coalesced_one_hold(
                &engine,
                &mut coalesced,
                &mut replied,
                &mut scratch,
            )
            .await
        };
        assert_eq!(done0, vec![0]);
        assert!(first_results[0].1.is_ok());
        if let Some(lane) = engine.read().await.durable_lane().cloned() {
            crate::sync::lock_unpoisoned(&lane.partition).fence_wal("test fence".into());
        }
        let (_, done1) = {
            let mut coalesced = [
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut first_writes,
                    results: &mut first_results,
                    head: &mut first_head,
                },
                CoalescedCommitRun {
                    retired: &mut Default::default(),
                    writes: &mut second_writes,
                    results: &mut second_results,
                    head: &mut second_head,
                },
            ];
            crate::server::commit_coalesced_one_hold(
                &engine,
                &mut coalesced,
                &mut replied,
                &mut scratch,
            )
            .await
        };
        assert_eq!(done1, vec![1]);
        assert!(second_results[0].1.is_err());
        assert!(first_results[0].1.is_ok());
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn volatile_multi_run_fused_batch_commits_without_durable_lane() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        let state = state();
        let (engine, lane) = open(&state, "volatile-fused").await;
        assert!(engine.read().await.durable_lane().is_none());
        let hold = engine.write().await;
        let commit = |rid: &'static str| {
            let (engine, lane) = (engine.clone(), lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued(rid, rid)]).await })
        };
        let park = commit("park");
        eventually("worker parked", || {
            lane.stats.last_batch_sessions.load(Ordering::Relaxed) == 1
        })
        .await;
        let a = commit("a");
        let b = commit("b");
        eventually("queued fused runs", || queued_runs(&lane) >= 2).await;
        drop(hold);
        park.await.unwrap().unwrap();
        a.await.unwrap().unwrap();
        b.await.unwrap().unwrap();
        eventually("queue drained", || queued_runs(&lane) == 0).await;
        assert_eq!(engine.read().await.committed_offset(), 3);
        let tail = lane
            .commit(&engine, vec![queued("tail", "tail")])
            .await
            .unwrap();
        assert!(!tail.journaled);
    }

    #[test]
    fn cap_run_writes_buffer_shrinks_oversized_empty_vec() {
        let mut buf = Vec::with_capacity(RUN_WRITES_CAP * 8);
        buf.push(queued("x", "x"));
        let capped = cap_run_writes_buffer(buf);
        assert!(capped.is_empty());
        assert!(capped.capacity() <= RUN_WRITES_CAP);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_returns_empty_capped_writes_buffer_for_session_reuse() {
        let state = state();
        let (engine, lane) = open(&state, "o2-reuse").await;
        let mut buf = Vec::with_capacity(RUN_WRITES_CAP * 4);
        for i in 0..RUN_WRITES_CAP {
            buf.push(queued(&format!("r{i}"), "k"));
        }
        let reply = lane.commit(&engine, buf).await.unwrap();
        assert_eq!(reply.results.len(), RUN_WRITES_CAP);
        assert!(reply.writes.is_empty());
        assert!(reply.writes.capacity() <= RUN_WRITES_CAP);
        let mut writes = reply.writes;
        writes.push(queued("tail", "tail"));
        let reply2 = lane.commit(&engine, writes).await.unwrap();
        assert_eq!(reply2.results.len(), 1);
        assert!(reply2.writes.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_results_preserve_error_positions_in_order() {
        let state = state();
        let (engine, lane) = open(&state, "o2-errpos").await;
        let bad = VoltsError::coded(ErrorCode::InvalidFrame, "injected mid-run", false);
        let run = vec![
            queued("ok-0", "k"),
            Some(QueuedWrite {
                rid: "bad-1".into(),
                write: Err(bad),
                receipt_floor: None,
                producer: None,
                bytes: 64,
                trace_token: None,
            }),
            queued("ok-2", "k"),
        ];
        let reply = lane.commit(&engine, run).await.unwrap();
        assert_eq!(reply.results.len(), 3);
        assert_eq!(reply.results[0].0, "ok-0");
        assert!(reply.results[0].1.is_ok());
        assert_eq!(reply.results[1].0, "bad-1");
        assert!(reply.results[1].1.is_err());
        assert_eq!(reply.results[2].0, "ok-2");
        assert!(reply.results[2].1.is_ok());
        assert!(reply.writes.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn singleton_recv_uses_fast_path_without_fusing_counter() {
        let state = state();
        let (engine, lane) = open(&state, "o2-single").await;
        lane.commit(&engine, vec![queued("only", "only")])
            .await
            .unwrap();
        assert_eq!(lane.stats.last_batch_sessions.load(Ordering::Relaxed), 1);
        assert_eq!(lane.stats.multi_run_drains.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_flag_does_not_change_recv_or_hold_tuning() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "11");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "17");
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        assert_eq!(topic_lane_recv_limit(), 11);
        assert_eq!(topic_commit_hold_time(), Duration::from_micros(17));
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        assert_eq!(topic_lane_recv_limit(), 11);
        assert_eq!(topic_commit_hold_time(), Duration::from_micros(17));
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
    }

    // Use a directly polled owner so we can inspect credits while yield_now is pending.
    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn completed_runs_return_credits_before_fairness_yield() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD", "1");
        let state = state();
        let engine = state.topics.engine_for(Some("credit-yield")).await.unwrap();
        let (runs, mut rx) = mpsc::channel(2);
        let lane = TopicCommitLane {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats: Arc::new(LaneStats::default()),
            speculative: Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES)),
            registered: false,
            compact_fields: Default::default(),
        };
        let mut first = Box::pin(lane.commit(&engine, vec![wide_queued("first", 2048)]));
        assert!(first.as_mut().now_or_never().is_none());
        let run = rx.try_recv().unwrap();
        let mut owner = Box::pin(drain_one_run(&engine, run, &lane.stats));
        assert!(owner.as_mut().now_or_never().is_none());
        let one = first
            .as_mut()
            .now_or_never()
            .expect("reply sent before owner yield")
            .unwrap();
        assert!(!one.contended);
        assert_eq!(offsets(&one), vec![1]);
        let observed = (
            lane.bytes.available_permits(),
            lane.speculative.available_permits(),
        );
        owner.await;
        let mut a = Box::pin(lane.commit(&engine, vec![wide_queued("a", 2048)]));
        let mut b = Box::pin(lane.commit(&engine, vec![wide_queued("b", 2048)]));
        assert!(a.as_mut().now_or_never().is_none());
        assert!(b.as_mut().now_or_never().is_none());
        let mut batch = vec![rx.try_recv().unwrap(), rx.try_recv().unwrap()];
        let tail_bytes = batch[1]._bytes.num_permits();
        let tail_spec = batch[1]
            ._speculative
            .as_ref()
            .map_or(0, |v| v.num_permits());
        let mut fused = Box::pin(drain_batch(&engine, batch.drain(..), &lane.stats));
        assert!(fused.as_mut().now_or_never().is_none());
        let early = a
            .as_mut()
            .now_or_never()
            .expect("reply sent before owner yield")
            .unwrap();
        assert!(early.contended);
        assert_eq!(offsets(&early), vec![2]);
        assert!(b.as_mut().now_or_never().is_none());
        let in_flight = (
            lane.bytes.available_permits(),
            lane.speculative.available_permits(),
        );
        fused.await;
        std::env::remove_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        let last = b.await.unwrap();
        assert!(last.contended);
        assert_eq!(offsets(&last), vec![3]);
        assert_eq!(
            observed,
            (MAX_LANE_QUEUED_BYTES, MAX_LANE_SPECULATIVE_BYTES)
        );
        assert_eq!(
            in_flight,
            (
                MAX_LANE_QUEUED_BYTES - tail_bytes,
                MAX_LANE_SPECULATIVE_BYTES - tail_spec
            )
        );
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn queue_residence_is_not_a_spent_owner_turn() {
        let _guard = crate::runtime_tuning::tuning_env_lock();
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "60000000");
        std::env::set_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD", "1");
        let state = state();
        let engine = state.topics.engine_for(Some("spent-turn")).await.unwrap();
        let (runs, mut rx) = mpsc::channel(1);
        let lane = TopicCommitLane {
            runs,
            bytes: Arc::new(Semaphore::new(MAX_LANE_QUEUED_BYTES)),
            stats: Arc::new(LaneStats::default()),
            speculative: Arc::new(Semaphore::new(MAX_LANE_SPECULATIVE_BYTES)),
            registered: false,
            compact_fields: Default::default(),
        };
        let mut first = Box::pin(lane.commit(&engine, vec![queued("first", "a")]));
        assert!(first.as_mut().now_or_never().is_none());
        let mut run = rx.try_recv().unwrap();
        run.submitted -= Duration::from_secs(90);
        drain_one_run(&engine, run, &lane.stats).await;
        std::env::remove_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        assert_eq!(offsets(&first.await.unwrap()), vec![1]);
        assert!(lane.stats.last_queue_age_us.load(Ordering::Relaxed) >= 90_000_000);
        assert_eq!(lane.stats.bounded_yields.load(Ordering::Relaxed), 0);
    }
}
