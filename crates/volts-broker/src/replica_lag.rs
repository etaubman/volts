//! Live backlog of each replica connection, per topic stream.
//!
//! One `StreamCursor` per `(replica connection, topic, stream)` holds the three positions
//! a backlog is made of: the primary's committed head (read from the topic's durable lane),
//! the tail cursor (what the primary has read and sent to that replica) and the offset the
//! replica acknowledged. The sender sizes its batches from it and metrics, status and
//! readiness report from it, so they cannot disagree.
//!
//! **Zero lag.** A backlog reads the acknowledged offset first and the head after it, so
//! its entries are never below what they were at the moment of the acknowledgement: a
//! replica reports zero only when its acknowledged offset equals the head taken at the
//! same instant.
//!
//! **Stalled.** A connected replica that is behind and has not advanced its acknowledged
//! offset for the configured interval is [`LagState::Stalled`].

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use volts_storage::ReceiptLevel;

use crate::durable_lane::DurableLane;

/// A stream this close to its topic's head is read without handing over to another thread.
pub(crate) const NEAR_HEAD_ENTRIES: u64 = 256;
pub(crate) const NEAR_HEAD_BYTES: usize = 256 << 10;
/// Entries in one `REPL_ENTRIES`. Replicas were measured to catch up slower with larger ones.
pub(crate) const BATCH_ENTRIES: usize = 2_048;
/// Entry bytes in one `REPL_ENTRIES`, so topics with large documents do not hold up others.
pub(crate) const BATCH_BYTES_MAX: usize = 8 << 20;
/// How long a behind replica may go without acknowledging progress before it is stalled.
pub const DEFAULT_STALL_AFTER: Duration = Duration::from_secs(5);
/// Sent batches remembered per stream to price unacknowledged bytes.
const SHIPPED_BATCHES: usize = 1_024;
/// Data streams are partition 0 until topics are partitioned.
const DATA_STREAM: &str = "data:0";
const NEVER: u64 = u64::MAX;

/// Where one replica stands on one stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LagState {
    /// Acknowledged through the head.
    Live,
    /// Behind, and acknowledging progress.
    CatchingUp,
    /// Behind, connected, and no acknowledged progress for the stall interval.
    Stalled,
}

/// How the sender reads a stream's next batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BatchPlan {
    /// Read on the session task instead of a blocking thread.
    pub inline: bool,
    pub max_entries: usize,
    pub max_bytes: usize,
}

/// One stream's positions, taken together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Backlog {
    pub head: u64,
    pub sent: u64,
    pub acked: u64,
    pub ack_level: ReceiptLevel,
    /// Head minus acknowledged offset.
    pub entries: u64,
    /// Head minus tail cursor.
    pub unsent: u64,
    pub bytes: u64,
    pub last_ack_age_ms: u64,
    pub behind_ms: u64,
    pub state: LagState,
}

impl Backlog {
    /// The batch to read next. Only the distance between the tail cursor and the head
    /// decides it: entries already sent cannot be read again however late their
    /// acknowledgement is.
    pub(crate) fn plan(&self) -> BatchPlan {
        let near_head = self.unsent <= NEAR_HEAD_ENTRIES;
        BatchPlan {
            // WAL segment open/seek runs on the blocking pool even when catch-up is small.
            inline: false,
            max_entries: BATCH_ENTRIES,
            max_bytes: if near_head {
                NEAR_HEAD_BYTES
            } else {
                BATCH_BYTES_MAX
            },
        }
    }

    /// Batch limits for a tail reader that already holds an on-disk segment lease.
    #[allow(dead_code)]
    pub(crate) fn plan_with_tail(&self, tail: &volts_storage::journal::WalTailer) -> BatchPlan {
        let mut plan = self.plan();
        plan.inline = tail.segment_lease_valid() && self.unsent <= NEAR_HEAD_ENTRIES;
        plan
    }
}

/// What one replica acknowledged at one offset.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplicaProgress {
    /// In the replica's memory and visible to its readers.
    pub applied: u64,
    /// In the replica's journal file. Survives that process, not that machine losing power.
    /// This is the level a sync-ack confirmation means.
    pub written: u64,
    /// On the replica's stable storage.
    pub synced: u64,
}

impl ReplicaProgress {
    fn level(&self) -> ReceiptLevel {
        match self.applied {
            0 => ReceiptLevel::Received,
            n if n <= self.synced => ReceiptLevel::Durable,
            n if n <= self.written => ReceiptLevel::Written,
            _ => ReceiptLevel::Applied,
        }
    }
}

#[derive(Default)]
struct Shipped {
    /// `(last offset, bytes sent through it)` of each batch not yet fully acknowledged.
    batches: VecDeque<(u64, u64)>,
    bytes: u64,
    entries: u64,
    acked_bytes: u64,
}

impl Shipped {
    fn record(&mut self, last: u64, entries: u64, bytes: u64) {
        self.bytes += bytes;
        self.entries += entries;
        if self.batches.len() == SHIPPED_BATCHES {
            // The next batch absorbs the oldest: it is freed only once both are covered.
            self.batches.pop_front();
        }
        self.batches.push_back((last, self.bytes));
    }

    fn acknowledge(&mut self, acked: u64) {
        while let Some(&(last, through)) = self.batches.front() {
            if last > acked {
                break;
            }
            self.acked_bytes = through;
            self.batches.pop_front();
        }
    }

    /// Bytes sent and not acknowledged, plus `unsent` entries at the mean size sent so far.
    fn behind(&self, unsent: u64) -> u64 {
        let mean = self.bytes.checked_div(self.entries).unwrap_or(0);
        (self.bytes - self.acked_bytes) + unsent.saturating_mul(mean)
    }
}

/// One replica connection's progress on one topic.
pub(crate) struct StreamCursor {
    lane: parking_lot::Mutex<Option<Arc<DurableLane>>>,
    sent: AtomicU64,
    progress: parking_lot::Mutex<ReplicaProgress>,
    base: Instant,
    /// Nanoseconds after `base`.
    last_ack: AtomicU64,
    /// When the stream last fell behind or last acknowledged progress while behind.
    behind_since: AtomicU64,
    batch_entries: AtomicU64,
    batch_bytes: AtomicU64,
    batch_bytes_limit: AtomicU64,
    shipped: parking_lot::Mutex<Shipped>,
}

impl StreamCursor {
    /// A stream the replica asked for after `progress.applied`.
    pub(crate) fn new(progress: ReplicaProgress) -> Self {
        Self {
            lane: parking_lot::Mutex::new(None),
            sent: AtomicU64::new(progress.applied),
            progress: parking_lot::Mutex::new(progress),
            base: Instant::now(),
            last_ack: AtomicU64::new(0),
            behind_since: AtomicU64::new(NEVER),
            batch_entries: AtomicU64::new(0),
            batch_bytes: AtomicU64::new(0),
            batch_bytes_limit: AtomicU64::new(0),
            shipped: parking_lot::Mutex::new(Shipped::default()),
        }
    }

    fn now(&self) -> u64 {
        self.base.elapsed().as_nanos() as u64
    }

    /// Streaming starts (or restarts after a snapshot) from `lane` after `sent`.
    pub(crate) fn start(&self, lane: Arc<DurableLane>, sent: u64) {
        *self.lane.lock() = Some(lane);
        self.sent.store(sent, Ordering::Release);
        *self.shipped.lock() = Shipped::default();
    }

    pub(crate) fn lane(&self) -> Option<Arc<DurableLane>> {
        self.lane.lock().clone()
    }

    pub(crate) fn sent(&self) -> u64 {
        self.sent.load(Ordering::Acquire)
    }

    /// The tail cursor moved to `last`; `entries` of `bytes` were sent under `plan`.
    pub(crate) fn sent_batch(&self, last: u64, entries: u64, bytes: u64, plan: BatchPlan) {
        if entries > 0 {
            self.shipped.lock().record(last, entries, bytes);
            self.batch_entries.store(entries, Ordering::Relaxed);
            self.batch_bytes.store(bytes, Ordering::Relaxed);
            self.batch_bytes_limit
                .store(plan.max_bytes as u64, Ordering::Relaxed);
        }
        self.sent.store(last, Ordering::Release);
    }

    pub(crate) fn progress(&self) -> ReplicaProgress {
        *self.progress.lock()
    }

    /// The replica reported `next`. Its offsets never move backwards on one stream.
    pub(crate) fn acknowledge(&self, next: ReplicaProgress) {
        let now = self.now();
        let advanced = {
            let mut p = self.progress.lock();
            let advanced = next.applied > p.applied;
            p.applied = p.applied.max(next.applied);
            p.written = p.written.max(next.written);
            p.synced = p.synced.max(next.synced);
            advanced.then_some(p.applied)
        };
        self.last_ack.store(now, Ordering::Release);
        if let Some(applied) = advanced {
            self.shipped.lock().acknowledge(applied);
            // Still behind restarts the stall clock; caught up clears it on the next read.
            self.behind_since.store(now, Ordering::Release);
        }
    }

    /// The stream's positions now; `None` before streaming started.
    pub(crate) fn backlog(&self, stall_after: Duration) -> Option<Backlog> {
        let progress = self.progress();
        let sent = self.sent();
        let head = self.lane.lock().as_ref()?.written_through();
        let now = self.now();
        let entries = head.saturating_sub(progress.applied);
        let unsent = head.saturating_sub(sent);
        let behind_since = if entries == 0 {
            self.behind_since.store(NEVER, Ordering::Release);
            None
        } else {
            match self.behind_since.compare_exchange(
                NEVER,
                now,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => Some(now),
                Err(at) => Some(at),
            }
        };
        let behind_ms = behind_since.map_or(0, |at| now.saturating_sub(at) / 1_000_000);
        let state = match behind_since {
            None => LagState::Live,
            Some(_) if behind_ms >= stall_after.as_millis() as u64 => LagState::Stalled,
            Some(_) => LagState::CatchingUp,
        };
        let bytes = if entries == 0 {
            0
        } else {
            self.shipped.lock().behind(unsent).max(1)
        };
        Some(Backlog {
            head,
            sent,
            acked: progress.applied,
            ack_level: progress.level(),
            entries,
            unsent,
            bytes,
            last_ack_age_ms: now.saturating_sub(self.last_ack.load(Ordering::Acquire)) / 1_000_000,
            behind_ms,
            state,
        })
    }

    pub(crate) fn last_batch(&self) -> (u64, u64, u64) {
        (
            self.batch_entries.load(Ordering::Relaxed),
            self.batch_bytes.load(Ordering::Relaxed),
            self.batch_bytes_limit.load(Ordering::Relaxed),
        )
    }
}

/// One `(replica connection, topic, stream)` as exported by metrics, status and readiness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplicaLagRow {
    /// Connection id on this primary.
    pub replica: u64,
    /// The replica's node id, when it sent one.
    pub node: Option<String>,
    pub epoch: u64,
    pub topic: String,
    pub stream: &'static str,
    pub head: u64,
    pub sent: u64,
    pub acked: u64,
    pub replica_lag_entries: u64,
    /// Bytes sent and not acknowledged, plus unsent entries priced at the mean size sent.
    pub replica_lag_bytes: u64,
    pub replica_ack_level: &'static str,
    pub replica_last_ack_age_ms: u64,
    pub state: LagState,
    /// Entries, bytes and byte budget of the last batch sent.
    pub batch_entries: u64,
    pub batch_bytes: u64,
    pub batch_bytes_limit: u64,
}

impl ReplicaLagRow {
    pub(crate) fn new(
        replica: u64,
        node: Option<String>,
        epoch: u64,
        topic: &str,
        cursor: &StreamCursor,
        b: Backlog,
    ) -> Self {
        let (batch_entries, batch_bytes, batch_bytes_limit) = cursor.last_batch();
        Self {
            replica,
            node,
            epoch,
            topic: topic.to_string(),
            stream: DATA_STREAM,
            head: b.head,
            sent: b.sent,
            acked: b.acked,
            replica_lag_entries: b.entries,
            replica_lag_bytes: b.bytes,
            replica_ack_level: b.ack_level.wire_name(),
            replica_last_ack_age_ms: b.last_ack_age_ms,
            state: b.state,
            batch_entries,
            batch_bytes,
            batch_bytes_limit,
        }
    }
}

/// Worst values across every replica stream: each is the maximum, never a sum or the last
/// stream read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplicaLagSummary {
    pub replica_lag_entries_max: u64,
    pub replica_lag_bytes_max: u64,
    pub replica_last_ack_age_ms_max: u64,
    pub replicas_stalled: u64,
    pub rows: Vec<ReplicaLagRow>,
}

impl ReplicaLagSummary {
    pub(crate) fn from_rows(rows: Vec<ReplicaLagRow>) -> Self {
        let max = |f: fn(&ReplicaLagRow) -> u64| rows.iter().map(f).max().unwrap_or(0);
        let mut stalled: Vec<u64> = rows
            .iter()
            .filter(|r| r.state == LagState::Stalled)
            .map(|r| r.replica)
            .collect();
        stalled.dedup();
        Self {
            replica_lag_entries_max: max(|r| r.replica_lag_entries),
            replica_lag_bytes_max: max(|r| r.replica_lag_bytes),
            replica_last_ack_age_ms_max: max(|r| r.replica_last_ack_age_ms),
            replicas_stalled: stalled.len() as u64,
            rows,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unacknowledged_bytes_free_by_whole_batch() {
        let mut s = Shipped::default();
        s.record(10, 10, 1_000);
        s.record(20, 10, 1_000);
        assert_eq!(s.behind(0), 2_000);
        s.acknowledge(15);
        assert_eq!(
            s.behind(0),
            1_000,
            "a partly acknowledged batch still counts"
        );
        s.acknowledge(20);
        assert_eq!(s.behind(0), 0);
        assert_eq!(s.behind(5), 500, "unsent entries at the mean size");
    }

    #[test]
    fn a_full_history_folds_its_oldest_batch_into_the_next() {
        let mut s = Shipped::default();
        for i in 1..=(SHIPPED_BATCHES as u64 + 1) {
            s.record(i, 1, 10);
        }
        s.acknowledge(1);
        assert_eq!(s.behind(0), (SHIPPED_BATCHES as u64 + 1) * 10);
        s.acknowledge(2);
        assert_eq!(s.behind(0), (SHIPPED_BATCHES as u64 - 1) * 10);
    }

    #[test]
    fn ack_levels_follow_the_reported_offsets() {
        let p = |applied, written, synced| ReplicaProgress {
            applied,
            written,
            synced,
        };
        assert_eq!(p(0, 0, 0).level(), ReceiptLevel::Received);
        assert_eq!(p(5, 0, 0).level(), ReceiptLevel::Applied);
        assert_eq!(p(5, 5, 4).level(), ReceiptLevel::Written);
        assert_eq!(p(5, 5, 5).level(), ReceiptLevel::Durable);
    }

    #[test]
    fn plans_keep_near_head_reads_small() {
        let b = |unsent| Backlog {
            head: 0,
            sent: 0,
            acked: 0,
            ack_level: ReceiptLevel::Received,
            entries: 0,
            unsent,
            bytes: 0,
            last_ack_age_ms: 0,
            behind_ms: 0,
            state: LagState::Live,
        };
        let near = b(NEAR_HEAD_ENTRIES).plan();
        assert!(!near.inline, "cold tail lease uses the blocking pool");
        assert_eq!(near.max_bytes, NEAR_HEAD_BYTES);
        let far = b(NEAR_HEAD_ENTRIES + 1).plan();
        assert!(!far.inline);
        assert_eq!(
            (far.max_entries, far.max_bytes),
            (BATCH_ENTRIES, BATCH_BYTES_MAX)
        );
    }
}
