use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use volts_agent::AiTopicCounters;
use volts_instrument::{InstrumentationSnapshot, QueueTelemetry};

/// Throughput counters per stage (requirements §4 step 7).
// Keep the three hot writers on disjoint cache lines. repr(C) preserves
// field order, while the aligned counter groups delimit each region.
#[repr(C, align(128))]
#[derive(Debug)]
pub struct Counters {
    /// Client frames read off WebSocket sessions, whatever their op.
    pub received: AtomicU64,
    pub rejected: AtomicU64,
    pub deduplicated: AtomicU64,
    pub sdk_applied: AtomicU64,
    pub rendered: AtomicU64,
    /// SOW rows removed by TTL expiry.
    pub expired: AtomicU64,
    /// SOW rows removed to stay within the key cap.
    pub evicted: AtomicU64,
    pub queues: QueueTelemetry,
    pub slow_clients: SlowClientCounters,
    /// Snapshot subscriptions failed because live changes held behind their scan
    /// exceeded the bound.
    pub snapshot_overruns: AtomicU64,
    pub auth: AuthCounters,
    pub wal: WalSyncCounters,
    /// Checkpoints the background scheduler took.
    pub checkpoints: AtomicU64,
    pub checkpoint_failures: AtomicU64,
    /// Service snapshots skipped because the revision vector matched the last save (S24).
    pub service_snapshot_skipped: AtomicU64,
    pub ai_topics: AiTopicCounters,
    /// Application frames refused after a close frame was queued on the session egress.
    pub egress_after_close_refused: AtomicU64,
    pub direct_single_reader: DirectSingleReaderCounters,
    pub wire_fanout: WireFanoutCounters,
    pub committed: AtomicU64,
    pub eligible: AtomicU64,
    pub enqueued: AtomicU64,
    pub egress: EgressCounters,
    pub transmitted: AtomicU64,
    /// Query accounting stays off the owner and socket counter lines.
    pub queries: std::sync::Arc<QueryCounters>,
}

/// Written together by topic owners, isolated from the socket write counters.
#[repr(align(128))]
#[derive(Debug, Default)]
pub struct WireFanoutCounters {
    pub prefixes: AtomicU64,
    pub changes: AtomicU64,
    pub reserved_frames: AtomicU64,
    pub fallback_frames: AtomicU64,
}

/// How session output reached the sockets, added up once per flush.
#[repr(align(128))]
#[derive(Debug, Default)]
pub struct EgressCounters {
    pub writes: AtomicU64,
    /// Writes the socket took only part of.
    pub short_writes: AtomicU64,
    /// Bytes copied into a session's buffer before the write.
    pub copied_bytes: AtomicU64,
    /// Bytes written from a body shared between sessions, without that copy.
    pub referenced_bytes: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct EgressSnapshot {
    pub writes: u64,
    pub short_writes: u64,
    pub copied_bytes: u64,
    pub referenced_bytes: u64,
}

impl EgressCounters {
    pub(crate) fn add(&self, stats: crate::ws_io::EgressStats) {
        for (counter, n) in [
            (&self.writes, stats.writes),
            (&self.short_writes, stats.short_writes),
            (&self.copied_bytes, stats.copied_bytes),
            (&self.referenced_bytes, stats.referenced_bytes),
        ] {
            if n > 0 {
                counter.fetch_add(n, Ordering::Relaxed);
            }
        }
    }

    pub fn snapshot(&self) -> EgressSnapshot {
        EgressSnapshot {
            writes: self.writes.load(Ordering::Relaxed),
            short_writes: self.short_writes.load(Ordering::Relaxed),
            copied_bytes: self.copied_bytes.load(Ordering::Relaxed),
            referenced_bytes: self.referenced_bytes.load(Ordering::Relaxed),
        }
    }
}

/// Background WAL fsync outcomes across every durable lane.
#[derive(Debug, Default)]
pub struct WalSyncCounters {
    pub background_syncs: AtomicU64,
    /// Syncs a writer ran itself: no flusher was keeping up, so a publisher paid for the
    /// fsync with its topic held.
    pub inline_syncs: AtomicU64,
    pub sync_retries: AtomicU64,
    pub sync_failures: AtomicU64,
    /// Lanes currently refusing publishes after a failed fsync.
    pub fenced_lanes: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WalSyncSnapshot {
    pub background_syncs: u64,
    pub inline_syncs: u64,
    pub sync_retries: u64,
    pub sync_failures: u64,
    pub fenced_lanes: u64,
}

impl WalSyncCounters {
    pub fn snapshot(&self) -> WalSyncSnapshot {
        WalSyncSnapshot {
            background_syncs: self.background_syncs.load(Ordering::Relaxed),
            inline_syncs: self.inline_syncs.load(Ordering::Relaxed),
            sync_retries: self.sync_retries.load(Ordering::Relaxed),
            sync_failures: self.sync_failures.load(Ordering::Relaxed),
            fenced_lanes: self.fenced_lanes.load(Ordering::Relaxed),
        }
    }
}

/// Live authentication and entitlement enforcement outcomes.
#[derive(Debug, Default)]
pub struct AuthCounters {
    /// Credential and entitlement changes applied (revocations and narrowing).
    pub revisions: AtomicU64,
    /// Sessions refused at `HELLO`.
    pub hello_denied: AtomicU64,
    pub publish_denied: AtomicU64,
    pub subscribe_denied: AtomicU64,
    /// Live subscriptions ended because their entitlement was revoked or narrowed.
    pub subscriptions_revoked: AtomicU64,
    /// Open sessions ended because their identity or credential was revoked.
    pub sessions_revoked: AtomicU64,
    /// Sessions closed for not sending `HELLO` in time.
    pub hello_timeouts: AtomicU64,
    /// Admin requests refused for a missing or wrong admin token.
    pub admin_denied: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuthSnapshot {
    pub revisions: u64,
    pub hello_denied: u64,
    pub publish_denied: u64,
    pub subscribe_denied: u64,
    pub subscriptions_revoked: u64,
    pub sessions_revoked: u64,
    pub hello_timeouts: u64,
    pub admin_denied: u64,
}

impl AuthCounters {
    pub fn snapshot(&self) -> AuthSnapshot {
        AuthSnapshot {
            revisions: self.revisions.load(Ordering::Relaxed),
            hello_denied: self.hello_denied.load(Ordering::Relaxed),
            publish_denied: self.publish_denied.load(Ordering::Relaxed),
            subscribe_denied: self.subscribe_denied.load(Ordering::Relaxed),
            subscriptions_revoked: self.subscriptions_revoked.load(Ordering::Relaxed),
            sessions_revoked: self.sessions_revoked.load(Ordering::Relaxed),
            hello_timeouts: self.hello_timeouts.load(Ordering::Relaxed),
            admin_denied: self.admin_denied.load(Ordering::Relaxed),
        }
    }
}

/// Slow-consumer policy outcomes across all subscriptions.
#[derive(Debug, Default)]
pub struct SlowClientCounters {
    /// Messages parked in a subscription backlog because its session queue was full.
    pub backlogged: AtomicU64,
    pub dropped_newest: AtomicU64,
    pub dropped_oldest: AtomicU64,
    /// Sessions ended under the `disconnect` policy.
    pub disconnects: AtomicU64,
    /// Held changes replaced by a newer change to the same key (`conflate` policy).
    pub coalesced: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SlowClientSnapshot {
    pub backlogged: u64,
    pub dropped_newest: u64,
    pub dropped_oldest: u64,
    pub disconnects: u64,
    pub coalesced: u64,
}

/// F17.3 D2.1 direct single-reader UPSERT wire fast path (per broker).
#[derive(Debug, Default)]
pub struct DirectSingleReaderCounters {
    pub attempts: AtomicU64,
    pub emitted: AtomicU64,
    pub fallback_disabled: AtomicU64,
    pub fallback_multi_subscriber: AtomicU64,
    pub fallback_non_eligible_shape: AtomicU64,
    pub fallback_not_caught_up_or_backlog: AtomicU64,
    pub fallback_queue_full: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectSingleReaderSnapshot {
    pub attempts: u64,
    pub emitted: u64,
    pub fallback: DirectSingleReaderFallbackSnapshot,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectSingleReaderFallbackSnapshot {
    pub disabled: u64,
    pub multi_subscriber: u64,
    pub non_eligible_shape: u64,
    pub not_caught_up_or_backlog: u64,
    pub queue_full: u64,
}

impl Default for DirectSingleReaderSnapshot {
    fn default() -> Self {
        DirectSingleReaderCounters::default().snapshot()
    }
}

impl DirectSingleReaderCounters {
    pub fn snapshot(&self) -> DirectSingleReaderSnapshot {
        DirectSingleReaderSnapshot {
            attempts: self.attempts.load(Ordering::Relaxed),
            emitted: self.emitted.load(Ordering::Relaxed),
            fallback: DirectSingleReaderFallbackSnapshot {
                disabled: self.fallback_disabled.load(Ordering::Relaxed),
                multi_subscriber: self.fallback_multi_subscriber.load(Ordering::Relaxed),
                non_eligible_shape: self.fallback_non_eligible_shape.load(Ordering::Relaxed),
                not_caught_up_or_backlog: self
                    .fallback_not_caught_up_or_backlog
                    .load(Ordering::Relaxed),
                queue_full: self.fallback_queue_full.load(Ordering::Relaxed),
            },
        }
    }
}

impl SlowClientCounters {
    pub fn snapshot(&self) -> SlowClientSnapshot {
        SlowClientSnapshot {
            backlogged: self.backlogged.load(Ordering::Relaxed),
            dropped_newest: self.dropped_newest.load(Ordering::Relaxed),
            dropped_oldest: self.dropped_oldest.load(Ordering::Relaxed),
            disconnects: self.disconnects.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
        }
    }
}

/// Read work is charged for every row examined, including rejected rows.
/// A scan flushes its local totals once, even if the session aborts it.
#[derive(Debug, Default)]
pub struct QueryCounters {
    pub scanned: AtomicU64,
    pub scan_bytes: AtomicU64,
    pub expired: AtomicU64,
    pub over_budget: AtomicU64,
    pub cursor_bytes: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct QuerySnapshot {
    pub scanned: u64,
    pub scan_bytes: u64,
    pub expired: u64,
    pub over_budget: u64,
    pub cursor_bytes: u64,
}

impl QueryCounters {
    pub fn snapshot(&self) -> QuerySnapshot {
        QuerySnapshot {
            scanned: self.scanned.load(Ordering::Relaxed),
            scan_bytes: self.scan_bytes.load(Ordering::Relaxed),
            expired: self.expired.load(Ordering::Relaxed),
            over_budget: self.over_budget.load(Ordering::Relaxed),
            cursor_bytes: self.cursor_bytes.load(Ordering::Relaxed),
        }
    }
}

impl Default for Counters {
    fn default() -> Self {
        Self {
            received: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            deduplicated: AtomicU64::new(0),
            committed: AtomicU64::new(0),
            eligible: AtomicU64::new(0),
            enqueued: AtomicU64::new(0),
            transmitted: AtomicU64::new(0),
            sdk_applied: AtomicU64::new(0),
            rendered: AtomicU64::new(0),
            expired: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            queues: QueueTelemetry::default(),
            slow_clients: SlowClientCounters::default(),
            snapshot_overruns: AtomicU64::new(0),
            auth: AuthCounters::default(),
            wal: WalSyncCounters::default(),
            checkpoints: AtomicU64::new(0),
            checkpoint_failures: AtomicU64::new(0),
            service_snapshot_skipped: AtomicU64::new(0),
            egress: EgressCounters::default(),
            ai_topics: AiTopicCounters::default(),
            egress_after_close_refused: AtomicU64::new(0),
            direct_single_reader: DirectSingleReaderCounters::default(),
            wire_fanout: WireFanoutCounters::default(),
            queries: Default::default(),
        }
    }
}

impl Counters {
    pub fn snapshot_with_recovery(
        &self,
        generation: &str,
        retention_floor: u64,
        recovery_status: &str,
    ) -> CounterSnapshot {
        CounterSnapshot {
            received: self.received.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            deduplicated: self.deduplicated.load(Ordering::Relaxed),
            committed: self.committed.load(Ordering::Relaxed),
            eligible: self.eligible.load(Ordering::Relaxed),
            enqueued: self.enqueued.load(Ordering::Relaxed),
            transmitted: self.transmitted.load(Ordering::Relaxed),
            sdk_applied: self.sdk_applied.load(Ordering::Relaxed),
            rendered: self.rendered.load(Ordering::Relaxed),
            expired: self.expired.load(Ordering::Relaxed),
            evicted: self.evicted.load(Ordering::Relaxed),
            instrumentation: InstrumentationSnapshot::capture(None, &self.queues),
            slow_clients: self.slow_clients.snapshot(),
            snapshot_overruns: self.snapshot_overruns.load(Ordering::Relaxed),
            queries: self.queries.snapshot(),
            auth: self.auth.snapshot(),
            wal: self.wal.snapshot(),
            checkpoints: self.checkpoints.load(Ordering::Relaxed),
            checkpoint_failures: self.checkpoint_failures.load(Ordering::Relaxed),
            egress: self.egress.snapshot(),
            ai_topics: self.ai_topics.snapshot(),
            egress_after_close_refused: self.egress_after_close_refused.load(Ordering::Relaxed),
            direct_single_reader: self.direct_single_reader.snapshot(),
            generation: generation.to_string(),
            retention_floor,
            recovery_status: recovery_status.to_string(),
            gauges: BrokerGauges::default(),
        }
    }

    pub fn snapshot_with_gauges(
        &self,
        generation: &str,
        retention_floor: u64,
        recovery_status: &str,
        gauges: BrokerGauges,
    ) -> CounterSnapshot {
        let mut snap = self.snapshot_with_recovery(generation, retention_floor, recovery_status);
        snap.gauges = gauges;
        snap
    }
}

#[derive(Debug, Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BrokerGauges {
    pub process_rss_bytes: u64,
    pub active_subscribers: u64,
    pub sow_row_count: u64,
    pub replication_lag_entries_max: u64,
    /// Worst-case age of data not yet fsynced across durable lanes (ms).
    pub wal_oldest_unsynced_ms_max: Option<u64>,
    /// Cached WAL footprint (refreshed off the engine lock).
    #[serde(default)]
    pub wal_segments: u64,
    #[serde(default)]
    pub wal_bytes: u64,
    #[serde(default)]
    pub wal_earliest_offset: Option<u64>,
    #[serde(default)]
    pub disk_stats_sample_age_ms: u64,
    #[serde(default)]
    pub replica_quorum_fenced: u64,
    /// Head minus acknowledged offset, worst replica stream.
    #[serde(default)]
    pub replica_lag_entries: u64,
    /// Unacknowledged bytes, worst replica stream.
    #[serde(default)]
    pub replica_lag_bytes: u64,
    /// Time since the last acknowledgement, worst replica stream.
    #[serde(default)]
    pub replica_last_ack_age_ms: u64,
    #[serde(default)]
    pub replicas_stalled: u64,
    /// Leader epoch the replica rows were read under.
    #[serde(default)]
    pub replication_epoch: u64,
    /// One row per `(replica connection, topic, stream)` with its identity, epoch, lag,
    /// acknowledgement level and age.
    #[serde(default)]
    pub replicas: Vec<crate::replica_lag::ReplicaLagRow>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CounterSnapshot {
    pub received: u64,
    pub rejected: u64,
    pub deduplicated: u64,
    pub committed: u64,
    pub eligible: u64,
    pub enqueued: u64,
    pub transmitted: u64,
    pub sdk_applied: u64,
    pub rendered: u64,
    pub expired: u64,
    pub evicted: u64,
    pub instrumentation: InstrumentationSnapshot,
    pub slow_clients: SlowClientSnapshot,
    pub snapshot_overruns: u64,
    pub queries: QuerySnapshot,
    pub auth: AuthSnapshot,
    pub wal: WalSyncSnapshot,
    pub checkpoints: u64,
    pub checkpoint_failures: u64,
    pub egress: EgressSnapshot,
    #[serde(default)]
    pub ai_topics: volts_agent::AiTopicMetricsSnapshot,
    #[serde(default)]
    pub egress_after_close_refused: u64,
    #[serde(default)]
    pub direct_single_reader: DirectSingleReaderSnapshot,
    pub generation: String,
    pub retention_floor: u64,
    pub recovery_status: String,
    #[serde(default)]
    pub gauges: BrokerGauges,
}

pub fn process_rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|kb| kb.parse::<u64>().ok())
        })
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

#[test]
fn ingress_commit_and_egress_counters_are_on_separate_lines() {
    use std::mem::offset_of;
    let ingress = offset_of!(Counters, received) / 128;
    let owner = offset_of!(Counters, committed) / 128;
    let socket = offset_of!(Counters, transmitted) / 128;
    assert_ne!(ingress, owner);
    assert_ne!(ingress, socket);
    assert_ne!(owner, socket);
    assert_eq!(owner, offset_of!(Counters, enqueued) / 128);
    assert_eq!(owner, offset_of!(Counters, eligible) / 128);
    assert_eq!(offset_of!(Counters, committed) % 128, 0);
    assert_ne!(
        offset_of!(Counters, queries) / 128,
        offset_of!(Counters, committed) / 128
    );
}
