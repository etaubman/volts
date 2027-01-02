//! `/metrics` snapshot assembly (lock-order safe).

use std::sync::Arc;

use std::sync::atomic::Ordering;

use crate::disk_stats_cache::DiskStatsCache;
use crate::metrics::{BrokerGauges, CounterSnapshot};
use crate::server::AppState;

/// Block after the default-engine snapshot until [`metrics_scrape_loop_barrier`] releases
/// (see `tests/metrics_lock_order.rs`).
#[doc(hidden)]
pub static METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

static METRICS_SCRAPE_LOOP_BARRIER: std::sync::OnceLock<tokio::sync::Barrier> =
    std::sync::OnceLock::new();

#[doc(hidden)]
pub fn metrics_scrape_loop_barrier() -> &'static tokio::sync::Barrier {
    METRICS_SCRAPE_LOOP_BARRIER.get_or_init(|| tokio::sync::Barrier::new(2))
}

pub async fn collect_counter_snapshot(state: &AppState) -> CounterSnapshot {
    let (generation, retention_floor, recovery) = {
        let eng = state.engine.read().await;
        let recovery = if eng.volatile_log.retention_floor() > 0 {
            "catch_up"
        } else {
            "live"
        };
        (
            eng.generation.clone(),
            eng.volatile_log.retention_floor(),
            recovery.to_string(),
        )
    };
    if METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP.load(Ordering::SeqCst) {
        metrics_scrape_loop_barrier().wait().await;
    }
    // One engine at a time and nothing else held: a topic that is slow to lock delays this
    // scrape, never another topic's writer.
    let mut active_subscribers = 0u64;
    let mut sow_rows = 0u64;
    let mut lanes = Vec::new();
    let engines = state.topics.all_engines().await;
    static RECONCILE_TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tick = RECONCILE_TICK.fetch_add(1, Ordering::Relaxed);
    let reconcile = tick.is_multiple_of(30);
    for e in &engines {
        let g = e.read().await;
        if reconcile {
            g.reconcile_live_subscription_count();
        }
        active_subscribers += g.active_subscription_count() as u64;
        sow_rows += g.sow_len() as u64;
        lanes.extend(g.durable_lane().cloned());
    }
    // The partition lock is held across inline fsyncs.
    let wal_oldest_unsynced_ms_max = tokio::task::spawn_blocking(move || {
        lanes
            .iter()
            .filter_map(|lane| lane.wal_sync_stats().oldest_unsynced_ms)
            .max()
    })
    .await
    .unwrap_or(None);
    let disk = state.disk_stats.snapshot();
    let lag = state.replication.replica_lag();
    let gauges = BrokerGauges {
        process_rss_bytes: crate::metrics::process_rss_bytes(),
        active_subscribers,
        sow_row_count: sow_rows,
        replication_lag_entries_max: state
            .replication
            .lag_entries_max()
            .max(lag.replica_lag_entries_max),
        replica_lag_entries: lag.replica_lag_entries_max,
        replica_lag_bytes: lag.replica_lag_bytes_max,
        replica_last_ack_age_ms: lag.replica_last_ack_age_ms_max,
        replicas_stalled: lag.replicas_stalled,
        replication_epoch: state.replication.epoch(),
        replicas: lag.rows,
        wal_oldest_unsynced_ms_max,
        wal_segments: disk.wal_segments,
        wal_bytes: disk.wal_bytes,
        wal_earliest_offset: disk.wal_earliest_offset,
        disk_stats_sample_age_ms: disk.sample_age_ms,
        replica_quorum_fenced: state
            .replication
            .replica_quorum_fenced
            .load(std::sync::atomic::Ordering::Relaxed),
    };
    state
        .counters
        .snapshot_with_gauges(&generation, retention_floor, &recovery, gauges)
}

pub fn spawn_disk_stats_refresher(
    cache: Arc<DiskStatsCache>,
    topics: Arc<crate::topic_registry::TopicRegistry>,
) {
    let topics = Arc::downgrade(&topics);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let Some(topics) = topics.upgrade() else {
                return;
            };
            let engines = topics.all_engines().await;
            cache.refresh_from_engines(&engines).await;
        }
    });
}
