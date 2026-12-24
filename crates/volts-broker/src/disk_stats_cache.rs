//! Cached WAL disk statistics for `/metrics` scrapes (refreshed without holding engine locks).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::RwLock;
use volts_storage::journal::{wal_stats, WalStats};

use crate::engine::SharedEngine;

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskStatsSnapshot {
    pub wal_segments: u64,
    pub wal_bytes: u64,
    pub wal_earliest_offset: Option<u64>,
    /// Milliseconds since [`DiskStatsCache::snapshot`] was last refreshed.
    pub sample_age_ms: u64,
}

#[derive(Default)]
pub struct DiskStatsCache {
    inner: RwLock<DiskStatsSnapshot>,
    refreshed_at: RwLock<Option<Instant>>,
    refreshes: AtomicU64,
}

impl DiskStatsCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn snapshot(&self) -> DiskStatsSnapshot {
        let mut snap = self.inner.read().clone();
        snap.sample_age_ms = self
            .refreshed_at
            .read()
            .map(|t| t.elapsed().as_millis() as u64)
            .unwrap_or(u64::MAX);
        snap
    }

    /// Walk `engines` under brief read guards, then read each partition directory off the lock.
    pub async fn refresh_from_engines(&self, engines: &[SharedEngine]) {
        let mut dirs: Vec<PathBuf> = Vec::new();
        for eng_arc in engines {
            let guard = eng_arc.read().await;
            if let Some(lane) = guard.durable_lane() {
                dirs.push(lane.partition_dir.clone());
            }
        }
        let read = move || dirs.iter().map(|dir| wal_stats(dir)).collect::<Vec<_>>();
        let Ok(stats) = tokio::task::spawn_blocking(read).await else {
            return;
        };
        let mut merged = WalStats::default();
        for wal in stats {
            merged.segments += wal.segments;
            merged.bytes += wal.bytes;
            merged.earliest_offset = match (merged.earliest_offset, wal.earliest_offset) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (None, b) => b,
                (a, None) => a,
            };
        }
        let snap = DiskStatsSnapshot {
            wal_segments: merged.segments as u64,
            wal_bytes: merged.bytes,
            wal_earliest_offset: merged.earliest_offset,
            sample_age_ms: 0,
        };
        *self.inner.write() = snap;
        *self.refreshed_at.write() = Some(Instant::now());
        self.refreshes.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub fn refresh_count(&self) -> u64 {
        self.refreshes.load(Ordering::Relaxed)
    }
}
