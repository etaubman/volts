//! Health and throughput counters for AI topic wiring (lock-free, publish-path safe).

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct AiTopicCounters {
    pub publishes: AtomicU64,
    pub bytes_published: AtomicU64,
    pub subscribers_active: AtomicU64,
    pub subscriber_lag_records_max: AtomicU64,
    pub dropped_slow_consumer_frames: AtomicU64,
    pub sow_row_count: AtomicU64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiTopicMetricsSnapshot {
    pub publishes: u64,
    pub bytes_published: u64,
    pub subscribers_active: u64,
    pub subscriber_lag_records_max: u64,
    pub dropped_slow_consumer_frames: u64,
    pub sow_row_count: u64,
}

impl AiTopicCounters {
    pub fn record_publish(&self, payload_bytes: u64, sow_rows: u64) {
        self.publishes.fetch_add(1, Ordering::Relaxed);
        self.bytes_published
            .fetch_add(payload_bytes, Ordering::Relaxed);
        self.sow_row_count.store(sow_rows, Ordering::Relaxed);
    }

    pub fn record_subscriber_lag(&self, lag_records: u64) {
        self.subscriber_lag_records_max
            .fetch_max(lag_records, Ordering::Relaxed);
    }

    pub fn record_slow_drop(&self, frames: u64) {
        self.dropped_slow_consumer_frames
            .fetch_add(frames, Ordering::Relaxed);
    }

    pub fn set_active_subscribers(&self, n: u64) {
        self.subscribers_active.store(n, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> AiTopicMetricsSnapshot {
        AiTopicMetricsSnapshot {
            publishes: self.publishes.load(Ordering::Relaxed),
            bytes_published: self.bytes_published.load(Ordering::Relaxed),
            subscribers_active: self.subscribers_active.load(Ordering::Relaxed),
            subscriber_lag_records_max: self.subscriber_lag_records_max.load(Ordering::Relaxed),
            dropped_slow_consumer_frames: self.dropped_slow_consumer_frames.load(Ordering::Relaxed),
            sow_row_count: self.sow_row_count.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate() {
        let c = AiTopicCounters::default();
        c.record_publish(100, 3);
        c.record_slow_drop(1);
        let snap = c.snapshot();
        assert_eq!(snap.publishes, 1);
        assert_eq!(snap.dropped_slow_consumer_frames, 1);
        assert_eq!(snap.sow_row_count, 3);
    }
}
