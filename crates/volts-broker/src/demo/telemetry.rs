//! Structured demo-mode telemetry for Backend Monitor (no verbose debug spam).

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{json, Value};

use crate::metrics::Counters;
use crate::topic_registry::TopicRegistry;

#[derive(Debug, Default)]
pub struct DemoTelemetry {
    last_sample_ms: std::sync::atomic::AtomicU64,
    last_committed: std::sync::atomic::AtomicU64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct DemoTelemetrySnapshot {
    pub topic_rates: BTreeMap<String, f64>,
    pub sow_keys: BTreeMap<String, u64>,
    pub dropped_frames: u64,
    pub p99_fanout_us: u64,
    pub committed_total: u64,
}

impl DemoTelemetry {
    pub async fn record_seed(&self, topics: &TopicRegistry, counters: &Counters, _ai_rows: u64) {
        self.last_committed.store(
            counters
                .committed
                .load(std::sync::atomic::Ordering::Relaxed),
            std::sync::atomic::Ordering::Relaxed,
        );
        let engines = topics.all_engines().await;
        let mut keys = 0u64;
        for eng in engines {
            let g = eng.read().await;
            keys += g.sow_len() as u64;
        }
        let _ = keys;
        self.last_sample_ms.store(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub async fn snapshot(&self, topics: &TopicRegistry, counters: &Counters) -> Value {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(1);
        let prev_ms = self
            .last_sample_ms
            .swap(now_ms, std::sync::atomic::Ordering::Relaxed)
            .max(1);
        let elapsed = ((now_ms - prev_ms).max(1) as f64) / 1000.0;

        let committed = counters
            .committed
            .load(std::sync::atomic::Ordering::Relaxed);
        let prev = self
            .last_committed
            .swap(committed, std::sync::atomic::Ordering::Relaxed);
        let commit_delta = committed.saturating_sub(prev);

        let transmitted = counters
            .transmitted
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(1);
        let delivery_delay_ns = counters
            .queues
            .delivery_delay_ns
            .load(std::sync::atomic::Ordering::Relaxed);
        let p99_fanout_us = delivery_delay_ns / transmitted / 1_000;

        let dropped = counters
            .slow_clients
            .dropped_newest
            .load(std::sync::atomic::Ordering::Relaxed)
            + counters
                .slow_clients
                .dropped_oldest
                .load(std::sync::atomic::Ordering::Relaxed);

        let names = topics.list_topics().await;
        let mut sow_keys = BTreeMap::new();
        let mut topic_rates = BTreeMap::new();
        for name in &names {
            let Some(eng) = topics.existing(Some(name)) else {
                continue;
            };
            let len = eng.read().await.sow_len() as u64;
            sow_keys.insert(name.clone(), len);
            topic_rates.insert(name.clone(), (len as f64) / elapsed.max(1e-3));
        }
        if commit_delta > 0 {
            let per = commit_delta as f64 / elapsed;
            topic_rates.insert("_ingest".into(), per);
        }

        let body = DemoTelemetrySnapshot {
            topic_rates,
            sow_keys,
            dropped_frames: dropped,
            p99_fanout_us,
            committed_total: committed,
        };
        json!({ "demo_telemetry": body })
    }
}
