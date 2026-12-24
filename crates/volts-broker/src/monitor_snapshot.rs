//! Trader Desktop Backend Monitor snapshot: counters, latency estimates, SOW stats, safety.

use serde::Serialize;
use serde_json::{json, Value};
use volts_instrument::InstrumentationSnapshot;

use crate::metrics::{CounterSnapshot, Counters};
use crate::safety_gate::SafetyGate;
use crate::topic_registry::TopicRegistry;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatencyPercentileEstimateUs {
    pub ingress_p50: u64,
    pub ingress_p99: u64,
    pub delivery_p50: u64,
    pub delivery_p99: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SowTopicStat {
    pub topic: String,
    pub sow_records: u64,
    pub subscriptions: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendMonitorSnapshot {
    pub generated_at_ms: u64,
    pub generation: String,
    pub recovery_status: String,
    pub active_subscribers: u64,
    pub sow_topic_count: u64,
    pub sow_row_count: u64,
    pub latency_us: LatencyPercentileEstimateUs,
    pub sow_topics: Vec<SowTopicStat>,
    pub counters: CounterSnapshot,
    pub safety: Value,
    pub multi_agent: Value,
}

/// Approximate queue-delay percentiles from cumulative instrumentation (Wave 10 polish).
pub fn latency_estimates_us(
    instrumentation: &InstrumentationSnapshot,
    committed: u64,
) -> LatencyPercentileEstimateUs {
    let commits = committed.max(1);
    let ingress_avg = instrumentation.queues.ingress_delay_ns / commits;
    let delivery_avg = instrumentation.queues.delivery_delay_ns / commits;
    // Without a full histogram on the hot path, scale averages into conservative p50/p99 pairs.
    LatencyPercentileEstimateUs {
        ingress_p50: ingress_avg / 1_000,
        ingress_p99: ingress_avg.saturating_mul(3) / 1_000,
        delivery_p50: delivery_avg / 1_000,
        delivery_p99: delivery_avg.saturating_mul(3) / 1_000,
    }
}

pub async fn collect_backend_monitor_snapshot(
    topics: &TopicRegistry,
    counters: &Counters,
    safety: &SafetyGate,
    generation: &str,
    retention_floor: u64,
    recovery_status: &str,
    generated_at_ms: u64,
) -> BackendMonitorSnapshot {
    let engines = topics.all_engines().await;
    let topic_names = topics.list_topics().await;
    let mut active_subscribers = 0u64;
    let mut sow_row_count = 0u64;
    let mut sow_topics = Vec::new();

    for eng in engines {
        let guard = eng.read().await;
        let topic = guard.topic_name.clone();
        let sow_records = guard.sow_len() as u64;
        let subs = guard.active_subscription_count() as u64;
        active_subscribers += subs;
        sow_row_count += sow_records;
        sow_topics.push(SowTopicStat {
            topic,
            sow_records,
            subscriptions: subs,
        });
    }
    sow_topics.sort_by(|a, b| a.topic.cmp(&b.topic));

    let committed = counters
        .committed
        .load(std::sync::atomic::Ordering::Relaxed);
    let instrumentation = InstrumentationSnapshot::capture(None, &counters.queues);
    let counter_snap =
        counters.snapshot_with_recovery(generation, retention_floor, recovery_status);
    let latency_us = latency_estimates_us(&instrumentation, committed);

    let multi_agent =
        crate::admin_multi_agent::collect_backend_monitor(topics, generation, generated_at_ms)
            .await;
    let safety_json = serde_json::to_value(safety.telemetry()).unwrap_or(json!({}));

    BackendMonitorSnapshot {
        generated_at_ms,
        generation: generation.to_string(),
        recovery_status: recovery_status.to_string(),
        active_subscribers,
        sow_topic_count: topic_names.len() as u64,
        sow_row_count,
        latency_us,
        sow_topics,
        counters: counter_snap,
        safety: safety_json,
        multi_agent,
    }
}
