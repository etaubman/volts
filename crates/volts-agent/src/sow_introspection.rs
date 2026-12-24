//! Read-only SOW introspection snapshot sized for LLM context windows.

use serde::{Deserialize, Serialize};

/// Per-topic probe gathered by an admin/metrics collector (off the hot path).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowTopicProbe {
    pub topic: String,
    pub kind: String,
    pub record_count: u64,
    pub committed_offset: u64,
    /// Estimated lag between newest publish and slowest active consumer (records).
    pub consumer_lag_records: u64,
    /// Age of newest record in milliseconds; `u64::MAX` when unknown.
    pub staleness_ms: u64,
    pub active_subscriptions: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuerySnapshotOptions {
    pub max_topics: usize,
    pub max_json_bytes: usize,
}

impl Default for QuerySnapshotOptions {
    fn default() -> Self {
        Self {
            max_topics: 64,
            max_json_bytes: 32_768,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowQuerySnapshot {
    pub generated_at_ms: u64,
    pub broker_generation: String,
    pub topic_count: usize,
    pub topics: Vec<SowTopicSummary>,
    pub aggregate_lag_records: u64,
    pub worst_staleness_ms: u64,
    pub truncated: bool,
    pub approx_json_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowTopicSummary {
    pub topic: String,
    pub kind: String,
    pub record_count: u64,
    pub consumer_lag_records: u64,
    pub staleness_ms: u64,
    pub active_subscriptions: u32,
    pub health: TopicHealthHint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicHealthHint {
    Healthy,
    Stale,
    Lagging,
    Critical,
}

/// Build a bounded JSON-friendly snapshot from live probes.
pub fn build_query_snapshot(
    generated_at_ms: u64,
    broker_generation: &str,
    probes: &[SowTopicProbe],
    options: QuerySnapshotOptions,
) -> SowQuerySnapshot {
    let mut sorted: Vec<_> = probes.to_vec();
    sorted.sort_by(|a, b| {
        b.consumer_lag_records
            .cmp(&a.consumer_lag_records)
            .then_with(|| b.staleness_ms.cmp(&a.staleness_ms))
    });

    let truncated = sorted.len() > options.max_topics;
    sorted.truncate(options.max_topics);

    let mut aggregate_lag = 0u64;
    let mut worst_staleness = 0u64;
    let topics: Vec<SowTopicSummary> = sorted
        .into_iter()
        .map(|p| {
            aggregate_lag = aggregate_lag.saturating_add(p.consumer_lag_records);
            worst_staleness = worst_staleness.max(p.staleness_ms);
            SowTopicSummary {
                topic: p.topic,
                kind: p.kind,
                record_count: p.record_count,
                consumer_lag_records: p.consumer_lag_records,
                staleness_ms: p.staleness_ms,
                active_subscriptions: p.active_subscriptions,
                health: classify_topic_health(p.consumer_lag_records, p.staleness_ms),
            }
        })
        .collect();

    let mut snapshot = SowQuerySnapshot {
        generated_at_ms,
        broker_generation: broker_generation.to_string(),
        topic_count: probes.len(),
        topics,
        aggregate_lag_records: aggregate_lag,
        worst_staleness_ms: worst_staleness,
        truncated,
        approx_json_bytes: 0,
    };

    shrink_to_byte_budget(&mut snapshot, options.max_json_bytes);
    snapshot
}

fn classify_topic_health(lag: u64, staleness_ms: u64) -> TopicHealthHint {
    if lag > 10_000 || staleness_ms > 120_000 {
        TopicHealthHint::Critical
    } else if lag > 2_000 || staleness_ms > 30_000 {
        TopicHealthHint::Lagging
    } else if staleness_ms > 5_000 {
        TopicHealthHint::Stale
    } else {
        TopicHealthHint::Healthy
    }
}

fn shrink_to_byte_budget(snapshot: &mut SowQuerySnapshot, max_bytes: usize) {
    loop {
        let json = serde_json::to_string(snapshot).unwrap_or_default();
        snapshot.approx_json_bytes = json.len();
        if snapshot.approx_json_bytes <= max_bytes || snapshot.topics.is_empty() {
            break;
        }
        snapshot.topics.pop();
        snapshot.truncated = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_respects_topic_cap() {
        let probes: Vec<_> = (0..100)
            .map(|i| SowTopicProbe {
                topic: format!("t{i}"),
                kind: "state".into(),
                record_count: i,
                committed_offset: i,
                consumer_lag_records: i,
                staleness_ms: 0,
                active_subscriptions: 1,
            })
            .collect();
        let snap = build_query_snapshot(
            1,
            "g1",
            &probes,
            QuerySnapshotOptions {
                max_topics: 10,
                max_json_bytes: 1_000_000,
            },
        );
        assert!(snap.truncated);
        assert_eq!(snap.topics.len(), 10);
    }
}
