//! Wave 7 admin payloads: Backend Monitor and copilot read-model snapshots.

use serde_json::{json, Value};
use volts_agent::{
    build_backend_monitor_payload, build_copilot_read_model, infer_agent_role, lane_for_topic,
    subscription_probe, AgentPublishRateProbe, CopilotReadModelInput, CopilotSowRow, QosLane,
    SowTopicProbe,
};

use crate::engine::Engine;
use crate::topic_registry::TopicRegistry;

pub async fn collect_backend_monitor(
    topics: &TopicRegistry,
    generation: &str,
    generated_at_ms: u64,
) -> Value {
    let names = topics.list_topics().await;
    let engines = topics.all_engines().await;

    let mut sow_cardinality = Vec::new();
    let mut subscriptions = Vec::new();
    let mut rate_rows = Vec::new();

    for eng in engines {
        let guard = eng.read().await;
        let stats = guard.memory_stats();
        let topic = stats
            .get("topic")
            .and_then(|v| v.as_str())
            .unwrap_or(&guard.topic_name)
            .to_string();
        let record_count = stats
            .get("sowRecords")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let lag = stats
            .get("subscriptions")
            .and_then(|v| v.as_array())
            .map(|subs| {
                subs.iter()
                    .filter_map(|s| s.get("queueDepth").and_then(|d| d.as_u64()))
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0);
        sow_cardinality.push(volts_agent::TopicSowCardinality {
            topic: topic.clone(),
            record_count,
            qos_lane: lane_for_topic(&topic),
            consumer_lag_records: lag,
        });
        if let Some(subs) = stats.get("subscriptions").and_then(|v| v.as_array()) {
            for sub in subs {
                let sid = sub.get("sid").and_then(|v| v.as_str()).unwrap_or("unknown");
                let filter = sub.get("filter").and_then(|v| v.as_str()).unwrap_or("");
                let agent_id = infer_agent_id_from_filter(filter, sid);
                subscriptions.push(subscription_probe(&agent_id, &topic, true));
                let delivered = sub.get("delivered").and_then(|v| v.as_u64()).unwrap_or(0);
                rate_rows.push(AgentPublishRateProbe {
                    agent_id,
                    topic: topic.clone(),
                    messages_per_minute: delivered as f64,
                    bytes_per_minute: sub
                        .get("slowClient")
                        .and_then(|s| s.get("heldBytes"))
                        .and_then(|b| b.as_u64())
                        .unwrap_or(0) as f64,
                });
            }
        }
    }

    let lane_lag: Vec<(QosLane, u64)> = [
        QosLane::Critical,
        QosLane::Interactive,
        QosLane::Standard,
        QosLane::Background,
    ]
    .into_iter()
    .map(|lane| {
        let max_lag = sow_cardinality
            .iter()
            .filter(|t| t.qos_lane == lane)
            .map(|t| t.consumer_lag_records)
            .max()
            .unwrap_or(0);
        (lane, max_lag)
    })
    .collect();

    let payload = build_backend_monitor_payload(
        generated_at_ms,
        generation,
        &subscriptions,
        &rate_rows,
        &sow_cardinality,
        &lane_lag,
    );
    let mut v = serde_json::to_value(payload).unwrap_or(json!({}));
    if let Value::Object(ref mut map) = v {
        map.insert("topicNames".into(), json!(names));
    }
    v
}

pub async fn collect_copilot_snapshot(
    topics: &TopicRegistry,
    generation: &str,
    generated_at_ms: u64,
) -> Value {
    let engines = topics.all_engines().await;
    let mut probes = Vec::new();
    let mut rows = Vec::new();

    for eng in engines {
        let guard = eng.read().await;
        let topic = guard.topic_name.clone();
        if !topic.starts_with("agent.") && topic != "desk.state" && !topic.starts_with("td.") {
            continue;
        }
        let stats = guard.memory_stats();
        probes.push(SowTopicProbe {
            topic: topic.clone(),
            kind: if topic.starts_with("agent.") {
                "agent".into()
            } else {
                "desk".into()
            },
            record_count: stats
                .get("sowRecords")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            committed_offset: stats
                .get("committedOffset")
                .and_then(|v| v.as_u64())
                .unwrap_or(0),
            consumer_lag_records: 0,
            staleness_ms: 0,
            active_subscriptions: stats
                .get("subscriptionCount")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32,
        });
        append_copilot_rows(&guard, &topic, generated_at_ms, &mut rows);
    }

    let model = build_copilot_read_model(CopilotReadModelInput {
        generated_at_ms,
        broker_generation: generation,
        sow_rows: &rows,
        advisories: &[],
        activity: &[],
        topic_probes: &probes,
        max_highlights: 32,
        max_activity: 16,
    });
    serde_json::to_value(model).unwrap_or(json!({}))
}

fn append_copilot_rows(
    guard: &Engine,
    topic: &str,
    generated_at_ms: u64,
    rows: &mut Vec<CopilotSowRow>,
) {
    for row in guard.state.visible_rows(&volts_model::Filter::match_all()) {
        let payload_json = serde_json::to_string(&row).unwrap_or_else(|_| "{}".into());
        rows.push(CopilotSowRow {
            topic: topic.to_string(),
            sow_key: row.key.clone(),
            emitted_at_ms: generated_at_ms,
            agent_id: None,
            agent_role: Some(infer_agent_role("analytics")),
            symbol: None,
            severity: None,
            payload_json,
        });
    }
}

fn infer_agent_id_from_filter(filter_source: &str, sid: &str) -> String {
    if filter_source.contains("risk") {
        "risk-agent".into()
    } else if filter_source.contains("algo") {
        "algo-agent".into()
    } else if !sid.is_empty() && sid != "unknown" {
        sid.to_string()
    } else {
        "fleet-analytics".into()
    }
}
