//! Deterministic offline replay hooks for AI topics (no external LLM required).

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::live_ai_topics::wave6;
use crate::provenance::AiProvenance;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfflineReplayConfig {
    pub seed: u64,
    pub agent_id: String,
    pub base_correlation: String,
    /// Wall-time step between synthetic events (ms).
    pub step_ms: u64,
}

impl Default for OfflineReplayConfig {
    fn default() -> Self {
        Self {
            seed: 42,
            agent_id: "demo-fleet".into(),
            base_correlation: "offline-replay".into(),
            step_ms: 250,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayEvent {
    pub topic: String,
    pub sow_key: String,
    pub payload_json: String,
    pub wall_ms: u64,
}

/// Generate a repeatable sequence of fleet-compatible AI events for demo stacks.
pub fn generate_offline_replay(config: &OfflineReplayConfig, count: usize) -> Vec<ReplayEvent> {
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let wall_ms = (i as u64).saturating_mul(config.step_ms);
        let topic = cycle_topic(i);
        let sow_key = format!("agent:replay:{}:{i}", config.agent_id);
        let correlation_id = format!("{}-{i}", config.base_correlation);
        let seq = i as u64 + 1;
        let payload = fleet_envelope(
            topic,
            seq,
            wall_ms,
            &config.agent_id,
            &correlation_id,
            i,
            config.seed,
        );
        out.push(ReplayEvent {
            topic: topic.to_string(),
            sow_key,
            payload_json: payload,
            wall_ms,
        });
    }
    out
}

fn cycle_topic(i: usize) -> &'static str {
    const TOPICS: &[&str] = &[
        wave6::ADVISORY,
        wave6::ALERT_TRIAGE,
        wave6::COPILOT_QUERY,
        wave6::COPILOT_RESPONSE,
        wave6::SAFETY_TELEMETRY,
    ];
    TOPICS[i % TOPICS.len()]
}

fn fleet_envelope(
    topic: &str,
    seq: u64,
    wall_ms: u64,
    agent_id: &str,
    correlation_id: &str,
    index: usize,
    seed: u64,
) -> String {
    let provenance = AiProvenance {
        agent_id: agent_id.to_string(),
        correlation_id: correlation_id.to_string(),
        request_id: Some(format!("req-{index}")),
        emitted_at_ms: wall_ms,
        publisher_instance: Some("volts-offline-replay".into()),
    };
    let data = json!({
        "synthetic": true,
        "seed": seed,
        "index": index,
        "headline": format!("offline replay {topic} #{index}"),
        "provenance": provenance,
    });
    let body = json!({
        "topic": topic,
        "seq": seq,
        "kind": "sow",
        "emitted_at_ms": wall_ms as i64,
        "data": data,
    });
    body.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_is_deterministic() {
        let cfg = OfflineReplayConfig::default();
        let a = generate_offline_replay(&cfg, 5);
        let b = generate_offline_replay(&cfg, 5);
        assert_eq!(a, b);
        assert_eq!(a[0].topic, wave6::ADVISORY);
    }
}
