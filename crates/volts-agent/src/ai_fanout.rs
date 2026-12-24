//! Bounded, non-blocking fan-out policy for AI telemetry topics.

use serde::{Deserialize, Serialize};

use crate::live_ai_topics::is_ai_telemetry_topic;

/// Distinct SOW keys an AI telemetry subscription may hold behind a full queue before disconnect.
pub const DEFAULT_AI_TELEMETRY_CONFLATE_KEYS: usize = 4_096;

/// Slow-consumer action names aligned with broker `slowClient` JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AiSlowAction {
    DropNewest,
    DropOldest,
    Disconnect,
    Conflate,
}

/// Portable slow-consumer policy for AI lanes (mapped into broker `SlowClientPolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AiSlowClientPolicy {
    pub action: AiSlowAction,
    pub backlog: usize,
}

impl AiSlowClientPolicy {
    pub fn new(action: AiSlowAction, backlog: usize) -> Self {
        Self { action, backlog }
    }
}

/// Lane classification for publish-side scheduling (AI telemetry never shares critical queues).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AiFanoutLane {
    /// Orders, executions, control — never delayed by AI work.
    CoreTrading,
    /// Quotes: latest-by-key coalesce.
    MarketQuotes,
    /// Agent projections: conflate + bounded keys; drops allowed.
    AiTelemetry,
    /// Other keyed SOW.
    Default,
}

pub fn classify_fanout_lane(topic: &str) -> AiFanoutLane {
    if matches!(
        topic,
        "td.control" | "td.control_ack" | "td.orders" | "td.executions" | "orders" | "risk"
    ) {
        AiFanoutLane::CoreTrading
    } else if topic == "td.quotes" {
        AiFanoutLane::MarketQuotes
    } else if is_ai_telemetry_topic(topic) {
        AiFanoutLane::AiTelemetry
    } else {
        AiFanoutLane::Default
    }
}

/// Default slow-consumer policy for AI telemetry: conflate by key, never stall publishers.
pub fn default_ai_telemetry_slow_policy() -> AiSlowClientPolicy {
    AiSlowClientPolicy::new(AiSlowAction::Conflate, DEFAULT_AI_TELEMETRY_CONFLATE_KEYS)
}

/// Apply lane defaults when the subscriber did not override `slowClient`.
pub fn slow_policy_for_topic(topic: &str, use_defaults_when_unset: bool) -> AiSlowClientPolicy {
    if use_defaults_when_unset && is_ai_telemetry_topic(topic) {
        default_ai_telemetry_slow_policy()
    } else {
        AiSlowClientPolicy::new(AiSlowAction::DropNewest, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ai_lane_never_core() {
        assert_eq!(
            classify_fanout_lane("agent.copilot.response"),
            AiFanoutLane::AiTelemetry
        );
        assert_eq!(classify_fanout_lane("td.orders"), AiFanoutLane::CoreTrading);
    }
}
