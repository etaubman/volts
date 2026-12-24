//! Priority / QoS lanes for multi-agent traffic (Wave 7).
//!
//! These helpers order candidate topics and supply lag budgets. The
//! scheduler chooses when to serve each lane and how to prevent starvation.

use serde::{Deserialize, Serialize};

/// Delivery precedence band (lower numeric value = higher wire priority).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QosLane {
    Critical = 0,
    Interactive = 1,
    Standard = 2,
    Background = 3,
}

impl QosLane {
    /// Whether lane `self` may preempt deliveries on `other` when the broker is backlogged.
    pub fn preempts(self, other: Self) -> bool {
        self < other
    }
}

/// Lag budget in milliseconds before a lane is considered violated (operator SLO).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LaneLagBudget {
    pub lane: QosLane,
    pub max_lag_ms: u64,
}

impl LaneLagBudget {
    pub const fn defaults() -> &'static [Self] {
        &[
            Self {
                lane: QosLane::Critical,
                max_lag_ms: 250,
            },
            Self {
                lane: QosLane::Interactive,
                max_lag_ms: 1_000,
            },
            Self {
                lane: QosLane::Standard,
                max_lag_ms: 5_000,
            },
            Self {
                lane: QosLane::Background,
                max_lag_ms: 60_000,
            },
        ]
    }
}

/// Classify a Volts topic into a QoS lane (deterministic).
pub fn lane_for_topic(topic: &str) -> QosLane {
    if topic.starts_with("td.") {
        return QosLane::Critical;
    }
    match topic {
        "agent.alerts" | "agent.handoffs" | "agent.activity" => QosLane::Critical,
        "agent.proposals" | "agent.decisions" | "agent.coordination" => QosLane::Interactive,
        "agent.audit" | "agent.timeline" | "desk.state" => QosLane::Standard,
        "agent.heartbeat" | "agent.roi" | "agent.debates" => QosLane::Background,
        t if t.starts_with("agent.") => QosLane::Interactive,
        _ => QosLane::Standard,
    }
}

/// Order topics for multi-agent dequeue: critical first, stable tie-break on name.
pub fn sort_topics_by_qos<I, S>(topics: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut names: Vec<String> = topics.into_iter().map(|t| t.as_ref().to_string()).collect();
    names.sort_by(|a, b| {
        lane_for_topic(a)
            .cmp(&lane_for_topic(b))
            .then_with(|| a.cmp(b))
    });
    names
}

/// Compare publish tasks `(topic, emitted_at_ms)` for fair critical-first scheduling.
pub fn compare_delivery_tasks(
    topic_a: &str,
    at_a_ms: u64,
    topic_b: &str,
    at_b_ms: u64,
) -> std::cmp::Ordering {
    lane_for_topic(topic_a)
        .cmp(&lane_for_topic(topic_b))
        .then_with(|| at_a_ms.cmp(&at_b_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn risk_alerts_preempt_background() {
        assert!(lane_for_topic("agent.alerts").preempts(lane_for_topic("agent.roi")));
        assert!(lane_for_topic("td.quotes").preempts(lane_for_topic("agent.heartbeat")));
    }

    #[test]
    fn sort_is_deterministic() {
        let sorted = sort_topics_by_qos(["agent.roi", "agent.alerts", "td.quotes"]);
        assert_eq!(sorted[0], "agent.alerts");
        assert_eq!(sorted[1], "td.quotes");
        assert_eq!(sorted[2], "agent.roi");
    }
}
