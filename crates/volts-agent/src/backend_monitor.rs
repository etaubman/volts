//! Backend Monitor diagnostics: per-agent subscriptions, publish rates, SOW cardinality,
//! and lag budgets (Wave 7).

use serde::{Deserialize, Serialize};

use crate::multi_agent_channels::AgentRole;
use crate::priority_qos::{lane_for_topic, LaneLagBudget, QosLane};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSubscriptionProbe {
    pub agent_id: String,
    pub role: AgentRole,
    pub topic: String,
    pub qos_lane: QosLane,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPublishRateProbe {
    pub agent_id: String,
    pub topic: String,
    pub messages_per_minute: f64,
    pub bytes_per_minute: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSowCardinality {
    pub topic: String,
    pub record_count: u64,
    pub qos_lane: QosLane,
    pub consumer_lag_records: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LagBudgetStatus {
    pub lane: QosLane,
    pub budget_ms: u64,
    pub observed_lag_ms: u64,
    pub violated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendMonitorPayload {
    pub generated_at_ms: u64,
    pub broker_generation: String,
    pub agent_subscriptions: Vec<AgentSubscriptionProbe>,
    pub publish_rates: Vec<AgentPublishRateProbe>,
    pub sow_cardinality: Vec<TopicSowCardinality>,
    pub lag_budgets: Vec<LagBudgetStatus>,
    pub multi_agent_topic_count: usize,
}

pub fn build_backend_monitor_payload(
    generated_at_ms: u64,
    broker_generation: &str,
    subscriptions: &[AgentSubscriptionProbe],
    publish_rates: &[AgentPublishRateProbe],
    sow_cardinality: &[TopicSowCardinality],
    lane_lag_ms: &[(QosLane, u64)],
) -> BackendMonitorPayload {
    let lag_budgets: Vec<LagBudgetStatus> = LaneLagBudget::defaults()
        .iter()
        .map(|budget| {
            let observed = lane_lag_ms
                .iter()
                .find(|(l, _)| *l == budget.lane)
                .map(|(_, ms)| *ms)
                .unwrap_or(0);
            LagBudgetStatus {
                lane: budget.lane,
                budget_ms: budget.max_lag_ms,
                observed_lag_ms: observed,
                violated: observed > budget.max_lag_ms,
            }
        })
        .collect();

    let multi_agent_topic_count = sow_cardinality
        .iter()
        .filter(|t| t.topic.starts_with("agent.") || t.topic == "desk.state")
        .count();

    BackendMonitorPayload {
        generated_at_ms,
        broker_generation: broker_generation.to_string(),
        agent_subscriptions: subscriptions.to_vec(),
        publish_rates: publish_rates.to_vec(),
        sow_cardinality: sow_cardinality.to_vec(),
        lag_budgets,
        multi_agent_topic_count,
    }
}

/// Infer role from agent id prefix used in fleet demos (`risk-*`, `algo-*`, …).
pub fn infer_agent_role(agent_id: &str) -> AgentRole {
    if agent_id.starts_with("risk") {
        AgentRole::Risk
    } else if agent_id.starts_with("triage") {
        AgentRole::Triage
    } else if agent_id.starts_with("algo") {
        AgentRole::Algo
    } else if agent_id.starts_with("trader") {
        AgentRole::Trader
    } else if agent_id.starts_with("copilot") {
        AgentRole::Copilot
    } else {
        AgentRole::Analytics
    }
}

pub fn subscription_probe(agent_id: &str, topic: &str, active: bool) -> AgentSubscriptionProbe {
    AgentSubscriptionProbe {
        agent_id: agent_id.to_string(),
        role: infer_agent_role(agent_id),
        qos_lane: lane_for_topic(topic),
        topic: topic.to_string(),
        active,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_budget_flags_violation() {
        let payload =
            build_backend_monitor_payload(1, "g", &[], &[], &[], &[(QosLane::Critical, 500)]);
        let critical = payload
            .lag_budgets
            .iter()
            .find(|b| b.lane == QosLane::Critical)
            .unwrap();
        assert!(critical.violated);
    }
}
