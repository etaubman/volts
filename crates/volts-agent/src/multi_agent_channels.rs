//! Multi-agent pub/sub collaboration: handoff envelopes, coordination topics, and
//! conflict-free SOW key partitioning per agent role (Wave 7).

use serde::{Deserialize, Serialize};

use crate::bus_schema::{AgentHeaders, AgentMessageKind};

/// Collaboration topics beyond the canonical five on the agent bus.
pub mod collaboration_topics {
    pub const HANDOFFS: &str = "agent.handoffs";
    pub const COORDINATION: &str = "agent.coordination";

    pub const ALL: &[&str] = &[HANDOFFS, COORDINATION];
}

/// Logical fleet roles used for SOW partition assignment (no two roles share a shard band).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRole {
    Risk,
    Triage,
    Algo,
    Trader,
    Analytics,
    Copilot,
}

impl AgentRole {
    /// Stable partition band `0..=5` for key routing (conflict-free across roles).
    pub fn partition_band(self) -> u8 {
        match self {
            Self::Risk => 0,
            Self::Triage => 1,
            Self::Algo => 2,
            Self::Trader => 3,
            Self::Analytics => 4,
            Self::Copilot => 5,
        }
    }

    pub fn key_shard_prefix(self) -> &'static str {
        match self {
            Self::Risk => "shard:risk",
            Self::Triage => "shard:triage",
            Self::Algo => "shard:algo",
            Self::Trader => "shard:trader",
            Self::Analytics => "shard:analytics",
            Self::Copilot => "shard:copilot",
        }
    }
}

/// Builds a partition-scoped SOW key: `{shard}:{agent_id}:{suffix}`.
pub fn partitioned_sow_key(role: AgentRole, agent_id: &str, suffix: &str) -> String {
    format!("{}:{}:{}", role.key_shard_prefix(), agent_id, suffix)
}

/// Structured agent-to-agent handoff on `agent.handoffs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffEnvelope {
    pub topic: String,
    pub sow_key: String,
    pub headers: AgentHeaders,
    pub from_agent_id: String,
    pub from_role: AgentRole,
    pub to_agent_id: String,
    pub to_role: AgentRole,
    /// Owning partition for the downstream SOW write (derived from `to_role`).
    pub sow_partition_band: u8,
    pub intent: HandoffIntent,
    #[serde(default)]
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffIntent {
    Delegate,
    Escalate,
    RequestApproval,
    Inform,
}

/// Inputs for [`HandoffEnvelope::new`] (keeps arity clippy-friendly).
#[derive(Debug, Clone)]
pub struct HandoffParties {
    pub from_agent_id: String,
    pub from_role: AgentRole,
    pub to_agent_id: String,
    pub to_role: AgentRole,
    pub suffix: String,
    pub intent: HandoffIntent,
    pub payload: serde_json::Value,
}

impl HandoffEnvelope {
    pub fn new(headers: AgentHeaders, parties: HandoffParties) -> Self {
        let sow_key = partitioned_sow_key(parties.to_role, &parties.to_agent_id, &parties.suffix);
        Self {
            topic: collaboration_topics::HANDOFFS.to_string(),
            sow_key,
            headers,
            from_agent_id: parties.from_agent_id,
            from_role: parties.from_role,
            to_agent_id: parties.to_agent_id,
            to_role: parties.to_role,
            sow_partition_band: parties.to_role.partition_band(),
            intent: parties.intent,
            payload: parties.payload,
        }
    }
}

/// Coordination fan-out on `agent.coordination` (topic subscriptions, not trading state).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationMessage {
    pub topic: String,
    pub headers: AgentHeaders,
    pub publisher_role: AgentRole,
    pub coordination_topic: String,
    pub action: CoordinationAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinationAction {
    Subscribe,
    Unsubscribe,
    AckHandoff,
    NackHandoff,
}

impl CoordinationMessage {
    pub fn subscribe(
        headers: AgentHeaders,
        role: AgentRole,
        coordination_topic: impl Into<String>,
    ) -> Self {
        Self {
            topic: collaboration_topics::COORDINATION.to_string(),
            headers,
            publisher_role: role,
            coordination_topic: coordination_topic.into(),
            action: CoordinationAction::Subscribe,
        }
    }
}

/// Returns true when `topic` is a Wave 7 collaboration channel.
pub fn is_collaboration_topic(topic: &str) -> bool {
    collaboration_topics::ALL.contains(&topic)
}

/// Map agent-bus kinds to default collaboration subscriptions (for guardrail allowlists).
pub fn default_coordination_topics_for_kind(kind: AgentMessageKind) -> &'static [&'static str] {
    match kind {
        AgentMessageKind::Alert => &[
            collaboration_topics::HANDOFFS,
            collaboration_topics::COORDINATION,
        ],
        AgentMessageKind::Proposal => &[collaboration_topics::COORDINATION],
        AgentMessageKind::Decision => &[collaboration_topics::HANDOFFS],
        AgentMessageKind::Audit => &[],
        AgentMessageKind::Heartbeat => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_bands_are_disjoint() {
        let roles = [
            AgentRole::Risk,
            AgentRole::Triage,
            AgentRole::Algo,
            AgentRole::Trader,
            AgentRole::Analytics,
            AgentRole::Copilot,
        ];
        let bands: Vec<u8> = roles.iter().map(|r| r.partition_band()).collect();
        let mut uniq = bands.clone();
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(uniq.len(), bands.len());
    }

    #[test]
    fn handoff_key_uses_target_role_shard() {
        let h = HandoffEnvelope::new(
            AgentHeaders {
                agent_id: "risk-1".into(),
                correlation_id: "c1".into(),
                emitted_at_ms: 1,
                ..Default::default()
            },
            HandoffParties {
                from_agent_id: "risk-1".into(),
                from_role: AgentRole::Risk,
                to_agent_id: "trader-2".into(),
                to_role: AgentRole::Trader,
                suffix: "approval-9".into(),
                intent: HandoffIntent::RequestApproval,
                payload: serde_json::json!({}),
            },
        );
        assert!(h.sow_key.starts_with("shard:trader:"));
        assert_eq!(h.sow_partition_band, AgentRole::Trader.partition_band());
    }
}
