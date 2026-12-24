//! Construct linked audit envelopes for publication on `agent.audit`.

use crate::bus_schema::{AgentEnvelope, AgentHeaders, AgentMessageKind, SowKeyConvention};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    Pending,
    Approved,
    Rejected,
    NotRequired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentAuditBody {
    pub action: String,
    pub target_sow_topic: Option<String>,
    pub target_sow_key: Option<String>,
    pub before_summary: Option<String>,
    pub after_summary: Option<String>,
    pub approval_status: ApprovalStatus,
    pub audit_seq: u64,
    pub chain_hash: String,
}

#[derive(Debug, Default)]
pub struct AgentAuditPublisher {
    seq: u64,
    tail_hash: String,
}

impl AgentAuditPublisher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Advance the local sequence and return the next envelope. Redact
    /// sensitive fields before supplying summaries. The caller publishes
    /// the envelope and should retain it for retries, since calling this
    /// method again advances the sequence even if the first send failed.
    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &mut self,
        agent_id: &str,
        correlation_id: &str,
        emitted_at_ms: u64,
        action: &str,
        target_sow_topic: Option<&str>,
        target_sow_key: Option<&str>,
        before_summary: Option<&str>,
        after_summary: Option<&str>,
        approval_status: ApprovalStatus,
    ) -> AgentEnvelope<AgentAuditBody> {
        self.seq += 1;
        let body_material = format!(
            "{}|{}|{}|{}|{}|{}|{:?}|{}",
            self.seq,
            action,
            target_sow_topic.unwrap_or(""),
            target_sow_key.unwrap_or(""),
            before_summary.unwrap_or(""),
            after_summary.unwrap_or(""),
            approval_status,
            self.tail_hash
        );
        let chain_hash = hex::encode(Sha256::digest(body_material.as_bytes()));
        self.tail_hash = chain_hash.clone();

        let suffix = format!("{:06}", self.seq);
        let sow_key = SowKeyConvention {
            prefix: AgentMessageKind::Audit.key_prefix().into(),
            agent_id: agent_id.to_string(),
            suffix,
            target_sow_topic: target_sow_topic.map(str::to_string),
        }
        .encode();

        AgentEnvelope::new(
            AgentMessageKind::Audit,
            AgentHeaders {
                agent_id: agent_id.to_string(),
                correlation_id: correlation_id.to_string(),
                session_id: None,
                emitted_at_ms,
                schema_version: 1,
            },
            sow_key,
            AgentAuditBody {
                action: action.to_string(),
                target_sow_topic: target_sow_topic.map(str::to_string),
                target_sow_key: target_sow_key.map(str::to_string),
                before_summary: before_summary.map(str::to_string),
                after_summary: after_summary.map(str::to_string),
                approval_status,
                audit_seq: self.seq,
                chain_hash,
            },
        )
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn tail_hash(&self) -> &str {
        &self.tail_hash
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_chain_advances() {
        let mut pubr = AgentAuditPublisher::new();
        let e1 = pubr.record(
            "agent-1",
            "c1",
            1,
            "publish",
            Some("orders"),
            Some("ord:1"),
            Some("qty=1"),
            Some("qty=2"),
            ApprovalStatus::Approved,
        );
        let e2 = pubr.record(
            "agent-1",
            "c2",
            2,
            "subscribe",
            Some("risk"),
            None,
            None,
            None,
            ApprovalStatus::NotRequired,
        );
        assert_eq!(e2.body.audit_seq, 2);
        assert_ne!(e1.body.chain_hash, e2.body.chain_hash);
    }
}
