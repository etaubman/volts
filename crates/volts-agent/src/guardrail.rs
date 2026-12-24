//! Fail-closed validation for agent-published commands.

use crate::bus_schema::{is_agent_bus_topic, topics};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use volts_protocol::DEFAULT_LIMITS;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentPublishDraft {
    pub topic: String,
    pub sow_key: String,
    pub correlation_id: String,
    pub agent_id: String,
    pub payload_json: String,
    /// When false, only `agent.*` namespaces are accepted.
    pub allow_trading_topics: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GuardrailConfig {
    pub max_payload_bytes: usize,
    pub require_correlation_id: bool,
    pub allowed_trading_prefixes: Vec<String>,
}

impl Default for GuardrailConfig {
    fn default() -> Self {
        Self {
            max_payload_bytes: DEFAULT_LIMITS.max_payload_bytes,
            require_correlation_id: true,
            allowed_trading_prefixes: vec![
                "agent.".into(),
                "orders".into(),
                "risk".into(),
                "alerts".into(),
            ],
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GuardrailError {
    #[error("topic not allowed: {0}")]
    TopicNotAllowed(String),
    #[error("payload exceeds limit ({actual} > {limit})")]
    PayloadTooLarge { actual: usize, limit: usize },
    #[error("missing correlation id")]
    MissingCorrelationId,
    #[error("missing agent id")]
    MissingAgentId,
    #[error("invalid sow key")]
    InvalidSowKey,
    #[error("payload is not valid JSON")]
    InvalidJson,
}

/// Check required identifiers, key structure, JSON syntax, size and topic
/// eligibility. Treat `allow_trading_topics` as a trusted caller decision.
/// The draft's agent ID alone cannot establish the identity of the sender.
pub fn validate_agent_publish(
    draft: &AgentPublishDraft,
    config: &GuardrailConfig,
) -> Result<(), GuardrailError> {
    if draft.agent_id.trim().is_empty() {
        return Err(GuardrailError::MissingAgentId);
    }
    if config.require_correlation_id && draft.correlation_id.trim().is_empty() {
        return Err(GuardrailError::MissingCorrelationId);
    }
    if draft.sow_key.split(':').count() < 3 {
        return Err(GuardrailError::InvalidSowKey);
    }
    if draft.payload_json.len() > config.max_payload_bytes {
        return Err(GuardrailError::PayloadTooLarge {
            actual: draft.payload_json.len(),
            limit: config.max_payload_bytes,
        });
    }
    serde_json::from_str::<serde_json::Value>(&draft.payload_json)
        .map_err(|_| GuardrailError::InvalidJson)?;

    if is_agent_bus_topic(&draft.topic) {
        return Ok(());
    }
    if draft.allow_trading_topics && topic_allowed(&draft.topic, &config.allowed_trading_prefixes) {
        return Ok(());
    }
    if draft.topic.starts_with("agent.") {
        return Ok(());
    }
    Err(GuardrailError::TopicNotAllowed(draft.topic.clone()))
}

fn topic_allowed(topic: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|p| {
        topic == p || topic.starts_with(&format!("{p}/")) || topic.starts_with(&format!("{p}."))
    })
}

/// Headers required on agent commands mirrored from [`crate::bus_schema::AgentHeaders`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorrelationHeaders {
    pub agent_id: String,
    pub correlation_id: String,
}

pub fn headers_present(headers: &CorrelationHeaders) -> bool {
    !headers.agent_id.trim().is_empty() && !headers.correlation_id.trim().is_empty()
}

pub fn agent_alert_topic() -> &'static str {
    topics::ALERTS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_oversized_payload() {
        let draft = AgentPublishDraft {
            topic: topics::PROPOSALS.into(),
            sow_key: "agent:proposal:a:1".into(),
            correlation_id: "c".into(),
            agent_id: "a".into(),
            payload_json: "x".repeat(DEFAULT_LIMITS.max_payload_bytes + 1),
            allow_trading_topics: false,
        };
        assert_eq!(
            validate_agent_publish(&draft, &GuardrailConfig::default()),
            Err(GuardrailError::PayloadTooLarge {
                actual: DEFAULT_LIMITS.max_payload_bytes + 1,
                limit: DEFAULT_LIMITS.max_payload_bytes,
            })
        );
    }

    #[test]
    fn allows_agent_topics() {
        let draft = AgentPublishDraft {
            topic: topics::DECISIONS.into(),
            sow_key: "agent:decision:a:1".into(),
            correlation_id: "c".into(),
            agent_id: "a".into(),
            payload_json: "{}".into(),
            allow_trading_topics: false,
        };
        assert!(validate_agent_publish(&draft, &GuardrailConfig::default()).is_ok());
    }
}
