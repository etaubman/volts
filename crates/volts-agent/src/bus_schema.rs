//! Canonical Agent-Bus topic schema shared by the AI agent bus and desktop consumers.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Wire topic names for the AI agent control plane (SOW state topics).
pub mod topics {
    pub const PROPOSALS: &str = "agent.proposals";
    pub const DECISIONS: &str = "agent.decisions";
    pub const AUDIT: &str = "agent.audit";
    pub const ALERTS: &str = "agent.alerts";
    pub const HEARTBEAT: &str = "agent.heartbeat";

    /// All canonical agent-bus topics in stable order.
    pub const ALL: &[&str] = &[PROPOSALS, DECISIONS, AUDIT, ALERTS, HEARTBEAT];
}

/// Logical kinds of agent-bus payloads (maps to SOW key prefix segment).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentMessageKind {
    Proposal,
    Decision,
    Audit,
    Alert,
    Heartbeat,
}

impl AgentMessageKind {
    pub fn topic(self) -> &'static str {
        match self {
            Self::Proposal => topics::PROPOSALS,
            Self::Decision => topics::DECISIONS,
            Self::Audit => topics::AUDIT,
            Self::Alert => topics::ALERTS,
            Self::Heartbeat => topics::HEARTBEAT,
        }
    }

    pub fn key_prefix(self) -> &'static str {
        match self {
            Self::Proposal => "agent:proposal",
            Self::Decision => "agent:decision",
            Self::Audit => "agent:audit",
            Self::Alert => "agent:alert",
            Self::Heartbeat => "agent:heartbeat",
        }
    }
}

/// Required correlation and audit headers on every agent-bus envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentHeaders {
    /// Stable agent identity (fleet-issued).
    pub agent_id: String,
    /// End-to-end trace id (UUID or ULID string).
    pub correlation_id: String,
    /// Optional human or workflow session id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Monotonic emit time in milliseconds since UNIX epoch.
    pub emitted_at_ms: u64,
    /// Schema version for forward-compatible consumers.
    pub schema_version: u32,
}

impl Default for AgentHeaders {
    fn default() -> Self {
        Self {
            agent_id: String::new(),
            correlation_id: String::new(),
            session_id: None,
            emitted_at_ms: 0,
            schema_version: 1,
        }
    }
}

/// Typed envelope published to any `agent.*` topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentEnvelope<T> {
    pub kind: AgentMessageKind,
    pub topic: String,
    /// SOW key following [`SowKeyConvention`].
    pub sow_key: String,
    pub headers: AgentHeaders,
    pub body: T,
}

impl<T: Serialize> AgentEnvelope<T> {
    pub fn new(kind: AgentMessageKind, headers: AgentHeaders, sow_key: String, body: T) -> Self {
        Self {
            topic: kind.topic().to_string(),
            kind,
            sow_key,
            headers,
            body,
        }
    }
}

/// SOW key layout: `{prefix}:{agent_id}:{suffix}` with optional target topic segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowKeyConvention {
    pub prefix: String,
    pub agent_id: String,
    pub suffix: String,
    /// Optional Volts SOW topic this agent action targets (e.g. `orders`, `risk`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_sow_topic: Option<String>,
}

impl SowKeyConvention {
    pub fn encode(&self) -> String {
        let mut key = format!("{}:{}:{}", self.prefix, self.agent_id, self.suffix);
        if let Some(t) = &self.target_sow_topic {
            key.push('@');
            key.push_str(t);
        }
        key
    }

    pub fn decode(key: &str) -> Option<Self> {
        let (body, target_sow_topic) = match key.split_once('@') {
            Some((b, t)) => (b, Some(t.to_string())),
            None => (key, None),
        };
        let mut parts = body.splitn(3, ':');
        let prefix = parts.next()?.to_string();
        let agent_id = parts.next()?.to_string();
        let suffix = parts.next()?.to_string();
        Some(Self {
            prefix,
            agent_id,
            suffix,
            target_sow_topic,
        })
    }
}

/// JSON body for `agent.heartbeat`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeartbeatBody {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Returns true when `topic` is one of the canonical agent-bus topics.
pub fn is_agent_bus_topic(topic: &str) -> bool {
    topics::ALL.contains(&topic)
}

/// Serialize an envelope to a bounded JSON string for wire publish.
pub fn envelope_to_json<T: Serialize>(
    envelope: &AgentEnvelope<T>,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(envelope)
}

/// Parse a JSON envelope body (untyped payload).
pub fn envelope_from_json(raw: &str) -> Result<AgentEnvelope<Value>, serde_json::Error> {
    serde_json::from_str(raw)
}

/// Appendix A.2 — agent SOW wire schema version.
pub const AGENT_SOW_SCHEMA_V2: u32 = 2;

/// Kinds for v2 agent SOW documents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentSowKindV2 {
    SnapshotRow,
    Upsert,
    Remove,
}

/// Appendix A.2 agent SOW document emitted on the agent bus.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSowDocumentV2 {
    pub schema: u32,
    pub topic: String,
    pub key: String,
    pub generation: String,
    pub seq: u64,
    pub kind: AgentSowKindV2,
    pub emitted_at_ms: u64,
    pub agent_id: String,
    pub audit_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watermark_seq: Option<u64>,
    pub data: Value,
}

impl AgentSowDocumentV2 {
    pub fn encode_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

/// Fleet / v1 envelope (`topic`, `seq`, `kind`, `emitted_at_ms`, `data`).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub struct AgentSowWireV1 {
    pub topic: String,
    pub seq: u64,
    pub kind: String,
    pub emitted_at_ms: i64,
    pub data: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ParsedAgentSow {
    V2(AgentSowDocumentV2),
    V1(AgentSowWireV1),
    UnknownVersion {
        schema: u32,
        topic: String,
        raw: Value,
    },
}

#[derive(Debug, Default, Clone)]
pub struct AgentSowVersionStats {
    pub v1_by_topic: std::collections::BTreeMap<String, u64>,
    pub v2_by_topic: std::collections::BTreeMap<String, u64>,
    pub unknown_by_topic: std::collections::BTreeMap<String, u64>,
}

impl AgentSowVersionStats {
    pub fn record(&mut self, parsed: &ParsedAgentSow, topic_hint: &str) {
        let topic = match parsed {
            ParsedAgentSow::V2(d) => d.topic.as_str(),
            ParsedAgentSow::V1(d) => {
                if d.topic.is_empty() {
                    topic_hint
                } else {
                    d.topic.as_str()
                }
            }
            ParsedAgentSow::UnknownVersion { topic, .. } => topic.as_str(),
        };
        let map = match parsed {
            ParsedAgentSow::V2(_) => &mut self.v2_by_topic,
            ParsedAgentSow::V1(_) => &mut self.v1_by_topic,
            ParsedAgentSow::UnknownVersion { .. } => &mut self.unknown_by_topic,
        };
        *map.entry(topic.to_string()).or_insert(0) += 1;
    }

    pub fn v1_total(&self) -> u64 {
        self.v1_by_topic.values().sum()
    }

    pub fn v2_total(&self) -> u64 {
        self.v2_by_topic.values().sum()
    }

    pub fn unknown_total(&self) -> u64 {
        self.unknown_by_topic.values().sum()
    }
}

/// Parse raw JSON into v2, legacy v1, or an isolated unknown schema bucket.
pub fn parse_agent_sow_document(
    topic_hint: &str,
    raw: &str,
) -> Result<ParsedAgentSow, serde_json::Error> {
    let v: Value = serde_json::from_str(raw)?;
    parse_agent_sow_value(topic_hint, v)
}

pub fn parse_agent_sow_value(
    topic_hint: &str,
    v: Value,
) -> Result<ParsedAgentSow, serde_json::Error> {
    if let Some(schema) = v.get("schema").and_then(Value::as_u64) {
        let schema = schema as u32;
        if schema == AGENT_SOW_SCHEMA_V2 {
            return Ok(ParsedAgentSow::V2(serde_json::from_value(v)?));
        }
        let topic = v
            .get("topic")
            .and_then(Value::as_str)
            .unwrap_or(topic_hint)
            .to_string();
        return Ok(ParsedAgentSow::UnknownVersion {
            schema,
            topic,
            raw: v,
        });
    }
    if let Ok(v1) = serde_json::from_value::<AgentSowWireV1>(v.clone()) {
        return Ok(ParsedAgentSow::V1(v1));
    }
    Ok(ParsedAgentSow::UnknownVersion {
        schema: 0,
        topic: topic_hint.to_string(),
        raw: v,
    })
}

#[derive(Debug, thiserror::Error)]
pub enum AgentSowV2Error {
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported schema version {0}")]
    UnsupportedSchema(u32),
}

/// Decode a v2 golden or live document (strict schema 2 only).
pub fn decode_agent_sow_v2(raw: &str) -> Result<AgentSowDocumentV2, AgentSowV2Error> {
    let doc: AgentSowDocumentV2 = serde_json::from_str(raw)?;
    if doc.schema != AGENT_SOW_SCHEMA_V2 {
        return Err(AgentSowV2Error::UnsupportedSchema(doc.schema));
    }
    Ok(doc)
}

/// Re-serialize a v2 document for golden byte comparisons.
pub fn canonical_agent_sow_v2_json(doc: &AgentSowDocumentV2) -> String {
    doc.encode_json().expect("agent sow v2 must serialize")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topics_are_stable() {
        assert_eq!(topics::PROPOSALS, "agent.proposals");
        assert!(is_agent_bus_topic(topics::AUDIT));
        assert!(!is_agent_bus_topic("orders"));
    }

    #[test]
    fn sow_key_round_trip() {
        let conv = SowKeyConvention {
            prefix: "agent:proposal".into(),
            agent_id: "fleet-7".into(),
            suffix: "ord-42".into(),
            target_sow_topic: Some("orders".into()),
        };
        let key = conv.encode();
        let back = SowKeyConvention::decode(&key).expect("decode");
        assert_eq!(back.target_sow_topic.as_deref(), Some("orders"));
    }
}
