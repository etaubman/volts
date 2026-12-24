//! Deterministic validation for Wave 6 AI topic payloads (both envelope families).

use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

use crate::live_ai_topics::{is_live_ai_topic, WAVE6_SCHEMA_VERSION, WAVE6_SCHEMA_VERSION_MIN};

/// Fleet-style SOW envelope (`topic`, `seq`, `kind`, `emitted_at_ms`, `data`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct AgentSowWireEnvelope {
    pub topic: String,
    pub seq: u64,
    pub kind: String,
    pub emitted_at_ms: i64,
    pub data: Value,
}

#[derive(Debug, Error)]
pub enum LiveAiSchemaError {
    #[error("topic {0} is not a live AI channel")]
    UnknownTopic(String),
    #[error("schema version {0} is below minimum {1}")]
    SchemaTooOld(u32, u32),
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    #[error("invalid json: {0}")]
    Json(#[from] serde_json::Error),
}

/// Validate raw publish JSON for an AI topic before it hits the broker hot path.
/// Accepts typed [`crate::bus_schema::AgentEnvelope`] JSON or fleet `AgentSowWireEnvelope`.
pub fn validate_live_ai_publish(topic: &str, payload_json: &str) -> Result<(), LiveAiSchemaError> {
    if !is_live_ai_topic(topic) {
        return Err(LiveAiSchemaError::UnknownTopic(topic.to_string()));
    }
    let v: Value = serde_json::from_str(payload_json)?;
    if let Ok(fleet) = serde_json::from_value::<AgentSowWireEnvelope>(v.clone()) {
        if fleet.topic != topic && !fleet.topic.is_empty() {
            // Allow empty fleet.topic when outer publish names the topic.
            return Err(LiveAiSchemaError::MissingField("topic mismatch"));
        }
        if fleet.kind.is_empty() {
            return Err(LiveAiSchemaError::MissingField("kind"));
        }
        return Ok(());
    }
    validate_typed_envelope(&v)
}

fn validate_typed_envelope(v: &Value) -> Result<(), LiveAiSchemaError> {
    let headers = v
        .get("headers")
        .ok_or(LiveAiSchemaError::MissingField("headers"))?;
    let schema_version = headers
        .get("schemaVersion")
        .or_else(|| headers.get("schema_version"))
        .and_then(Value::as_u64)
        .unwrap_or(1) as u32;
    if schema_version < WAVE6_SCHEMA_VERSION_MIN {
        return Err(LiveAiSchemaError::SchemaTooOld(
            schema_version,
            WAVE6_SCHEMA_VERSION_MIN,
        ));
    }
    if schema_version > WAVE6_SCHEMA_VERSION {
        // Forward compatible: unknown higher versions still parse.
    }
    let has_corr = ["correlationId", "correlation_id"].iter().any(|field| {
        headers
            .get(*field)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
    });
    if !has_corr {
        return Err(LiveAiSchemaError::MissingField("correlationId"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_fleet_envelope() {
        let body =
            r#"{"topic":"agent.proposals","seq":1,"kind":"sow","emitted_at_ms":1,"data":{}}"#;
        validate_live_ai_publish("agent.proposals", body).expect("fleet");
    }

    #[test]
    fn rejects_unknown_topic() {
        let err = validate_live_ai_publish("orders", "{}").unwrap_err();
        assert!(matches!(err, LiveAiSchemaError::UnknownTopic(_)));
    }
}
