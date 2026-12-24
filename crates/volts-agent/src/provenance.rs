//! Correlation-id and provenance propagation across AI message envelopes.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiProvenance {
    pub agent_id: String,
    pub correlation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub emitted_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publisher_instance: Option<String>,
}

impl AiProvenance {
    pub fn stamp_headers(&self, headers: &mut Map<String, Value>) {
        headers.insert("agentId".into(), Value::String(self.agent_id.clone()));
        headers.insert(
            "correlationId".into(),
            Value::String(self.correlation_id.clone()),
        );
        if let Some(rid) = &self.request_id {
            headers.insert("requestId".into(), Value::String(rid.clone()));
        }
        headers.insert(
            "emittedAtMs".into(),
            Value::Number(self.emitted_at_ms.into()),
        );
        if let Some(inst) = &self.publisher_instance {
            headers.insert("publisherInstance".into(), Value::String(inst.clone()));
        }
    }
}

/// Merge provenance into a typed agent envelope JSON string (off hot path).
pub fn attach_provenance_to_envelope_json(
    payload_json: &str,
    provenance: &AiProvenance,
) -> Result<String, serde_json::Error> {
    let mut v: Value = serde_json::from_str(payload_json)?;
    let headers = v
        .as_object_mut()
        .and_then(|o| o.get_mut("headers"))
        .and_then(Value::as_object_mut);
    if let Some(headers) = headers {
        provenance.stamp_headers(headers);
        return serde_json::to_string(&v);
    }
    // Fleet envelope: lift into `data.provenance`.
    if let Some(obj) = v.as_object_mut() {
        let data = obj
            .entry("data")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(data) = data.as_object_mut() {
            data.insert(
                "provenance".into(),
                serde_json::to_value(provenance).unwrap_or(Value::Null),
            );
        }
    }
    serde_json::to_string(&v)
}

/// Extract provenance from either envelope family.
pub fn extract_provenance(payload: &Value) -> Option<AiProvenance> {
    if let Some(headers) = payload.get("headers") {
        let agent_id = header_str(headers, &["agentId", "agent_id"])?;
        let correlation_id = header_str(headers, &["correlationId", "correlation_id"])?;
        let emitted_at_ms = headers
            .get("emittedAtMs")
            .or_else(|| headers.get("emitted_at_ms"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        return Some(AiProvenance {
            agent_id,
            correlation_id,
            request_id: header_str(headers, &["requestId", "request_id"]),
            emitted_at_ms,
            publisher_instance: header_str(headers, &["publisherInstance", "publisher_instance"]),
        });
    }
    payload
        .pointer("/data/provenance")
        .and_then(|p| serde_json::from_value(p.clone()).ok())
}

fn header_str(headers: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(s) = headers.get(*k).and_then(Value::as_str) {
            if !s.trim().is_empty() {
                return Some(s.to_string());
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trip_typed_envelope() {
        let body =
            json!({"kind":"alert","topic":"agent.alerts","sowKey":"k","headers":{},"body":{}});
        let prov = AiProvenance {
            agent_id: "a1".into(),
            correlation_id: "c1".into(),
            request_id: Some("r1".into()),
            emitted_at_ms: 99,
            publisher_instance: None,
        };
        let stamped = attach_provenance_to_envelope_json(&body.to_string(), &prov).expect("stamp");
        let back = extract_provenance(&serde_json::from_str(&stamped).unwrap()).expect("extract");
        assert_eq!(back.correlation_id, "c1");
    }
}
