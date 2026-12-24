//! Structured AI query / filter helpers for MCP and agent consumers.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiTopicFilter {
    /// Exact topic or `agent.*` prefix when `topic_prefix` is true.
    pub topic: String,
    #[serde(default)]
    pub topic_prefix: bool,
    /// JSON-pointer paths whose values must equal `field_equals` keys.
    #[serde(default)]
    pub field_equals: Vec<FieldPredicate>,
    /// Include at most this many rows per topic in the projection.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// Cap serialized JSON size of the response.
    #[serde(default = "default_max_bytes")]
    pub max_json_bytes: usize,
}

fn default_max_rows() -> usize {
    128
}

fn default_max_bytes() -> usize {
    65_536
}

impl Default for AiTopicFilter {
    fn default() -> Self {
        Self {
            topic: String::new(),
            topic_prefix: false,
            field_equals: Vec::new(),
            max_rows: default_max_rows(),
            max_json_bytes: default_max_bytes(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldPredicate {
    pub path: String,
    pub value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiSowSlice {
    pub topic: String,
    pub matched_rows: usize,
    pub truncated: bool,
    pub rows: Vec<AiSowSliceRow>,
    pub approx_json_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiSowSliceRow {
    pub key: String,
    pub summary: Value,
}

/// One SOW row probe supplied by an admin collector or test harness.
#[derive(Debug, Clone)]
pub struct AiQueryableRow {
    pub topic: String,
    pub key: String,
    pub payload: Value,
}

/// Project a bounded slice from in-memory rows (off hot path).
pub fn query_sow_slice(filter: &AiTopicFilter, rows: &[AiQueryableRow]) -> AiSowSlice {
    let mut matched: Vec<AiSowSliceRow> = Vec::new();
    let mut bytes = 0usize;
    let mut truncated = false;

    'rows: for row in rows {
        if !topic_matches(&filter.topic, filter.topic_prefix, &row.topic) {
            continue;
        }
        for pred in &filter.field_equals {
            if !pointer_eq(&row.payload, &pred.path, &pred.value) {
                continue 'rows;
            }
        }
        let summary = summarize_payload(&row.payload);
        let row_bytes = row.key.len() + summary.to_string().len();
        if matched.len() >= filter.max_rows
            || bytes.saturating_add(row_bytes) > filter.max_json_bytes
        {
            truncated = true;
            break;
        }
        bytes = bytes.saturating_add(row_bytes);
        matched.push(AiSowSliceRow {
            key: row.key.clone(),
            summary,
        });
    }

    AiSowSlice {
        topic: filter.topic.clone(),
        matched_rows: matched.len(),
        truncated,
        rows: matched,
        approx_json_bytes: bytes,
    }
}

fn topic_matches(want: &str, prefix: bool, got: &str) -> bool {
    if prefix {
        got == want || got.starts_with(&format!("{want}."))
    } else {
        got == want
    }
}

fn pointer_eq(doc: &Value, path: &str, expected: &Value) -> bool {
    if let Some(v) = doc.get(path) {
        return v == expected;
    }
    let ptr = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    doc.pointer(&ptr) == Some(expected)
}

/// Small summary projection for LLM context (drops large arrays).
fn summarize_payload(payload: &Value) -> Value {
    match payload {
        Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map.iter().take(24) {
                out.insert(k.clone(), summarize_payload(v));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().take(8).cloned().collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn filters_by_field() {
        let rows = vec![AiQueryableRow {
            topic: "agent.alerts".into(),
            key: "a".into(),
            payload: json!({"severity":"high"}),
        }];
        let slice = query_sow_slice(
            &AiTopicFilter {
                topic: "agent.alerts".into(),
                field_equals: vec![FieldPredicate {
                    path: "severity".into(),
                    value: json!("high"),
                }],
                ..Default::default()
            },
            &rows,
        );
        assert_eq!(slice.matched_rows, 1);
    }
}
