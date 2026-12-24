//! Deterministic golden checks for demo SOW topics and multi-agent showcase flows.

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{ai_sow_topic_names, demo_td_topic_names, wave6_ai_topic_names};

/// Topics that must have at least one SOW row after `seed_demo_showcase`.
pub fn expected_seeded_topic_manifest() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = Vec::new();
    names.extend_from_slice(ai_sow_topic_names());
    names.extend_from_slice(wave6_ai_topic_names());
    names.extend_from_slice(demo_td_topic_names());
    names.sort_unstable();
    names.dedup();
    names
}

/// Minimum structural fields present on seeded showcase rows (region + status).
pub fn assert_showcase_row_shape(row: &Value, topic: &str) {
    assert!(
        row.get("region").is_some(),
        "topic {topic}: row missing region"
    );
    assert!(
        row.get("status").is_some(),
        "topic {topic}: row missing status"
    );
}

/// Stable digest of topic names + row keys for regression fixtures.
pub fn manifest_digest(topic_rows: &[(&str, &[Value])]) -> String {
    let mut hasher = Sha256::new();
    for (topic, rows) in topic_rows {
        hasher.update(topic.as_bytes());
        hasher.update([0]);
        for row in *rows {
            if let Some(key) = row.get("key").and_then(|k| k.as_str()) {
                hasher.update(key.as_bytes());
                hasher.update([0]);
            }
        }
    }
    hex::encode(hasher.finalize())
}

/// Verify every manifest topic has rows and sane shapes.
pub fn verify_seeded_sow(sow_by_topic: &[(&str, &[Value])]) -> Result<(), String> {
    let expected = expected_seeded_topic_manifest();
    for topic in expected {
        let Some((_, rows)) = sow_by_topic.iter().find(|(t, _)| *t == topic) else {
            return Err(format!("missing SOW payload for topic {topic}"));
        };
        if rows.is_empty() {
            return Err(format!("topic {topic} has zero seeded rows"));
        }
        for row in *rows {
            if row.get("region").is_none() || row.get("status").is_none() {
                return Err(format!("topic {topic}: row fails showcase shape guard"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn manifest_includes_td_and_agent_topics() {
        let m = expected_seeded_topic_manifest();
        assert!(m.contains(&"td.quotes"));
        assert!(m.contains(&"agent.activity"));
    }

    #[test]
    fn digest_is_stable() {
        let rows = [json!({"key": "a", "region": "DEMO", "status": "WORKING"})];
        let d1 = manifest_digest(&[("td.quotes", &rows)]);
        let d2 = manifest_digest(&[("td.quotes", &rows)]);
        assert_eq!(d1, d2);
    }
}
