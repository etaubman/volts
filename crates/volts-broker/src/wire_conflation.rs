//! Explicit timed wire conflation: `replaceable_state` scope and critical-event bypass.

use serde_json::Value;

use crate::frame::ChangeBody;

/// Distinct from queue-full backpressure coalescing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflationScope {
    #[default]
    All,
    ReplaceableState,
}

impl ConflationScope {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let Some(s) = v.as_str() else {
            return Err("conflationScope must be a string".into());
        };
        match s.trim().to_ascii_lowercase().as_str() {
            "replaceable_state" | "replaceable-state" | "replaceable" => Ok(Self::ReplaceableState),
            "all" | "every_event" | "every-event" => Ok(Self::All),
            other => Err(format!("unknown conflationScope {other:?}")),
        }
    }
}

/// Default wire flush interval for explicit replaceable-state conflation (milliseconds).
pub const DEFAULT_REPLACEABLE_FLUSH_MS: u64 = 250;

#[allow(dead_code)]
pub fn clamp_flush_ms(ms: u64) -> u64 {
    ms.clamp(1, 60_000)
}

/// Whether an inbound publish asks for immediate delivery on conflated subscriptions.
#[allow(dead_code)]
pub fn publish_marked_critical(v: &Value) -> bool {
    v.get("critical")
        .or_else(|| v.get("criticalEvent"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Whether a committed change should bypass an open conflation window.
pub fn change_is_critical(
    change: &ChangeBody,
    scope: ConflationScope,
    predicate: Option<&Value>,
) -> bool {
    if scope != ConflationScope::ReplaceableState {
        return false;
    }
    if !change.upsert {
        // Terminal removals (fills exiting filter, deletes) are safety-critical.
        return true;
    }
    if let Some(pred) = predicate {
        if predicate_matches_body(pred, &change.body) {
            return true;
        }
    }
    body_indicates_critical(&change.body)
}

fn predicate_matches_body(pred: &Value, body: &str) -> bool {
    let Ok(doc) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    if let Some(field) = pred.get("field").and_then(Value::as_str) {
        let want = pred.get("equals");
        let ptr = if field.starts_with('/') {
            field
        } else {
            return false;
        };
        return doc.pointer(ptr) == want;
    }
    false
}

pub(crate) fn body_indicates_critical(body: &str) -> bool {
    if body.contains("\"status\":\"FILLED\"")
        || body.contains("\"status\": \"FILLED\"")
        || body.contains("\"CANCELED\"")
        || body.contains("\"REJECTED\"")
    {
        return true;
    }
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    if v.get("critical").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    let status = v
        .get("status")
        .or_else(|| v.get("data").and_then(|d| d.get("status")))
        .and_then(Value::as_str)
        .map(|s| s.to_ascii_uppercase());
    matches!(
        status.as_deref(),
        Some("FILLED")
            | Some("CANCELED")
            | Some("CANCELLED")
            | Some("REJECTED")
            | Some("REJECT")
            | Some("EXPIRED")
            | Some("DONE")
            | Some("RISK_ALERT")
            | Some("ALERT")
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn terminal_remove_is_critical_under_replaceable_scope() {
        let change = ChangeBody {
            offset: 1,
            upsert: false,
            delta: false,
            body: Arc::from(r#"{"reason":"FILTER_EXIT"}"#),
        };
        assert!(change_is_critical(
            &change,
            ConflationScope::ReplaceableState,
            None
        ));
    }

    #[test]
    fn working_tick_is_not_critical() {
        let change = ChangeBody {
            offset: 1,
            upsert: true,
            delta: false,
            body: Arc::from(r#"{"status":"WORKING","price":101}"#),
        };
        assert!(!change_is_critical(
            &change,
            ConflationScope::ReplaceableState,
            None
        ));
    }

    #[test]
    fn fill_status_is_critical() {
        let change = ChangeBody {
            offset: 2,
            upsert: true,
            delta: false,
            body: Arc::from(r#"{"status":"FILLED","qty":10}"#),
        };
        assert!(change_is_critical(
            &change,
            ConflationScope::ReplaceableState,
            None
        ));
    }
}
