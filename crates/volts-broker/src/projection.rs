//! Negotiated top-level field projection for subscriptions (`SUBSCRIBE` `select`).

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::doc::{Prior, StoredDoc};

const ORDER_ID: &str = "orderId";

/// Accepted top-level fields for one subscription, in wire order for echoes.
#[derive(Debug, Clone)]
pub(crate) struct FieldSelect {
    keys: Arc<[String]>,
    echo: Arc<[String]>,
}

impl FieldSelect {
    /// Parse client paths (`/qty`, `qty`). Top-level fields only; nested paths are unsupported.
    pub fn negotiate(requested: &[String], strict: bool) -> Result<Self, String> {
        if requested.is_empty() {
            return Err("select must name at least one field".into());
        }
        let mut keys = Vec::with_capacity(requested.len() + 1);
        let mut echo = Vec::with_capacity(requested.len() + 1);
        let mut seen = std::collections::BTreeSet::new();
        for raw in requested {
            let key = parse_top_level_path(raw)?;
            if !seen.insert(key.clone()) {
                continue;
            }
            echo.push(normalize_echo_path(raw, &key));
            if key != ORDER_ID {
                keys.push(key);
            }
        }
        if keys.is_empty() && !seen.contains(ORDER_ID) {
            return Err(if strict {
                "select did not name any supported top-level field".into()
            } else {
                "select must include at least one field besides orderId".into()
            });
        }
        if !seen.contains(ORDER_ID) {
            keys.insert(0, ORDER_ID.to_string());
            echo.insert(0, format!("/{ORDER_ID}"));
        }
        Ok(Self {
            keys: keys.into(),
            echo: echo.into(),
        })
    }

    pub fn echo_paths(&self) -> &[String] {
        &self.echo
    }

    pub fn includes(&self, key: &str) -> bool {
        key == ORDER_ID || self.keys.iter().any(|k| k == key)
    }

    pub fn project_value(&self, full: &Value) -> Value {
        let Some(map) = full.as_object() else {
            return Value::Object(Map::new());
        };
        let mut out = Map::new();
        for key in self.keys.iter() {
            if let Some(v) = map.get(key) {
                out.insert(key.clone(), v.clone());
            }
        }
        if !out.contains_key(ORDER_ID) {
            if let Some(v) = map.get(ORDER_ID) {
                out.insert(ORDER_ID.to_string(), v.clone());
            }
        }
        Value::Object(out)
    }

    pub fn project_text(&self, doc: &StoredDoc) -> Arc<str> {
        let projected = self.project_value(&doc.value);
        serde_json::to_string(&projected)
            .unwrap_or_else(|_| "{}".into())
            .into()
    }

    /// Changed fields for a delta, honoring projection and `orderId` semantics.
    pub fn write_delta(&self, prior: &Prior, new: &StoredDoc, out: &mut Vec<u8>) -> bool {
        prior.write_delta_json(new, Some(self), out).is_ok()
    }
}

fn parse_top_level_path(raw: &str) -> Result<String, String> {
    let t = raw.trim();
    if t.is_empty() {
        return Err("select paths must be non-empty".into());
    }
    let path = t.strip_prefix('/').unwrap_or(t);
    if path.is_empty() || path.contains('/') {
        return Err(format!(
            "unsupported select path {raw:?}: only top-level fields like \"/symbol\" are supported"
        ));
    }
    if path.starts_with(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '$') {
        return Err(format!("invalid select field name {raw:?}"));
    }
    Ok(path.to_string())
}

fn normalize_echo_path(raw: &str, key: &str) -> String {
    if raw.trim().starts_with('/') {
        format!("/{key}")
    } else {
        key.to_string()
    }
}

/// Rewrite the `data` object of a serialized UPSERT tail (`upsert_body` / `upsert_body_raw`).
pub(crate) fn rewrite_upsert_data(body: &str, data_json: &str) -> Arc<str> {
    let Some(idx) = body.find("\"data\":") else {
        return body.into();
    };
    let mut out = String::with_capacity(body.len() + data_json.len());
    out.push_str(&body[..idx + 7]);
    out.push_str(data_json);
    out.push('}');
    out.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn negotiate_dedupes_and_injects_order_id() {
        let sel = FieldSelect::negotiate(&["/qty".into(), "qty".into()], true).unwrap();
        assert_eq!(sel.echo_paths(), ["/orderId", "/qty"]);
    }

    #[test]
    fn strict_rejects_nested_paths() {
        assert!(FieldSelect::negotiate(&["/a/b".into()], true).is_err());
    }

    #[test]
    fn projection_drops_unselected_fields() {
        let sel = FieldSelect::negotiate(&["/symbol".into(), "/quantity".into()], true).unwrap();
        let full = json!({
            "orderId": "K1",
            "symbol": "AAA",
            "quantity": 10,
            "notes": "x".repeat(4096)
        });
        let cut = sel.project_value(&full);
        assert_eq!(cut["symbol"], "AAA");
        assert_eq!(cut["quantity"], 10);
        assert_eq!(cut["orderId"], "K1");
        assert!(cut.get("notes").is_none());
        assert!(serde_json::to_string(&cut).unwrap().len() < 120);
    }

    /// `cargo test --release -p volts-broker --lib field_select -- --ignored --nocapture projection_bytes`
    #[test]
    #[ignore]
    fn projection_bytes() {
        let sel = FieldSelect::negotiate(&["symbol".into(), "quantity".into()], true).unwrap();
        let full = json!({
            "orderId": "K1",
            "symbol": "AAA",
            "quantity": 10,
            "notes": "x".repeat(4096),
        });
        let full_bytes = serde_json::to_string(&full).unwrap().len();
        let cut_bytes = serde_json::to_string(&sel.project_value(&full))
            .unwrap()
            .len();
        println!("field_select: full {full_bytes} bytes, projected {cut_bytes} bytes");
        assert!(cut_bytes < full_bytes / 10);
    }
}
