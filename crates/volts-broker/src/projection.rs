//! Negotiated top-level field projection for subscriptions (`SUBSCRIBE` `select`).

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::doc::{Prior, StoredDoc};

/// Interned top-level field sequence for one negotiated `select`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ShapeId(u32);

impl ShapeId {
    pub(crate) const NONE: Self = Self(u32::MAX);
}

#[derive(Default)]
pub(crate) struct ShapeRegistry {
    by_keys: std::collections::HashMap<Arc<[String]>, ShapeId>,
    next: u32,
}

impl ShapeRegistry {
    pub(crate) fn intern(&mut self, select: &FieldSelect) -> ShapeId {
        let key: Arc<[String]> = Arc::from(select.field_keys());
        if let Some(&id) = self.by_keys.get(&key) {
            return id;
        }
        let id = ShapeId(self.next);
        self.next += 1;
        self.by_keys.insert(key, id);
        id
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum EncodeKind {
    Full,
    Delta,
}

/// Per-mutation reuse of encoded projected bodies (full upsert or delta).
#[derive(Default)]
pub(crate) struct ShapeEncodeCache {
    entries: Vec<(ShapeId, EncodeKind, Arc<str>)>,
    bytes: usize,
}

const CACHE_MAX_ENTRIES: usize = 16;
const CACHE_MAX_BYTES: usize = 64 * 1024;

impl ShapeEncodeCache {
    pub(crate) fn get(&self, shape: ShapeId, delta: bool) -> Option<Arc<str>> {
        let kind = if delta {
            EncodeKind::Delta
        } else {
            EncodeKind::Full
        };
        self.entries
            .iter()
            .find(|(s, k, _)| *s == shape && *k == kind)
            .map(|(_, _, b)| b.clone())
    }

    pub(crate) fn put(&mut self, shape: ShapeId, delta: bool, body: Arc<str>) {
        let kind = if delta {
            EncodeKind::Delta
        } else {
            EncodeKind::Full
        };
        if let Some(slot) = self
            .entries
            .iter_mut()
            .find(|(s, k, _)| *s == shape && *k == kind)
        {
            self.bytes = self.bytes.saturating_sub(slot.2.len());
            slot.2 = body;
            self.bytes += slot.2.len();
            return;
        }
        let len = body.len();
        while self.entries.len() >= CACHE_MAX_ENTRIES
            || self.bytes.saturating_add(len) > CACHE_MAX_BYTES
        {
            if self.pop_oldest().is_none() {
                break;
            }
        }
        if self.entries.len() < CACHE_MAX_ENTRIES && self.bytes + len <= CACHE_MAX_BYTES {
            self.bytes += len;
            self.entries.push((shape, kind, body));
        }
    }

    fn pop_oldest(&mut self) -> Option<()> {
        if self.entries.is_empty() {
            return None;
        }
        let removed = self.entries.remove(0);
        self.bytes = self.bytes.saturating_sub(removed.2.len());
        Some(())
    }
}

#[cfg(test)]
pub(crate) static PROJECTION_BODY_ENCODES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn reset_projection_encode_count() -> usize {
    PROJECTION_BODY_ENCODES.swap(0, std::sync::atomic::Ordering::Relaxed)
}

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

    /// Field keys in wire projection order (includes `orderId` when negotiated).
    pub(crate) fn field_keys(&self) -> &[String] {
        &self.keys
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
        #[cfg(test)]
        PROJECTION_BODY_ENCODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let projected = self.project_value(&doc.value);
        serde_json::to_string(&projected)
            .unwrap_or_else(|_| "{}".into())
            .into()
    }

    /// Changed fields for a delta, honoring projection and `orderId` semantics.
    pub fn write_delta(&self, prior: &Prior, new: &StoredDoc, out: &mut Vec<u8>) -> bool {
        #[cfg(test)]
        PROJECTION_BODY_ENCODES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
    fn shape_encode_cache_reuses_per_shape() {
        reset_projection_encode_count();
        let mut registry = ShapeRegistry::default();
        let sel_a = FieldSelect::negotiate(&["/symbol".into(), "/quantity".into()], true).unwrap();
        let sel_b = FieldSelect::negotiate(&["/symbol".into()], true).unwrap();
        let shape_a = registry.intern(&sel_a);
        let shape_b = registry.intern(&sel_b);
        assert_ne!(shape_a, shape_b);
        assert_eq!(registry.intern(&sel_a), shape_a);

        let row = volts_model::OrderRow {
            key: "k".into(),
            ..Default::default()
        };
        let mut row_enc = crate::row_encode::RowEncoder::default();
        let (doc_v1, _) = crate::doc::merge(
            "k",
            &row,
            None,
            Some(json!({
                "orderId": "k",
                "symbol": "AAA",
                "quantity": 10,
                "notes": "x",
            })),
            &mut row_enc,
        );
        let (doc_v2, prior) = crate::doc::merge(
            "k",
            &row,
            Some(doc_v1),
            Some(json!({"quantity": 11})),
            &mut row_enc,
        );
        let mut cache = ShapeEncodeCache::default();
        let full = cache.get(shape_a, false).unwrap_or_else(|| {
            let body = sel_a.project_text(&doc_v2);
            cache.put(shape_a, false, body.clone());
            body
        });
        for _ in 0..128 {
            let hit = cache.get(shape_a, false).expect("cached full body");
            assert!(Arc::ptr_eq(&hit, &full));
        }
        assert_eq!(reset_projection_encode_count(), 1);
        reset_projection_encode_count();

        let mut data = Vec::new();
        let delta = cache.get(shape_a, true).unwrap_or_else(|| {
            assert!(sel_a.write_delta(&prior, &doc_v2, &mut data));
            let body: Arc<str> = String::from_utf8(data).unwrap().into();
            cache.put(shape_a, true, body.clone());
            body
        });
        for _ in 0..64 {
            let hit = cache.get(shape_a, true).expect("cached delta");
            assert!(Arc::ptr_eq(&hit, &delta));
        }
        assert_eq!(reset_projection_encode_count(), 1);
        let _ = shape_b;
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
