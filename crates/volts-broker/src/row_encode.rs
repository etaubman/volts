//! Owner-local flat row JSON encoding with a guarded shape cache (F17.3 P2).
//!
//! Produces the same compact text as [`volts_model::encode_compact_object`] for flat
//! scalar objects, using a bounded scratch buffer and reusable key prefixes.

use std::sync::Arc;

use serde_json::{Map, Value};
use volts_model::encode_compact_object;

use crate::runtime_tuning::prepared_doc_enabled;
use crate::wire_pool::{acquire, freeze_utf8};

const MAX_SHAPES: usize = 32;
const MAX_SHAPE_CACHE_BYTES: usize = 16 * 1024;
const MAX_SCRATCH_CAPACITY: usize = 64 * 1024;

#[derive(Clone)]
struct FlatShapeEntry {
    keys: Arc<[String]>,
    key_prefixes: Arc<[Arc<str>]>,
    prefix_bytes: usize,
}

/// Per-owner encoder state: shape cache and scratch retention cap.
#[derive(Default)]
pub(crate) struct RowEncoder {
    shapes: Vec<FlatShapeEntry>,
    shape_bytes: usize,
    last_capacity_hint: usize,
}

impl RowEncoder {
    pub(crate) fn encode_object(
        &mut self,
        map: &Map<String, Value>,
        capacity_hint: usize,
    ) -> Arc<str> {
        let specialized = prepared_doc_enabled();
        if specialized && map_is_flat(map) {
            if let Some(text) = self.try_encode_flat(map, capacity_hint) {
                return text;
            }
        }
        encode_reference_arc(map, specialized)
    }

    fn try_encode_flat(
        &mut self,
        map: &Map<String, Value>,
        capacity_hint: usize,
    ) -> Option<Arc<str>> {
        let keys: Vec<&str> = map.keys().map(String::as_str).collect();
        let hint = capacity_hint
            .max(self.last_capacity_hint)
            .min(MAX_SCRATCH_CAPACITY);
        if let Some(entry) = self.find_shape(&keys).cloned() {
            if let Some(text) = self.write_flat(map, &entry, hint) {
                self.last_capacity_hint = text.len().min(MAX_SCRATCH_CAPACITY);
                return Some(text);
            }
        }
        let text = self.write_flat_uncached(map, hint)?;
        self.maybe_remember_shape(map, &keys);
        self.last_capacity_hint = text.len().min(MAX_SCRATCH_CAPACITY);
        Some(text)
    }

    fn find_shape(&self, keys: &[&str]) -> Option<&FlatShapeEntry> {
        self.shapes.iter().find(|e| shape_keys_match(&e.keys, keys))
    }

    fn write_flat(
        &mut self,
        map: &Map<String, Value>,
        entry: &FlatShapeEntry,
        capacity_hint: usize,
    ) -> Option<Arc<str>> {
        if !shape_keys_match(
            &entry.keys,
            &map.keys().map(String::as_str).collect::<Vec<_>>(),
        ) {
            return None;
        }
        let mut out = acquire(capacity_hint.clamp(64, MAX_SCRATCH_CAPACITY));
        out.push(b'{');
        for (idx, key) in entry.keys.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            out.extend_from_slice(entry.key_prefixes[idx].as_bytes());
            let val = map.get(key)?;
            if !is_scalar(val) {
                release_scratch(out);
                return None;
            }
            serde_json::to_writer(&mut out, val).ok()?;
        }
        out.push(b'}');
        Some(freeze_utf8(out, "{}"))
    }

    fn write_flat_uncached(
        &mut self,
        map: &Map<String, Value>,
        capacity_hint: usize,
    ) -> Option<Arc<str>> {
        let mut out = acquire(capacity_hint.clamp(64, MAX_SCRATCH_CAPACITY));
        out.push(b'{');
        let mut first = true;
        for (key, val) in map {
            if !is_scalar(val) {
                release_scratch(out);
                return None;
            }
            if !first {
                out.push(b',');
            } else {
                first = false;
            }
            serde_json::to_writer(&mut out, key).ok()?;
            out.push(b':');
            serde_json::to_writer(&mut out, val).ok()?;
        }
        out.push(b'}');
        Some(freeze_utf8(out, "{}"))
    }

    fn maybe_remember_shape(&mut self, map: &Map<String, Value>, keys: &[&str]) {
        if keys.len() > 128 {
            return;
        }
        let mut prefixes = Vec::with_capacity(keys.len());
        let mut prefix_bytes = 0usize;
        for key in keys {
            let mut frag = Vec::new();
            if serde_json::to_writer(&mut frag, key).is_err() {
                return;
            }
            frag.push(b':');
            prefix_bytes = prefix_bytes.saturating_add(frag.len());
            let Some(s) = std::str::from_utf8(&frag).ok() else {
                return;
            };
            prefixes.push(Arc::<str>::from(s));
        }
        let owned_keys: Arc<[String]> =
            Arc::from(keys.iter().map(|k| (*k).to_string()).collect::<Vec<_>>());
        if !map.keys().eq(owned_keys.iter()) {
            return;
        }
        let entry = FlatShapeEntry {
            keys: owned_keys,
            key_prefixes: Arc::from(prefixes),
            prefix_bytes,
        };
        let add_bytes = entry.keys.iter().map(|k| k.len()).sum::<usize>() + entry.prefix_bytes;
        while self.shapes.len() >= MAX_SHAPES
            || self.shape_bytes.saturating_add(add_bytes) > MAX_SHAPE_CACHE_BYTES
        {
            if self.pop_oldest_shape().is_none() {
                return;
            }
        }
        if self.shapes.len() < MAX_SHAPES && self.shape_bytes + add_bytes <= MAX_SHAPE_CACHE_BYTES {
            self.shape_bytes += add_bytes;
            self.shapes.push(entry);
        }
    }

    fn pop_oldest_shape(&mut self) -> Option<()> {
        let removed = self.shapes.remove(0);
        let bytes = removed.keys.iter().map(|k| k.len()).sum::<usize>() + removed.prefix_bytes;
        self.shape_bytes = self.shape_bytes.saturating_sub(bytes);
        Some(())
    }

    #[cfg(test)]
    pub(crate) fn shape_count(&self) -> usize {
        self.shapes.len()
    }

    #[cfg(test)]
    pub(crate) fn shape_cache_bytes(&self) -> usize {
        self.shape_bytes
    }
}

fn shape_keys_match(stored: &[String], keys: &[&str]) -> bool {
    stored.len() == keys.len() && stored.iter().zip(keys).all(|(a, b)| a == *b)
}

fn map_is_flat(map: &Map<String, Value>) -> bool {
    map.values().all(is_scalar)
}

fn is_scalar(v: &Value) -> bool {
    matches!(
        v,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)
    )
}

fn release_scratch(buf: Vec<u8>) {
    crate::wire_pool::release(buf);
}

fn encode_reference_arc(map: &Map<String, Value>, specialized: bool) -> Arc<str> {
    encode_compact_object(map, specialized)
        .unwrap_or_else(|_| "{}".into())
        .into()
}

/// Reference compact encoding for parity tests and fallback.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn encode_reference_text(map: &Map<String, Value>) -> String {
    encode_compact_object(map, prepared_doc_enabled()).unwrap_or_else(|_| "{}".into())
}

thread_local! {
    static LANE_ROW_ENCODER: std::cell::RefCell<RowEncoder> =
        std::cell::RefCell::new(RowEncoder::default());
}

impl RowEncoder {
    pub(crate) fn with_lane_encoder<R>(f: impl FnOnce(&mut Self) -> R) -> R {
        LANE_ROW_ENCODER.with(|cell| f(&mut cell.borrow_mut()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn assert_parity(map: Map<String, Value>, hint: usize) {
        let reference = encode_reference_text(&map);
        let mut enc = RowEncoder::default();
        for _ in 0..3 {
            let fast = enc.encode_object(&map, hint);
            assert_eq!(fast.as_ref(), reference.as_str(), "map={map:?}");
        }
    }

    #[test]
    fn flat_parity_repeated_and_escapes() {
        assert_parity(Map::new(), 0);
        let mut m = Map::new();
        m.insert("a".into(), json!("x\"y\\z"));
        m.insert("b".into(), json!("\u{e9}"));
        m.insert("n".into(), json!(-0.0));
        m.insert("orderId".into(), json!("K"));
        assert_parity(m, 64);
    }

    #[test]
    fn flat_parity_long_keys_and_numbers() {
        let mut m = Map::new();
        m.insert("k".repeat(200), json!(1));
        m.insert("orderId".into(), json!("K"));
        m.insert("filled".into(), json!("0"));
        m.insert("status".into(), json!("NEW"));
        m.insert("region".into(), json!("EMEA"));
        assert_parity(m, 512);
    }

    #[test]
    fn nested_and_partial_use_reference_via_merge() {
        let nested = json!({"a": 1, "inner": {"x": 2}})
            .as_object()
            .unwrap()
            .clone();
        let reference = encode_reference_text(&nested);
        let mut enc = RowEncoder::default();
        let fast = enc.encode_object(&nested, 0);
        assert_eq!(fast.as_ref(), reference);
    }

    #[test]
    fn shape_cache_bounds_under_key_churn() {
        let mut enc = RowEncoder::default();
        for i in 0..500 {
            let mut m = Map::new();
            m.insert(format!("f{i}"), json!(i));
            m.insert("orderId".into(), json!("K"));
            let _ = enc.encode_object(&m, 128);
        }
        assert!(enc.shape_count() <= MAX_SHAPES);
        assert!(enc.shape_cache_bytes() <= MAX_SHAPE_CACHE_BYTES);
    }

    #[test]
    fn shape_hit_requires_exact_key_equality() {
        let mut enc = RowEncoder::default();
        let mut a = Map::new();
        a.insert("alpha".into(), json!(1));
        let _ = enc.encode_object(&a, 0);
        let mut b = Map::new();
        b.insert("beta".into(), json!(1));
        let tb = enc.encode_object(&b, 0);
        assert_eq!(tb.as_ref(), encode_reference_text(&b));
        let mut c = Map::new();
        c.insert("alpha".into(), json!(9));
        let tc = enc.encode_object(&c, 0);
        assert_eq!(tc.as_ref(), encode_reference_text(&c));
    }
}
