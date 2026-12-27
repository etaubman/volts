//! Construction-time validation and compact JSON encoding for published documents (T01, #155).
//!
//! Flat top-level objects (scalar values only) use a direct writer that matches
//! [`serde_json::to_string`] byte-for-byte. Nested or non-object payloads fall back to Serde.

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use serde::Serialize;
use serde_json::{Map, Value};

/// A document validated and encoded once at construction; wire text is immutable afterward.
#[derive(Debug, Clone)]
pub struct PreparedDocument {
    text: Arc<str>,
}

impl PreparedDocument {
    /// Parse-check `text` and wrap it for reuse across journal and fan-out paths.
    pub fn already_validated(text: Arc<str>) -> serde_json::Result<Self> {
        serde_json::from_str::<&serde_json::value::RawValue>(&text)?;
        Ok(Self { text })
    }

    /// Encode `value` once. Output is valid JSON by construction (no re-parse on the hot path).
    pub fn from_value(value: &Value, specialized: bool) -> serde_json::Result<Self> {
        let text = if specialized {
            if let Value::Object(map) = value {
                match prepared_flat_text(map) {
                    Some(text) => text,
                    None => serde_json::to_string(value)?,
                }
            } else {
                encode_compact_json(value, specialized)?
            }
        } else {
            encode_compact_json(value, specialized)?
        };
        Ok(Self { text: text.into() })
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn into_arc(self) -> Arc<str> {
        self.text
    }

    pub fn arc(&self) -> Arc<str> {
        Arc::clone(&self.text)
    }
}

thread_local! {
    static FLAT_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static FLAT_ENCODING: Cell<bool> = const { Cell::new(false) };
}

/// Whether every value in a JSON object is a scalar (string, number, bool, or null).
pub fn is_flat_json_object(value: &Value) -> bool {
    value.as_object().is_some_and(|m| m.values().all(is_scalar))
}

fn is_scalar(v: &Value) -> bool {
    matches!(
        v,
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)
    )
}

/// Compact JSON encoding for an object map without wrapping it in [`Value::Object`].
pub fn encode_compact_object(
    map: &Map<String, Value>,
    specialized: bool,
) -> serde_json::Result<String> {
    if specialized {
        if let Some(text) = try_encode_flat_object(map) {
            return Ok(text);
        }
    }
    serde_json::to_string(map)
}

/// Compact JSON encoding. When `specialized` is true and `value` is a flat object, use the
/// direct object writer; otherwise delegate to Serde (same as `specialized == false`).
pub fn encode_compact_json(value: &Value, specialized: bool) -> serde_json::Result<String> {
    if let Value::Object(map) = value {
        return encode_compact_object(map, specialized);
    }
    serde_json::to_string(value)
}

/// Oracle encoding for parity tests and A/B baselines.
pub fn encode_reference(value: &impl Serialize) -> serde_json::Result<String> {
    serde_json::to_string(value)
}

fn write_flat(map: &Map<String, Value>, out: &mut Vec<u8>) -> bool {
    out.clear();
    out.push(b'{');
    let mut first = true;
    for (key, val) in map {
        if !is_scalar(val) {
            out.clear();
            return false;
        }
        if !first {
            out.push(b',');
        } else {
            first = false;
        }
        if serde_json::to_writer(&mut *out, key).is_err() {
            out.clear();
            return false;
        }
        out.push(b':');
        if serde_json::to_writer(&mut *out, val).is_err() {
            out.clear();
            return false;
        }
    }
    out.push(b'}');
    true
}

fn try_encode_flat_object(map: &Map<String, Value>) -> Option<String> {
    let mut out = Vec::new();
    if !write_flat(map, &mut out) {
        return None;
    }
    String::from_utf8(out).ok()
}

fn prepared_flat_text(map: &Map<String, Value>) -> Option<String> {
    if FLAT_ENCODING.with(Cell::get) {
        return None;
    }
    FLAT_ENCODING.with(|flag| flag.set(true));
    let encoded = FLAT_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.capacity() > 4096 {
            *buf = Vec::new();
        } else {
            buf.clear();
        }
        if !write_flat(map, &mut buf) {
            return None;
        }
        String::from_utf8(std::mem::take(&mut *buf)).ok()
    });
    FLAT_ENCODING.with(|flag| flag.set(false));
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn assert_parity(value: &Value) {
        let reference = encode_reference(value).unwrap();
        let specialized = encode_compact_json(value, true).unwrap();
        assert_eq!(
            specialized, reference,
            "specialized != reference for {value}"
        );
        assert_parity_modes(value, &reference);
    }

    fn assert_parity_modes(value: &Value, reference: &str) {
        let generic = encode_compact_json(value, false).unwrap();
        assert_eq!(generic, reference, "generic != reference");
        let prep = PreparedDocument::from_value(value, true).unwrap();
        assert_eq!(prep.as_str(), reference);
        let prep_off = PreparedDocument::from_value(value, false).unwrap();
        assert_eq!(prep_off.as_str(), reference);
    }

    #[test]
    fn encode_compact_object_matches_value_path() {
        let map = json!({"a": 1, "b": "x"}).as_object().unwrap().clone();
        for specialized in [false, true] {
            let via_value = encode_compact_json(&Value::Object(map.clone()), specialized).unwrap();
            let direct = encode_compact_object(&map, specialized).unwrap();
            assert_eq!(direct, via_value);
        }
    }

    #[test]
    fn flat_empty_and_scalars() {
        assert_parity(&json!({}));
        assert_parity(&json!({"a": null, "b": true, "c": false, "n": 0, "f": -1.5}));
        assert_parity(&json!({"orderId": "K", "qty": 42, "px": 1.25e3}));
    }

    #[test]
    fn flat_strings_escaped_and_unicode() {
        assert_parity(&json!({
            "q": "a\"b\\c",
            "u": "\u{e9}\u{1f600}",
            "ctl": "a\u{0001}b",
            "tab": "x\ty",
        }));
    }

    #[test]
    fn nested_and_arrays_use_generic_path() {
        let nested = json!({"a": 1, "inner": {"x": 2}});
        assert!(!is_flat_json_object(&nested));
        assert_parity(&nested);
        let array = json!({"tags": ["a", "b"], "n": 1});
        assert!(!is_flat_json_object(&array));
        assert_parity(&array);
    }

    #[test]
    fn non_object_payloads() {
        assert_parity(&json!(7));
        assert_parity(&json!([1, null, "x"]));
        assert_parity(&json!("plain"));
    }

    #[test]
    fn number_edge_cases() {
        assert_parity(&json!({
            "big": 9007199254740991_i64,
            "small": -0.0,
            "frac": 0.30000000000000004,
        }));
    }

    #[test]
    fn large_flat_merge_shape() {
        let mut map = serde_json::Map::new();
        for i in 0..80 {
            map.insert(format!("f{i:02}"), json!(format!("v{i}")));
        }
        map.insert("orderId".into(), json!("K"));
        assert_parity(&Value::Object(map));
    }

    #[test]
    fn already_validated_rejects_bad_text() {
        assert!(PreparedDocument::already_validated("not json".into()).is_err());
        assert!(PreparedDocument::already_validated("{".into()).is_err());
        let ok = PreparedDocument::already_validated(r#"{"a":1}"#.into()).unwrap();
        assert_eq!(ok.as_str(), r#"{"a":1}"#);
    }

    #[test]
    fn prepared_scratch_is_owned_and_resets_after_fallback() {
        let wide = {
            let mut map = serde_json::Map::new();
            for i in 0..200 {
                map.insert(format!("k{i:03}"), json!(format!("{}", "x".repeat(24))));
            }
            Value::Object(map)
        };
        let escaped = json!({"q": "a\"b\\c", "u": "\u{e9}"});
        let nested = json!({"inner": {"x": 1}});
        let flat = json!({"n": 42, "s": "ok"});

        let mut retained: Vec<PreparedDocument> = Vec::new();
        for i in 0..32 {
            let value = match i % 4 {
                0 => &flat,
                1 => &wide,
                2 => &escaped,
                _ => &nested,
            };
            let specialized = value.as_object().is_some_and(|m| m.values().all(is_scalar));
            let prep = PreparedDocument::from_value(value, specialized).unwrap();
            let bytes = prep.as_str().as_bytes().to_vec();
            retained.push(prep);
            let idx = retained.len() - 1;
            assert_eq!(
                retained[idx].as_str().as_bytes(),
                bytes.as_slice(),
                "retained document bytes changed after iteration {i}"
            );
        }
        for (i, prep) in retained.iter().enumerate() {
            assert!(
                !prep.as_str().is_empty(),
                "document {i} must remain readable after scratch churn"
            );
        }
    }
}
