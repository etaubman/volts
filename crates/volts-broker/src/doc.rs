//! The delivered document of a live key, and what a publish does to it.
//!
//! A publish that amends some fields of a large document is applied in place: the replaced
//! fields are set aside, which is all that filters and deltas need of the previous version,
//! and the new text is spliced from the old one. The first such publish after a full one, and
//! everything else, builds a new document.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value};
use volts_model::{json_field, FieldRef, FieldSource, OrderRow, RowDoc};

use crate::projection::FieldSelect;
#[cfg(test)]
use crate::row_encode::encode_reference_text;
use crate::row_encode::RowEncoder;

/// Documents whose text is shorter than this are rebuilt rather than amended.
const AMEND_MIN_BYTES: usize = 1_024;

const ROW_FIELDS: [&str; 4] = ["orderId", "filled", "status", "region"];

fn document_text(map: &Map<String, Value>, enc: &mut RowEncoder, capacity_hint: usize) -> Arc<str> {
    enc.encode_object(map, capacity_hint)
}

/// A key's latest delivered document: parsed (filters, deltas, views) and as the compact
/// JSON that was journaled and fanned out, which snapshot rows splice instead of
/// re-encoding the document.
#[derive(Debug, Clone)]
pub(crate) struct StoredDoc {
    pub value: Arc<Value>,
    pub text: Arc<str>,
    /// Where each top-level member ends in `text`. Recorded once a large document has been
    /// amended, so that further amendments can be spliced.
    member_ends: Option<Arc<[u32]>>,
}

impl StoredDoc {
    /// `text` must be `value` encoded.
    pub fn restored(value: Value, text: Arc<str>) -> Self {
        Self {
            value: Arc::new(value),
            text,
            member_ends: None,
        }
    }

    fn encode(map: Map<String, Value>, enc: &mut RowEncoder, capacity_hint: usize) -> Self {
        let value = Arc::new(Value::Object(map));
        let text = document_text(value.as_object().unwrap(), enc, capacity_hint);
        Self {
            value: Arc::clone(&value),
            text,
            member_ends: None,
        }
    }

    /// Like [`Self::encode`], for a document of about `bytes` that amendments are arriving for.
    fn encode_members(map: Map<String, Value>, bytes: usize, enc: &mut RowEncoder) -> Self {
        if bytes < AMEND_MIN_BYTES {
            return Self::encode(map, enc, bytes);
        }
        let mut text = Text::with_capacity(bytes, map.len());
        for (k, v) in &map {
            text.member(k, v);
        }
        text.store(Arc::new(Value::Object(map)))
    }
}

/// A compact JSON object being written member by member.
struct Text {
    out: Vec<u8>,
    ends: Vec<u32>,
}

impl Text {
    fn with_capacity(bytes: usize, members: usize) -> Self {
        Self {
            out: Vec::with_capacity(bytes + 256),
            ends: Vec::with_capacity(members),
        }
    }

    fn next(&mut self) {
        self.out
            .push(if self.ends.is_empty() { b'{' } else { b',' });
    }

    fn end(&mut self) {
        self.ends.push(self.out.len() as u32);
    }

    fn member(&mut self, key: &str, value: &Value) {
        self.next();
        let _ = serde_json::to_writer(&mut self.out, key);
        self.out.push(b':');
        let _ = serde_json::to_writer(&mut self.out, value);
        self.end();
    }

    fn encoded_member(&mut self, text: &str) {
        self.next();
        self.out.extend_from_slice(text.as_bytes());
        self.end();
    }

    fn store(mut self, value: Arc<Value>) -> StoredDoc {
        if self.ends.is_empty() {
            self.out.push(b'{');
        }
        self.out.push(b'}');
        let amendable = self.out.len() >= AMEND_MIN_BYTES;
        StoredDoc {
            value,
            text: String::from_utf8(self.out)
                .unwrap_or_else(|_| "null".into())
                .into(),
            member_ends: amendable.then(|| self.ends.into()),
        }
    }
}

/// Fields an amendment replaced, with their previous values (`None`: absent).
type Replaced = BTreeMap<String, Option<Value>>;

/// The previous version of a document that was just replaced, amended or removed.
#[derive(Debug)]
pub(crate) enum Prior {
    Absent,
    Whole(StoredDoc),
    /// The new version with these fields put back.
    Amended {
        replaced: Replaced,
        text: Arc<str>,
        member_ends: Option<Arc<[u32]>>,
    },
}

/// Which document members changed on the last write (E10).
#[derive(Debug, Clone, Copy)]
pub(crate) enum IndexTouch<'a> {
    All,
    Amend(&'a Replaced),
}

impl<'a> IndexTouch<'a> {
    pub fn from_prior(prior: &'a Prior) -> Self {
        match prior {
            Prior::Amended { replaced, .. } => Self::Amend(replaced),
            _ => Self::All,
        }
    }

    pub fn touches_path(self, path: &[String]) -> bool {
        match self {
            Self::All => true,
            Self::Amend(map) => path.first().is_none_or(|p| map.contains_key(p)),
        }
    }
}

impl Prior {
    pub(crate) fn amended_keys(&self) -> Option<&Replaced> {
        match self {
            Prior::Amended { replaced, .. } => Some(replaced),
            _ => None,
        }
    }

    /// The previous version for filters. `new` is the version that replaced it.
    pub fn image<'a>(&'a self, row: &'a OrderRow, new: Option<&'a StoredDoc>) -> PriorImage<'a> {
        let (doc, replaced) = match self {
            Prior::Absent => (None, None),
            Prior::Whole(old) => (Some(old), None),
            Prior::Amended { replaced, .. } => (new, Some(replaced)),
        };
        PriorImage {
            base: RowDoc {
                row,
                doc: doc.map(|d| d.value.as_ref()),
            },
            replaced,
        }
    }

    /// Fields of `new` that differ from the previous version (the key always included).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn delta(&self, new: &StoredDoc) -> Option<Value> {
        let mut out = Vec::new();
        self.write_delta_json(new, None, &mut out).ok()?;
        serde_json::from_slice(&out).ok()
    }

    /// Stream a compact JSON object of changed members into `out` without cloning unchanged values.
    pub fn write_delta_json(
        &self,
        new: &StoredDoc,
        select: Option<&FieldSelect>,
        out: &mut Vec<u8>,
    ) -> Result<(), ()> {
        let new = new.value.as_object().ok_or(())?;
        let include = |k: &str| select.is_none_or(|s| s.includes(k));
        out.push(b'{');
        let mut first = true;
        let mut member = |k: &str, v: &Value| -> Result<(), ()> {
            if !include(k) {
                return Ok(());
            }
            if !first {
                out.push(b',');
            } else {
                first = false;
            }
            serde_json::to_writer(&mut *out, k).map_err(|_| ())?;
            out.push(b':');
            serde_json::to_writer(&mut *out, v).map_err(|_| ())?;
            Ok(())
        };
        match self {
            Prior::Absent => return Err(()),
            Prior::Whole(old) => {
                let old = old.value.as_object().ok_or(())?;
                for (k, v) in new {
                    let old_v = old.get(k);
                    if k == "orderId" || old_v != Some(v) {
                        member(k, v)?;
                    }
                }
            }
            Prior::Amended { replaced, .. } => {
                for (k, old) in replaced {
                    let v = new.get(k).ok_or(())?;
                    if k == "orderId" || old.as_ref() != Some(v) {
                        member(k, v)?;
                    }
                }
            }
        }
        if first {
            return Err(());
        }
        out.push(b'}');
        Ok(())
    }

    /// Document at the snapshot cut (the state before this commit).
    pub(crate) fn at_cut(&self, new: Option<&StoredDoc>) -> Option<StoredDoc> {
        self.stored(new)
    }

    /// A copy of the previous version.
    pub fn stored(&self, new: Option<&StoredDoc>) -> Option<StoredDoc> {
        match self {
            Prior::Absent => None,
            Prior::Whole(old) => Some(old.clone()),
            Prior::Amended {
                replaced,
                text,
                member_ends,
            } => {
                let mut value = new?.value.as_ref().clone();
                put_back(&mut value, replaced.clone());
                Some(StoredDoc {
                    value: Arc::new(value),
                    text: text.clone(),
                    member_ends: member_ends.clone(),
                })
            }
        }
    }

    /// Undo the change: the previous version, given the one that replaced it.
    pub fn restore(self, new: Option<StoredDoc>) -> Option<StoredDoc> {
        match self {
            Prior::Absent => None,
            Prior::Whole(old) => Some(old),
            Prior::Amended {
                replaced,
                text,
                member_ends,
            } => {
                let mut value = new?.value;
                put_back(Arc::make_mut(&mut value), replaced);
                Some(StoredDoc {
                    value,
                    text,
                    member_ends,
                })
            }
        }
    }
}

fn put_back(doc: &mut Value, replaced: Replaced) {
    let Some(map) = doc.as_object_mut() else {
        return;
    };
    for (k, old) in replaced {
        match old {
            Some(v) => map.insert(k, v),
            None => map.remove(&k),
        };
    }
}

/// [`Prior::image`]: field access to a previous version.
pub(crate) struct PriorImage<'a> {
    pub base: RowDoc<'a>,
    replaced: Option<&'a Replaced>,
}

impl FieldSource for PriorImage<'_> {
    fn field(&self, path: &[String]) -> FieldRef<'_> {
        let of_row =
            matches!(path, [one] if ["key", "region", "status", "filled"].contains(&one.as_str()));
        if let (false, Some(replaced), [first, rest @ ..]) = (of_row, self.replaced, path) {
            match replaced.get(first) {
                Some(Some(old)) => return json_field(old, rest),
                Some(None) => return FieldRef::Missing,
                None => {}
            }
        }
        self.base.field(path)
    }
}

/// Delivered document after a publish to `key`: previous fields merged with the published
/// ones, SOW row fields authoritative.
pub(crate) fn merge(
    key: &str,
    row: &OrderRow,
    prev: Option<StoredDoc>,
    data: Option<Value>,
    enc: &mut RowEncoder,
) -> (StoredDoc, Prior) {
    let mut fields = match data {
        Some(Value::Object(new)) => new,
        // Not a document: it replaces what was there with the row alone.
        Some(_) => {
            let mut fields = Map::new();
            apply_row_fields(&mut fields, key, row);
            let new = StoredDoc::encode(fields, enc, 0);
            return (new, prev.map_or(Prior::Absent, Prior::Whole));
        }
        None => Map::new(),
    };
    apply_row_fields(&mut fields, key, row);
    let Some(prev) = prev else {
        return (StoredDoc::encode(fields, enc, 0), Prior::Absent);
    };
    let old = prev.value.as_object();
    // Both iterate in key order, so one pass over each finds a field that is kept.
    let mut new_keys = fields.keys();
    if old.is_none_or(|old| old.keys().all(|k| new_keys.any(|new| new == k))) {
        return (
            StoredDoc::encode(fields, enc, prev.text.len()),
            Prior::Whole(prev),
        );
    }
    let (prev, fields) = match amend(prev, fields) {
        Ok(amended) => return amended,
        Err(unchanged) => unchanged,
    };
    let mut merged = prev.value.as_object().cloned().unwrap_or_default();
    merged.extend(fields);
    let new = StoredDoc::encode_members(merged, prev.text.len(), enc);
    (new, Prior::Whole(prev))
}

pub(crate) fn apply_row_fields(map: &mut Map<String, Value>, key: &str, row: &OrderRow) {
    let [id, filled, status, region] = ROW_FIELDS.map(String::from);
    map.insert(id, Value::String(key.to_string()));
    map.insert(filled, Value::String(row.filled_qty().to_string()));
    map.insert(status, Value::String(row.status.clone()));
    map.insert(region, Value::String(row.region.clone()));
}

/// Apply `fields` to `prev` in place, or hand both back when it is small or shared.
#[allow(clippy::type_complexity)]
fn amend(
    mut prev: StoredDoc,
    fields: Map<String, Value>,
) -> Result<(StoredDoc, Prior), (StoredDoc, Map<String, Value>)> {
    let Some(ends) = prev.member_ends.take() else {
        return Err((prev, fields));
    };
    let Some(map) = Arc::get_mut(&mut prev.value).and_then(Value::as_object_mut) else {
        prev.member_ends = Some(ends);
        return Err((prev, fields));
    };
    let replaced: Replaced = fields
        .into_iter()
        .map(|(k, v)| {
            let old = map.insert(k.clone(), v);
            (k, old)
        })
        .collect();
    let new = splice(map, &replaced, &prev.text, &ends).store(prev.value);
    let prior = Prior::Amended {
        replaced,
        text: prev.text,
        member_ends: Some(ends),
    };
    Ok((new, prior))
}

/// Encode `map`, copying the members that `replaced` left alone from the previous `text`.
/// Both maps iterate in key order.
/// Encode `map`, copying the members that `replaced` left alone from the previous `text`.
/// Both maps iterate in key order.
fn splice(map: &Map<String, Value>, replaced: &Replaced, text: &str, ends: &[u32]) -> Text {
    let mut out = Text::with_capacity(text.len(), map.len());
    let mut replaced = replaced.iter().peekable();
    // Members start after `{` or the `,` that follows the previous one.
    let mut start = 1;
    let mut ends = ends.iter();
    for (key, value) in map {
        let old = replaced.next_if(|(k, _)| *k == key).map(|(_, old)| old);
        let member = if matches!(old, Some(None)) {
            None
        } else {
            ends.next().and_then(|&end| {
                let member = text.get(start..end as usize);
                start = end as usize + 1;
                member
            })
        };
        match (old, member) {
            (None, Some(member)) => out.encoded_member(member),
            _ => out.member(key, value),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use volts_model::Filter;

    fn enc() -> RowEncoder {
        RowEncoder::default()
    }

    fn row(status: &str) -> OrderRow {
        OrderRow {
            key: "K".into(),
            region: "EMEA".into(),
            status: status.into(),
            filled: Some(3),
        }
    }

    fn rebuilt(prev: Option<&Value>, row: &OrderRow, data: &Value) -> Value {
        let mut map = prev.and_then(Value::as_object).cloned().unwrap_or_default();
        map.extend(data.as_object().cloned().unwrap_or_default());
        apply_row_fields(&mut map, "K", row);
        Value::Object(map)
    }

    #[test]
    fn p2_merge_wire_text_matches_canonical_encoder() {
        let mut enc = RowEncoder::default();
        let cases = [
            json!({}),
            json!({"a": 1, "b": "x\"\\", "u": "\u{e9}", "z": -0.0}),
            json!({"nested": {"k": 1}, "a": 2}),
            json!({"arr": [1, null], "a": 1}),
        ];
        for seed in cases {
            let (doc, _) = merge("K", &row("NEW"), None, Some(seed), &mut enc);
            let reference = encode_reference_text(doc.value.as_object().unwrap());
            assert_eq!(doc.text.as_ref(), reference);
        }
        let (prev, _) = merge(
            "K",
            &row("NEW"),
            None,
            Some(json!({"keep": 1, "drop_me": 2})),
            &mut enc,
        );
        let (partial, _) = merge(
            "K",
            &row("WORKING"),
            Some(prev),
            Some(json!({"keep": 9})),
            &mut enc,
        );
        assert_eq!(partial.value["drop_me"], json!(2));
        let reference = encode_reference_text(partial.value.as_object().unwrap());
        assert_eq!(partial.text.as_ref(), reference);
    }

    #[test]
    fn prepared_doc_switch_preserves_wire_text() {
        let seed = json!({"m": 9, "note": "a\"\\", "u": "\u{e9}"});
        for flag in ["1", "0"] {
            std::env::set_var("VOLTS_PREPARED_DOC", flag);
            let (doc, _) = merge("K", &row("NEW"), None, Some(seed.clone()), &mut enc());
            assert_eq!(*doc.text, serde_json::to_string(&*doc.value).unwrap());
        }
        std::env::remove_var("VOLTS_PREPARED_DOC");
    }

    #[test]
    fn small_documents_keep_the_fields_a_publish_leaves_out() {
        let all = json!({"a": 1, "m": 2, "z": 3});
        let patches = [
            json!({}),
            json!({"a": 9}),
            json!({"m": 9, "n": 9}),
            json!({"0": 9, "a": 9, "z": 9}),
            json!({"a": 9, "b": 9, "m": 9, "z": 9}),
        ];
        for patch in patches {
            let (prev, _) = merge("K", &row("NEW"), None, Some(all.clone()), &mut enc());
            let want = rebuilt(Some(&*prev.value), &row("DONE"), &patch);
            let (new, _) = merge("K", &row("DONE"), Some(prev), Some(patch), &mut enc());
            assert_eq!(*new.value, want);
        }
    }

    #[test]
    fn amended_documents_equal_rebuilt_ones() {
        let filters = [
            "/f03 = 'x'",
            "/nested/a = 1",
            "/added = 'q'",
            "/status = 'NEW'",
            "/f05 IS NULL",
        ];
        let filters: Vec<Filter> = filters
            .iter()
            .filter_map(|f| Filter::parse(f).ok())
            .collect();
        assert!(filters.len() >= 4);
        let mut base = json!({"nested": {"a": 1, "b": "\u{e9}\"\\"}, "zz": [1.5, null, "a,b}"]});
        for i in 0..60 {
            base[format!("f{i:02}")] = json!("v".repeat(i));
        }
        let first = row("NEW");
        let (mut doc, _) = merge("K", &first, None, Some(base.clone()), &mut enc());
        let mut want = rebuilt(None, &first, &base);
        let patches = [
            json!({"f03": "w"}),
            json!({"f03": "x"}),
            json!({"nested": {"a": 2}, "f59": null}),
            json!({"added": "q", "0first": 1, "zzz": "last,\"}"}),
            json!({"f03": "x"}),
            json!({}),
        ];
        let mut before_row = first;
        for (i, patch) in patches.iter().enumerate() {
            let after_row = row(["WORKING", "NEW"][i % 2]);
            let before = want.clone();
            want = rebuilt(Some(&before), &after_row, patch);
            let old_text = doc.text.clone();
            let (new, prior) = merge("K", &after_row, Some(doc), Some(patch.clone()), &mut enc());
            // The first amendment rebuilds the document and records where its members end.
            assert_eq!(matches!(prior, Prior::Amended { .. }), i > 0);
            assert_eq!(*new.value, want);
            assert_eq!(*new.text, serde_json::to_string(&want).unwrap());

            let image = prior.image(&before_row, Some(&new));
            for f in &filters {
                assert_eq!(
                    f.matches_source(&image),
                    f.matches_doc(&before_row, Some(&before)),
                    "{} before patch {i}",
                    f.source()
                );
            }
            let whole = Prior::Whole(StoredDoc::restored(before.clone(), old_text.clone()));
            assert_eq!(prior.delta(&new), whole.delta(&new));
            let copy = prior.stored(Some(&new)).unwrap();
            assert_eq!((&*copy.value, &copy.text), (&before, &old_text));

            let undone = prior.restore(Some(new.clone())).unwrap();
            assert_eq!((&*undone.value, &undone.text), (&before, &old_text));
            drop(undone);
            before_row = after_row;
            doc = new;
        }
    }

    #[test]
    fn a_shared_or_small_document_is_rebuilt_and_its_reader_unaffected() {
        let big = json!({"a": 1, "pad": "p".repeat(AMEND_MIN_BYTES)});
        let (doc, _) = merge("K", &row("NEW"), None, Some(big), &mut enc());
        let (doc, _) = merge(
            "K",
            &row("NEW"),
            Some(doc),
            Some(json!({"a": 1})),
            &mut enc(),
        );
        assert!(doc.member_ends.is_some());
        let reader = doc.clone();
        let (new, prior) = merge(
            "K",
            &row("NEW"),
            Some(doc),
            Some(json!({"a": 2})),
            &mut enc(),
        );
        assert!(matches!(prior, Prior::Whole(_)));
        assert_eq!(
            (&reader.value["a"], &new.value["a"]),
            (&json!(1), &json!(2))
        );

        let (doc, _) = merge(
            "K",
            &row("NEW"),
            None,
            Some(json!({"a": 1, "b": 2})),
            &mut enc(),
        );
        let (new, prior) = merge(
            "K",
            &row("NEW"),
            Some(doc),
            Some(json!({"a": 2})),
            &mut enc(),
        );
        assert!(matches!(prior, Prior::Whole(_)));
        assert_eq!(new.value["b"], 2);
    }

    #[test]
    fn a_non_document_leaves_only_the_row() {
        let (doc, _) = merge("K", &row("NEW"), None, Some(json!({"a": 1})), &mut enc());
        let (new, _) = merge("K", &row("NEW"), Some(doc), Some(json!(7)), &mut enc());
        assert_eq!(new.value.as_object().unwrap().len(), ROW_FIELDS.len());
        assert_eq!(*new.text, serde_json::to_string(&*new.value).unwrap());
    }

    /// `cargo test --release -p volts-broker --lib delta_stream_bench -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn delta_stream_bench() {
        use std::collections::BTreeMap;
        let mut map: BTreeMap<String, Value> = BTreeMap::new();
        for i in 0..1024 {
            map.insert(format!("f{i:04}"), json!(format!("value-{i}")));
        }
        map.insert("orderId".into(), json!("K"));
        map.insert("qty".into(), json!(0));
        let row = row("NEW");
        let (doc, _) = merge(
            "K",
            &row,
            None,
            Some(Value::Object(map.into_iter().collect())),
            &mut enc(),
        );
        let _ = merge(
            "K",
            &row,
            Some(doc.clone()),
            Some(json!({"f0007": 1})),
            &mut enc(),
        );
        let (new_doc, prior) = merge("K", &row, Some(doc), Some(json!({"f0007": 2})), &mut enc());
        let clone_us = {
            let started = std::time::Instant::now();
            for _ in 0..5_000 {
                let fields = prior.delta(&new_doc).unwrap();
                std::hint::black_box(serde_json::to_vec(&fields).unwrap());
            }
            started.elapsed().as_nanos() as f64 / 5e6
        };
        let stream_us = {
            let started = std::time::Instant::now();
            for _ in 0..5_000 {
                let mut buf = Vec::new();
                std::hint::black_box(prior.write_delta_json(&new_doc, None, &mut buf).ok());
            }
            started.elapsed().as_nanos() as f64 / 5e6
        };
        println!("delta_stream_bench: clone+encode {clone_us:.2} us, stream {stream_us:.2} us");
    }

    /// `cargo test --release -p volts-broker --lib amend_cost -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn amend_cost() {
        for fields in [20, 100, 500, 2_000] {
            let doc: Map<String, Value> = (0..fields)
                .map(|i| {
                    (
                        format!("field_{i:04}"),
                        json!(format!("value {i} of the order")),
                    )
                })
                .collect();
            let row = row("NEW");
            let run = |shared: bool| {
                let (mut doc, _) = merge(
                    "K",
                    &row,
                    None,
                    Some(Value::Object(doc.clone())),
                    &mut enc(),
                );
                let started = std::time::Instant::now();
                for n in 0..2_000 {
                    // A second reference forces a rebuild.
                    let reader = shared.then(|| doc.clone());
                    let (new, prior) = merge(
                        "K",
                        &row,
                        Some(doc),
                        Some(json!({"field_0007": n})),
                        &mut enc(),
                    );
                    std::hint::black_box(prior.delta(&new));
                    drop((prior, reader));
                    doc = new;
                }
                (started.elapsed().as_nanos() as f64 / 2e6, doc.text.len())
            };
            let ((rebuild, bytes), (amend, _)) = (run(true), run(false));
            println!("{bytes:>7} bytes: rebuild {rebuild:7.1} us, amend {amend:6.1} us");
        }
    }
}
