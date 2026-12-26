//! Typed field slots for recurring flat document shapes with generic fallback (T03).
//!
//! Flat JSON objects that repeat the same field set can be stored in dense typed slots
//! instead of a string-keyed map. Unknown fields, nested values, or schema changes fall
//! back to generic map storage while preserving wire JSON and filter semantics.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::filter_expr::{json_field, FieldRef, FieldSource};
use crate::record::OrderRow;

/// Configuration for typed field-slot storage (env: `VOLTS_TYPED_FIELD_SLOTS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypedSlotConfig {
    pub enabled: bool,
    /// Observations of the same field signature before a layout is promoted to typed slots.
    pub promote_after: u32,
}

impl Default for TypedSlotConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            promote_after: 2,
        }
    }
}

impl TypedSlotConfig {
    pub fn from_env() -> Self {
        let enabled = std::env::var("VOLTS_TYPED_FIELD_SLOTS")
            .map(|v| {
                let v = v.trim();
                !(v.eq_ignore_ascii_case("0")
                    || v.eq_ignore_ascii_case("false")
                    || v.eq_ignore_ascii_case("off")
                    || v.eq_ignore_ascii_case("no"))
            })
            .unwrap_or(true);
        let promote_after = std::env::var("VOLTS_TYPED_FIELD_SLOTS_PROMOTE_AFTER")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2)
            .max(1);
        Self {
            enabled,
            promote_after,
        }
    }

    pub fn force_generic() -> Self {
        Self {
            enabled: false,
            promote_after: u32::MAX,
        }
    }
}

/// Canonical ordered field names for one recurring flat shape.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FieldLayout {
    fields: Vec<Arc<str>>,
}

impl FieldLayout {
    pub fn fields(&self) -> &[Arc<str>] {
        &self.fields
    }

    pub fn signature_of_keys(keys: &[String]) -> Arc<str> {
        let mut sorted: Vec<_> = keys.iter().map(|s| s.as_str()).collect();
        sorted.sort_unstable();
        Arc::from(sorted.join("\x1f"))
    }

    fn from_keys(keys: &[String]) -> Arc<Self> {
        let mut sorted: Vec<Arc<str>> = keys.iter().map(|s| Arc::from(s.as_str())).collect();
        sorted.sort_unstable();
        sorted.dedup();
        Arc::new(Self { fields: sorted })
    }
}

/// One scalar slot in a typed layout (bools and nested values use generic storage).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotValue {
    Null,
    Int(i64),
    Str(Arc<str>),
}

/// Dense slot storage for a single flat document shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedSlots {
    layout: Arc<FieldLayout>,
    values: Vec<Option<SlotValue>>,
}

impl TypedSlots {
    pub fn layout(&self) -> &FieldLayout {
        &self.layout
    }

    fn index_of(&self, field: &str) -> Option<usize> {
        self.layout
            .fields
            .binary_search_by(|f| f.as_ref().cmp(field))
            .ok()
    }

    pub fn field(&self, path: &[String]) -> FieldRef<'_> {
        let [one] = path else {
            return FieldRef::Missing;
        };
        let Some(idx) = self.index_of(one) else {
            return FieldRef::Missing;
        };
        match self.values.get(idx).and_then(|v| v.as_ref()) {
            None => FieldRef::Missing,
            Some(SlotValue::Null) => FieldRef::Null,
            Some(SlotValue::Int(n)) => FieldRef::Int(*n),
            Some(SlotValue::Str(s)) => FieldRef::Str(s),
        }
    }

    pub fn to_map(&self) -> Map<String, Value> {
        let mut out = Map::new();
        for (name, slot) in self.layout.fields.iter().zip(&self.values) {
            let Some(v) = slot else {
                continue;
            };
            out.insert(
                name.to_string(),
                match v {
                    SlotValue::Null => Value::Null,
                    SlotValue::Int(n) => Value::from(*n),
                    SlotValue::Str(s) => Value::String(s.to_string()),
                },
            );
        }
        out
    }

    pub fn to_value(&self) -> Value {
        Value::Object(self.to_map())
    }

    pub fn to_json_string(&self) -> String {
        serde_json::to_string(&self.to_value()).unwrap_or_else(|_| "{}".into())
    }
}

/// Either dense typed slots or a generic flat map (nested payloads also land here).
#[derive(Debug, Clone)]
pub enum DocStorage {
    Typed(TypedSlots),
    Generic(BTreeMap<String, Value>),
}

impl PartialEq for DocStorage {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_value() == other.canonical_value()
    }
}

impl Eq for DocStorage {}

impl DocStorage {
    pub fn field(&self, path: &[String]) -> FieldRef<'_> {
        match self {
            Self::Typed(t) => t.field(path),
            Self::Generic(map) => field_in_map(map, path),
        }
    }

    pub fn canonical_value(&self) -> Value {
        match self {
            Self::Typed(t) => t.to_value(),
            Self::Generic(m) => {
                let map: Map<String, Value> =
                    m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                Value::Object(map)
            }
        }
    }

    pub fn to_json_string(&self) -> String {
        serde_json::to_string(&self.canonical_value()).unwrap_or_else(|_| "{}".into())
    }

    pub fn is_typed(&self) -> bool {
        matches!(self, Self::Typed(_))
    }
}

#[derive(Debug, Clone, Default)]
pub struct ShapeRegistry {
    seen: HashMap<Arc<str>, u32>,
    promoted: HashMap<Arc<str>, Arc<FieldLayout>>,
}

impl ShapeRegistry {
    fn observe(&mut self, layout: &Arc<FieldLayout>, cfg: TypedSlotConfig) -> bool {
        let keys: Vec<String> = layout.fields.iter().map(|f| f.to_string()).collect();
        let sig = FieldLayout::signature_of_keys(&keys);
        if self.promoted.contains_key(&sig) {
            return true;
        }
        let count = self.seen.entry(sig.clone()).or_insert(0);
        *count = count.saturating_add(1);
        if *count >= cfg.promote_after {
            self.promoted.insert(sig, layout.clone());
            return true;
        }
        false
    }

    pub fn layout_for_keys(
        &self,
        keys: &[String],
        cfg: TypedSlotConfig,
    ) -> Option<Arc<FieldLayout>> {
        if !cfg.enabled {
            return None;
        }
        let sig = FieldLayout::signature_of_keys(keys);
        self.promoted.get(&sig).cloned()
    }

    pub fn demote_signature(&mut self, keys: &[String]) {
        let sig = FieldLayout::signature_of_keys(keys);
        self.promoted.remove(&sig);
        self.seen.remove(&sig);
    }
}

fn field_in_map<'a>(map: &'a BTreeMap<String, Value>, path: &[String]) -> FieldRef<'a> {
    let Some((first, rest)) = path.split_first() else {
        return FieldRef::Missing;
    };
    let Some(v) = map.get(first) else {
        return FieldRef::Missing;
    };
    if rest.is_empty() {
        match v {
            Value::Null => FieldRef::Null,
            Value::String(s) => FieldRef::Str(s),
            Value::Number(n) => n.as_i64().map_or(FieldRef::Json(v), FieldRef::Int),
            other => FieldRef::Json(other),
        }
    } else {
        json_field(v, rest)
    }
}

fn flat_scalar(value: &Value) -> Option<SlotValue> {
    match value {
        Value::Null => Some(SlotValue::Null),
        Value::Bool(_) => None,
        Value::Number(n) => n.as_i64().map(SlotValue::Int).or_else(|| {
            n.as_u64()
                .and_then(|u| i64::try_from(u).ok())
                .map(SlotValue::Int)
        }),
        Value::String(s) => Some(SlotValue::Str(Arc::from(s.as_str()))),
        _ => None,
    }
}

fn map_is_flat_scalars(map: &Map<String, Value>) -> bool {
    map.values().all(|v| flat_scalar(v).is_some())
}

fn fill_typed(layout: Arc<FieldLayout>, map: &Map<String, Value>) -> TypedSlots {
    let mut values = vec![None; layout.fields.len()];
    for (i, name) in layout.fields.iter().enumerate() {
        if let Some(v) = map.get(name.as_ref()) {
            values[i] = flat_scalar(v);
        }
    }
    TypedSlots { layout, values }
}

fn layout_mismatch_promoted(
    registry: &mut ShapeRegistry,
    keys: &[String],
    cfg: TypedSlotConfig,
) -> bool {
    if !cfg.enabled {
        return false;
    }
    let key_set: BTreeMap<&str, ()> = keys.iter().map(|k| (k.as_str(), ())).collect();
    let mut mismatch = false;
    let demote: Vec<Vec<String>> = registry
        .promoted
        .values()
        .filter_map(|promoted| {
            let prom_set: BTreeMap<&str, ()> =
                promoted.fields.iter().map(|f| (f.as_ref(), ())).collect();
            if prom_set != key_set
                && ((prom_set.len() < key_set.len()
                    && prom_set.keys().all(|k| key_set.contains_key(k)))
                    || (prom_set.len() > key_set.len()
                        && key_set.keys().all(|k| prom_set.contains_key(k))))
            {
                Some(promoted.fields.iter().map(|f| f.to_string()).collect())
            } else {
                None
            }
        })
        .collect();
    if !demote.is_empty() {
        mismatch = true;
        for fields in demote {
            registry.demote_signature(&fields);
        }
    }
    mismatch
}

pub fn ingest_flat_object(
    map: Map<String, Value>,
    registry: &mut ShapeRegistry,
    cfg: TypedSlotConfig,
) -> DocStorage {
    if !cfg.enabled || !map_is_flat_scalars(&map) {
        return DocStorage::Generic(map.into_iter().collect());
    }
    let keys: Vec<String> = map.keys().cloned().collect();
    let layout = FieldLayout::from_keys(&keys);
    if layout_mismatch_promoted(registry, &keys, cfg) {
        return DocStorage::Generic(map.into_iter().collect());
    }
    if let Some(promoted) = registry.layout_for_keys(&keys, cfg) {
        if promoted.fields != layout.fields {
            registry.demote_signature(&keys);
            return DocStorage::Generic(map.into_iter().collect());
        }
        return DocStorage::Typed(fill_typed(promoted, &map));
    }
    if registry.observe(&layout, cfg) {
        DocStorage::Typed(fill_typed(layout, &map))
    } else {
        DocStorage::Generic(map.into_iter().collect())
    }
}

/// Per-topic keyed documents with optional typed slot layouts.
#[derive(Debug, Clone)]
pub struct DocumentTable {
    by_key: BTreeMap<String, DocStorage>,
    shapes: ShapeRegistry,
    config: TypedSlotConfig,
}

impl Serialize for DocumentTable {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let map: BTreeMap<&str, Value> = self
            .by_key
            .iter()
            .map(|(k, d)| (k.as_str(), d.canonical_value()))
            .collect();
        map.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DocumentTable {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let map = BTreeMap::<String, Value>::deserialize(deserializer)?;
        let mut table = Self::new(TypedSlotConfig::from_env());
        for (k, v) in map {
            table.upsert_value(k, v);
        }
        Ok(table)
    }
}

impl Default for DocumentTable {
    fn default() -> Self {
        Self::with_env_config()
    }
}

impl DocumentTable {
    pub fn new(cfg: TypedSlotConfig) -> Self {
        Self {
            by_key: BTreeMap::new(),
            shapes: ShapeRegistry::default(),
            config: cfg,
        }
    }

    pub fn with_env_config() -> Self {
        Self::new(TypedSlotConfig::from_env())
    }

    pub fn config(&self) -> TypedSlotConfig {
        self.config
    }

    pub fn set_config(&mut self, cfg: TypedSlotConfig) {
        self.config = cfg;
    }

    pub fn get(&self, key: &str) -> Option<&DocStorage> {
        self.by_key.get(key)
    }

    pub fn upsert_value(&mut self, key: impl Into<String>, value: Value) {
        let key = key.into();
        let storage = match value {
            Value::Object(map) => ingest_flat_object(map, &mut self.shapes, self.config),
            other => DocStorage::Generic(BTreeMap::from([("value".into(), other)])),
        };
        self.by_key.insert(key, storage);
    }

    pub fn upsert_from_sow_row(&mut self, row: &OrderRow) {
        self.upsert_value(row.key.clone(), crate::filter::order_row_json(row));
    }

    pub fn remove(&mut self, key: &str) {
        self.by_key.remove(key);
    }

    pub fn field_at(&self, key: &str, path: &[String]) -> FieldRef<'_> {
        self.get(key)
            .map(|d| d.field(path))
            .unwrap_or(FieldRef::Missing)
    }

    pub fn wire_json_at(&self, key: &str) -> Option<String> {
        self.get(key).map(DocStorage::to_json_string)
    }

    pub fn len(&self) -> usize {
        self.by_key.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &DocStorage)> {
        self.by_key.iter()
    }
}

/// [`RowDoc`] view combining SOW fields with stored document extras.
pub struct StoredRowDoc<'a> {
    pub row: &'a OrderRow,
    pub document: Option<&'a DocStorage>,
}

impl FieldSource for StoredRowDoc<'_> {
    fn field(&self, path: &[String]) -> FieldRef<'_> {
        if let [one] = path {
            match one.as_str() {
                "key" => return FieldRef::Str(&self.row.key),
                "region" => return FieldRef::Str(&self.row.region),
                "status" => return FieldRef::Str(&self.row.status),
                "filled" => {
                    return match self.row.filled {
                        Some(n) => FieldRef::Int(n),
                        None => FieldRef::Missing,
                    };
                }
                _ => {}
            }
        }
        self.document
            .map(|d| d.field(path))
            .unwrap_or(FieldRef::Missing)
    }
}

/// Document field as an equality-index string when the value is a scalar string.
pub fn equality_string(doc: Option<&DocStorage>, path: &[String]) -> Option<String> {
    let d = doc?;
    match d.field(path) {
        FieldRef::Str(s) => Some(s.to_string()),
        FieldRef::Int(n) => Some(n.to_string()),
        FieldRef::Null | FieldRef::Missing | FieldRef::Json(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::Filter;
    use serde_json::json;

    fn cfg_typed() -> TypedSlotConfig {
        TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        }
    }

    #[test]
    fn typed_and_generic_wire_json_match_for_flat_order_shape() {
        let map = order_row_json_map("K1", "EMEA", "WORKING", Some(42));
        let mut reg = ShapeRegistry::default();
        let typed = ingest_flat_object(map.clone(), &mut reg, cfg_typed());
        let generic = ingest_flat_object(
            map,
            &mut ShapeRegistry::default(),
            TypedSlotConfig::force_generic(),
        );
        assert!(typed.is_typed());
        assert!(!generic.is_typed());
        assert_eq!(typed.to_json_string(), generic.to_json_string());
        assert_eq!(typed.canonical_value(), generic.canonical_value());
    }

    #[test]
    fn nested_payload_falls_back_to_generic() {
        let mut map = Map::new();
        map.insert("a".into(), json!(1));
        map.insert("nested".into(), json!({"x": 1}));
        let mut reg = ShapeRegistry::default();
        let doc = ingest_flat_object(map, &mut reg, cfg_typed());
        assert!(!doc.is_typed());
    }

    #[test]
    fn schema_evolution_demotes_and_uses_generic() {
        let mut reg = ShapeRegistry::default();
        let cfg = cfg_typed();
        let v1 = json!({"region": "EMEA", "status": "WORKING", "tier": "A"});
        let v2 = json!({"region": "EMEA", "status": "WORKING", "tier": "B", "note": "new"});
        let d1 = ingest_flat_object(v1.as_object().unwrap().clone(), &mut reg, cfg);
        assert!(d1.is_typed());
        let d2 = ingest_flat_object(v2.as_object().unwrap().clone(), &mut reg, cfg);
        assert!(!d2.is_typed());
        let cfg2 = TypedSlotConfig {
            enabled: true,
            promote_after: 2,
        };
        let d3 = ingest_flat_object(
            json!({"region": "EMEA", "status": "WORKING", "tier": "A"})
                .as_object()
                .unwrap()
                .clone(),
            &mut reg,
            cfg2,
        );
        assert!(!d3.is_typed());
        let _ = ingest_flat_object(v1.as_object().unwrap().clone(), &mut reg, cfg2);
        let d4 = ingest_flat_object(v1.as_object().unwrap().clone(), &mut reg, cfg2);
        assert!(d4.is_typed());
    }

    fn order_row_json_map(
        key: &str,
        region: &str,
        status: &str,
        filled: Option<i64>,
    ) -> Map<String, Value> {
        let row = OrderRow {
            key: key.into(),
            region: region.into(),
            status: status.into(),
            filled,
        };
        match crate::filter::order_row_json(&row) {
            Value::Object(m) => m,
            _ => Map::new(),
        }
    }

    #[test]
    fn filter_parity_typed_vs_generic_document() {
        let filter = Filter::parse("/tier = 'A' AND /status = 'WORKING'").unwrap();
        let map =
            json!({"key": "k", "region": "EMEA", "status": "WORKING", "tier": "A", "filled": 1});
        let mut reg_t = ShapeRegistry::default();
        let mut reg_g = ShapeRegistry::default();
        let cfg = TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        };
        let typed = ingest_flat_object(map.as_object().unwrap().clone(), &mut reg_t, cfg);
        let generic = ingest_flat_object(
            map.as_object().unwrap().clone(),
            &mut reg_g,
            TypedSlotConfig::force_generic(),
        );
        let row = OrderRow {
            key: "k".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(1),
        };
        let src_t = StoredRowDoc {
            row: &row,
            document: Some(&typed),
        };
        let src_g = StoredRowDoc {
            row: &row,
            document: Some(&generic),
        };
        assert_eq!(filter.matches_source(&src_t), filter.matches_source(&src_g));
    }

    #[test]
    fn null_and_missing_fields_parity() {
        let filter = Filter::parse("/note = null").unwrap();
        let map = json!({"key": "k", "region": "R", "status": "S", "note": null});
        let cfg = cfg_typed();
        let mut rt = ShapeRegistry::default();
        let mut rg = ShapeRegistry::default();
        let typed = ingest_flat_object(map.as_object().unwrap().clone(), &mut rt, cfg);
        let generic = ingest_flat_object(
            map.as_object().unwrap().clone(),
            &mut rg,
            TypedSlotConfig::force_generic(),
        );
        let row = OrderRow {
            key: "k".into(),
            region: "R".into(),
            status: "S".into(),
            filled: None,
        };
        assert_eq!(
            filter.matches_source(&StoredRowDoc {
                row: &row,
                document: Some(&typed),
            }),
            filter.matches_source(&StoredRowDoc {
                row: &row,
                document: Some(&generic),
            })
        );
        let missing = Filter::parse("/note = 'x'").unwrap();
        assert_eq!(
            missing.matches_source(&StoredRowDoc {
                row: &row,
                document: Some(&typed),
            }),
            missing.matches_source(&StoredRowDoc {
                row: &row,
                document: Some(&generic),
            })
        );
    }
}
