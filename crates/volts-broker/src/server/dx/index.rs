//! Operator-declared secondary indexes. Every change and build slice executes
//! under the same topic owner as the primary rows. Cursors keep projected rows
//! only, so replacement of an index cannot change an open result.
use super::plan::{decimal_cmp, field, numeric, Bound};
use serde::Deserialize;
use serde_json::{json, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound::{Excluded, Included, Unbounded};

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueryIndex {
    pub name: String,
    pub topic: String,
    pub fields: Vec<String>,
    #[serde(rename = "type")]
    pub scalar: String,
    pub kind: String,
    #[serde(default)]
    pub unique: bool,
    pub max_bytes: usize,
    pub max_keys: usize,
}

pub(crate) fn validate(config: &[QueryIndex]) -> Result<(), String> {
    let mut names = BTreeSet::new();
    let mut bytes = 0u64;
    for spec in config {
        let valid_id = |s: &str| {
            !s.is_empty()
                && s.len() <= 128
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        };
        if !valid_id(&spec.name)
            || !valid_id(&spec.topic)
            || !names.insert((&spec.topic, &spec.name))
            || spec.fields.len() != 1
            || field(&json!(spec.fields[0])).is_err()
            || !matches!(
                spec.scalar.as_str(),
                "string" | "bool" | "number" | "timestamp"
            )
            || !matches!(spec.kind.as_str(), "equality" | "ordered")
            || spec.unique
            || !(1..=1_000_000).contains(&spec.max_keys)
            || !(1024..=536_870_912).contains(&spec.max_bytes)
        {
            return Err(format!("invalid index {}", spec.name));
        }
        bytes += spec.max_bytes as u64;
    }
    if config.len() > 32 || bytes > 1_073_741_824 {
        return Err("total query index budget exceeded".into());
    }
    Ok(())
}

#[derive(Clone, Debug)]
enum Key {
    Missing,
    Null,
    Other,
    Text(String),
    Flag(bool),
    Time(i128),
    Numeric(String),
}

impl Key {
    fn rank(&self) -> u8 {
        match self {
            Self::Missing => 0,
            Self::Null => 1,
            Self::Other => 2,
            Self::Text(_) => 3,
            Self::Flag(_) => 4,
            Self::Time(_) => 5,
            Self::Numeric(_) => 6,
        }
    }
    fn bytes(&self) -> usize {
        match self {
            Self::Text(s) | Self::Numeric(s) => s.len(),
            _ => 0,
        }
    }
    fn from_field(kind: &str, value: Option<&Value>) -> Self {
        match (kind, value) {
            (_, None) => Self::Missing,
            (_, Some(Value::Null)) => Self::Null,
            ("string", Some(Value::String(s))) => Self::Text(s.clone()),
            ("bool", Some(Value::Bool(v))) => Self::Flag(*v),
            ("timestamp", Some(Value::String(s))) => {
                s.parse().map(Self::Time).unwrap_or(Self::Other)
            }
            ("number", Some(Value::String(s))) if numeric(s, "decimal") || numeric(s, "int") => {
                Self::Numeric(s.clone())
            }
            ("number", Some(Value::Number(v))) if v.is_i64() || v.is_u64() => {
                Self::Numeric(v.to_string())
            }
            _ => Self::Other,
        }
    }
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Numeric(a), Self::Numeric(b)) => decimal_cmp(a, b),
            (Self::Flag(a), Self::Flag(b)) => a.cmp(b),
            (Self::Time(a), Self::Time(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Key {}

struct Tree {
    definition: QueryIndex,
    path: String,
    rows: BTreeMap<Key, BTreeSet<String>>,
    reverse: HashMap<String, Key>,
    used: usize,
    failed: bool,
    build_cut: u64,
    touched: u64,
}

impl Tree {
    fn new(spec: &QueryIndex, cut: u64) -> Self {
        Self {
            definition: spec.clone(),
            path: field(&json!(spec.fields[0])).expect("validated path"),
            rows: BTreeMap::new(),
            reverse: HashMap::new(),
            used: 0,
            failed: false,
            build_cut: cut,
            touched: 0,
        }
    }

    fn accepts(&self, p: &Predicate<'_>) -> bool {
        !self.failed
            && self.path == p.path
            && (p.kind.is_empty() || self.definition.scalar == p.kind)
            && (p.op == "eq" || self.definition.kind == "ordered")
    }

    fn change(&mut self, id: &str, doc: Option<&Value>) {
        if self.failed {
            return;
        }
        // Account for the reverse map, tree nodes, both strings and capacity slack.
        let charge = |key: &Key| 1536 + 2 * (id.len() + key.bytes());
        let value = doc.map(|d| Key::from_field(&self.definition.scalar, d.get(&self.path)));
        let old = self.reverse.get(id);
        if old == value.as_ref() {
            return;
        }
        if let Some(old) = self.reverse.remove(id) {
            let set = self.rows.get_mut(&old).expect("reverse membership");
            set.remove(id);
            if set.is_empty() {
                self.rows.remove(&old);
            }
            self.used -= charge(&old);
        }
        self.touched += 1;
        if let Some(value) = value {
            self.used += charge(&value);
            if self.reverse.len() >= self.definition.max_keys
                || self.used > self.definition.max_bytes
            {
                self.failed = true;
                self.used = 0;
                self.rows = BTreeMap::new();
                self.reverse = HashMap::new();
                return;
            }
            self.reverse.insert(id.into(), value.clone());
            self.rows.entry(value).or_default().insert(id.into());
        }
    }

    fn candidates(&self, p: &Predicate<'_>, limit: usize) -> Option<Vec<String>> {
        let target = &p.value;
        let bounds = match p.op {
            "eq" => (Included(target), Included(target)),
            "lt" => (Unbounded, Excluded(target)),
            "lte" => (Unbounded, Included(target)),
            "gt" => (Excluded(target), Unbounded),
            "gte" => (Included(target), Unbounded),
            _ => return None,
        };
        let mut result = Vec::new();
        let mut bytes = 0;
        for (v, keys) in self.rows.range::<Key, _>(bounds) {
            if v.rank() != target.rank() {
                continue;
            }
            if keys.len() > limit - result.len() {
                return None;
            }
            for key in keys {
                bytes += key.len() + 32;
                if bytes > super::MAX_BYTES / 2 {
                    return None;
                }
                result.push(key.clone());
            }
        }
        Some(result)
    }
}

pub(super) struct Predicate<'a> {
    path: &'a str,
    op: &'a str,
    kind: &'static str,
    value: Key,
}

impl<'a> Predicate<'a> {
    pub(super) fn new(path: &'a str, op: &'a str, kind: &'static str, v: Value) -> Self {
        let value = match op {
            "is_missing" => Key::Missing,
            "is_null" => Key::Null,
            _ => Key::from_field(kind, Some(&v)),
        };
        Self {
            path,
            op: if kind.is_empty() { "eq" } else { op },
            kind,
            value,
        }
    }
}

pub(crate) struct Catalog {
    trees: Vec<Tree>,
    after: Option<String>,
    building: bool,
    watermark: u64,
}

impl Catalog {
    pub(crate) fn new(config: &[QueryIndex], topic: &str, cut: u64) -> Option<Box<Self>> {
        let trees: Vec<_> = config
            .iter()
            .filter(|i| i.topic == topic)
            .map(|i| Tree::new(i, cut))
            .collect();
        (!trees.is_empty()).then(|| {
            Box::new(Self {
                trees,
                after: None,
                building: true,
                watermark: cut,
            })
        })
    }
    pub(crate) fn reset(&mut self, cut: u64) {
        for tree in &mut self.trees {
            *tree = Tree::new(&tree.definition, cut);
        }
        self.watermark = cut;
        self.after = None;
        self.building = true;
    }
    pub(crate) fn retire(&mut self, name: &str) -> bool {
        let count = self.trees.len();
        self.trees.retain(|tree| tree.definition.name != name);
        count != self.trees.len()
    }
    pub(crate) fn building(&self) -> bool {
        self.building
    }
    pub(crate) fn after(&self) -> Option<&str> {
        self.after.as_deref()
    }
    pub(crate) fn change(&mut self, key: &str, doc: Option<&Value>, offset: u64) {
        // Inserts at or behind the scan frontier are updated directly. Ahead
        // of it the next slice observes the newest primary image, including
        // deletes. Publication happens at the end of the final locked slice.
        if !self.building || self.after.as_deref().is_some_and(|k| key <= k) {
            for tree in &mut self.trees {
                tree.change(key, doc);
            }
        }
        self.watermark = offset;
    }
    pub(crate) fn add(&mut self, key: &str, doc: Option<&Value>) {
        for tree in &mut self.trees {
            if doc.is_none() {
                tree.failed = true;
            }
            tree.change(key, doc);
        }
    }
    pub(crate) fn advance(&mut self, next: Option<String>, head: u64, expected: usize) {
        self.after = next;
        self.building = self.after.is_some();
        self.watermark = head;
        if !self.building {
            for tree in &mut self.trees {
                if tree.reverse.len() != expected {
                    tree.failed = true;
                }
            }
        }
    }
    fn ready(&self, cut: u64) -> bool {
        !self.building && self.watermark == cut
    }
    pub(super) fn explain(&self, plan: &Bound, cut: u64, selected: Option<&str>) -> Option<Value> {
        let test = plan.index_predicate()?;
        self.trees
            .iter()
            .find(|t| {
                selected.is_none_or(|name| name == t.definition.name)
                    && t.path == test.path
                    && (test.kind.is_empty() || test.kind == t.definition.scalar)
            })
            .map(|t| {
                let status = if t.failed {
                    "FAILED"
                } else if self.building {
                    "BUILDING"
                } else if self.watermark != cut {
                    "STALE"
                } else {
                    "READY"
                };
                json!({"name":t.definition.name,"kind":t.definition.kind,"state":status,
                  "buildCut":t.build_cut.to_string(),"watermark":self.watermark.to_string(),
                  "entries":t.reverse.len(),"chargedBytes":t.used,"keyChanges":t.touched})
            })
    }
    pub(super) fn lookup(
        &self,
        plan: &Bound,
        cut: u64,
        limit: usize,
    ) -> Option<(&str, Vec<String>)> {
        if !self.ready(cut) {
            return None;
        }
        let test = plan.index_predicate()?;
        self.trees
            .iter()
            .filter(|t| t.accepts(&test))
            .find_map(|t| {
                t.candidates(&test, limit)
                    .map(|keys| (t.definition.name.as_str(), keys))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn configured() -> QueryIndex {
        serde_json::from_value(json!({"name":"quantity","topic":"orders","fields":["/n"],
           "type":"number","kind":"ordered","maxKeys":10000,"maxBytes":20000000}))
        .unwrap()
    }
    fn test(op: &str) -> Bound {
        Bound::new(&json!({"plan":{"filter":{"v":1,"op":op,"field":"/n",
            "value":{"type":"decimal","value":"9007199254740993.00"}}}}))
        .unwrap()
    }
    #[test]
    fn exact_membership_matches_full_evaluation_during_build_and_after_writes() {
        let config = configured();
        validate(std::slice::from_ref(&config)).unwrap();
        let mut cat = Catalog::new(&[config], "orders", 0).unwrap();
        let mut state = BTreeMap::new();
        let docs = [
            json!({}),
            json!({"n":null}),
            json!({"n":false}),
            json!({"n":"9007199254740993"}),
            json!({"n":9007199254740992u64}),
            json!({"n":9007199254740993u64}),
            json!({"n":"9007199254740993.01"}),
            json!({"n":"0.00"}),
            json!({"n":"-10"}),
            json!({"n":"NaN"}),
        ];
        for i in 0..300 {
            state.insert(format!("K{i:04}"), &docs[i % docs.len()]);
        }
        for (key, row) in state.iter().take(128) {
            cat.add(key, Some(row));
        }
        cat.advance(Some("K0127".into()), 0, state.len());
        assert!(cat.lookup(&test("eq"), 0, 4096).is_none());
        for (key, value) in [
            ("K0007", Some(&docs[3])),
            ("K0009", None),
            ("K0250", None),
            ("K0199", Some(&docs[8])),
            ("K0000-new", Some(&docs[4])),
        ] {
            cat.change(key, value, 1);
            if let Some(row) = value {
                state.insert(key.into(), row);
            } else {
                state.remove(key);
            }
        }
        for (key, row) in state.iter().filter(|(k, _)| k.as_str() > "K0127") {
            cat.add(key, Some(row));
        }
        cat.advance(None, 1, state.len());
        let filters: Vec<_> = ["eq", "gte", "gt", "lt", "lte"]
            .iter()
            .map(|v| test(v))
            .chain(["is_null", "is_missing"].iter().map(|op| {
                Bound::new(&json!({"plan":{"filter":{"v":1,"op":op,"field":"/n"}}})).unwrap()
            }))
            .collect();
        for step in 2..=1001 {
            let key = format!("K{:04}", (step * 53) % 317);
            let value = (step % 9 != 0).then(|| &docs[(step * 91) % docs.len()]);
            cat.change(&key, value, step as u64);
            if let Some(row) = value {
                state.insert(key, row);
            } else {
                state.remove(&key);
            }
            let plan = &filters[step % filters.len()];
            assert!(cat.lookup(plan, 0, 4096).is_none());
            let mut actual = cat.lookup(plan, step as u64, 4096).unwrap().1;
            actual.sort();
            let expected: Vec<_> = state
                .iter()
                .filter(|(_, doc)| plan.matches(doc))
                .map(|(k, _)| k.clone())
                .collect();
            assert_eq!(actual, expected, "step {step}");
        }
        cat.reset(1001);
        assert!(cat.lookup(&filters[0], 1001, 4096).is_none());
    }

    #[test]
    fn admission_rejects_unsafe_definitions_and_quota_exhaustion_is_terminal() {
        let spec = configured();
        assert!(validate(&[spec.clone(), spec.clone()]).is_err());
        for invalid in [
            QueryIndex {
                unique: true,
                ..spec.clone()
            },
            QueryIndex {
                fields: vec!["/a/b".into()],
                ..spec.clone()
            },
            QueryIndex {
                max_keys: 0,
                ..spec.clone()
            },
        ] {
            assert!(validate(&[invalid]).is_err());
        }
        for limited in [
            QueryIndex {
                max_bytes: 1024,
                ..spec.clone()
            },
            QueryIndex {
                max_keys: 1,
                ..spec
            },
        ] {
            let mut cat = Catalog::new(&[limited], "orders", 0).unwrap();
            cat.advance(None, 0, 0);
            for n in 1..=2 {
                cat.change(&n.to_string(), Some(&json!({"n":n})), n);
            }
            let plan = test("gt");
            let status = cat.explain(&plan, 2, None).unwrap();
            assert_eq!(status["state"], "FAILED");
            assert_eq!(status["chargedBytes"], 0);
            assert!(cat.lookup(&plan, 2, 4096).is_none());
        }
    }
}
