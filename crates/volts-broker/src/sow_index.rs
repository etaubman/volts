//! On-demand equality indexes for SOW queries.
//!
//! A field that snapshot filters on a large topic keep asking for is indexed in slices
//! between live writes: each slice takes the next keys in order, and a commit updates the
//! unfinished index only for keys it has already passed, so the index is exact the moment
//! the last slice ends. Queries scan until then. A finished index stays current with every
//! commit and lets selective queries touch only the matching keys. Lookups only narrow the
//! scan: callers still evaluate the full filter per candidate.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use volts_model::{EqualityHint, RowDoc};

use crate::doc::IndexTouch;

/// Below this many SOW records a full scan is cheap enough that no index is built.
pub(crate) const MEMO_INDEX_MIN_ROWS: usize = 4_096;
/// Each index adds a lookup per commit; cap how many fields a topic indexes.
pub(crate) const MAX_MEMO_INDEXES: usize = 8;
/// Queries that must have asked for a field before it is indexed.
const PROMOTE_AFTER: u32 = 2;
/// Fields whose demand is counted at once.
const MAX_TRACKED_FIELDS: usize = 64;
/// Keys a lookup may visit per key it may return.
const VISITS_PER_RESULT: usize = 4;
/// Reassess a rejected skewed path after this many promotion attempts (E11).
const REJECT_COOLDOWN: u32 = 8;
const BUILD_TIME_CHECK_EVERY: usize = 64;

struct FieldIndex {
    path: Vec<String>,
    by_value: HashMap<Arc<str>, HashSet<Arc<str>>>,
    value_of: HashMap<Arc<str>, Arc<str>>,
    intern: HashMap<Arc<str>, ()>,
}

fn finish_field_index(
    mut index: FieldIndex,
    max_keys: usize,
    demand: &HashMap<(Vec<String>, String), u32>,
) -> Option<FieldIndex> {
    let skewed = index.value_of.len() > index.by_value.len().saturating_mul(max_keys);
    if !skewed {
        return Some(index);
    }
    let path = index.path.clone();
    let mut kept = FieldIndex::new(path.clone());
    for (value, keys) in std::mem::take(&mut index.by_value) {
        let queried = demand
            .get(&(path.clone(), value.to_string()))
            .copied()
            .unwrap_or(0)
            > 0;
        if keys.len() <= max_keys && queried {
            kept.intern.insert(value.clone(), ());
            kept.by_value
                .entry(value.clone())
                .or_default()
                .extend(keys.iter().cloned());
            for k in keys {
                kept.value_of.insert(k, value.clone());
            }
        }
    }
    (!kept.by_value.is_empty()).then_some(kept)
}

impl FieldIndex {
    fn new(path: Vec<String>) -> Self {
        Self {
            path,
            by_value: HashMap::new(),
            value_of: HashMap::new(),
            intern: HashMap::new(),
        }
    }

    fn intern_value(&mut self, v: &str) -> Arc<str> {
        if let Some(existing) = self.intern.keys().find(|k| &***k == v) {
            return existing.clone();
        }
        let arc: Arc<str> = Arc::from(v);
        self.intern.insert(arc.clone(), ());
        arc
    }

    fn set(&mut self, key: &str, value: Option<&str>) {
        if let (Some(old), Some(new)) = (self.value_of.get(key), value) {
            if &**old == new {
                return;
            }
        }
        self.remove(key);
        if let Some(v) = value {
            let row_key: Arc<str> = Arc::from(key);
            let val = self.intern_value(v);
            self.by_value
                .entry(val.clone())
                .or_default()
                .insert(row_key.clone());
            self.value_of.insert(row_key, val);
        }
    }

    fn remove(&mut self, key: &str) {
        let Some(old) = self.value_of.remove(key) else {
            return;
        };
        if let Some(set) = self.by_value.get_mut(&old) {
            set.remove(key);
            if set.is_empty() {
                self.by_value.remove(&old);
                let last = self.value_of.values().any(|v| Arc::ptr_eq(v, &old));
                if !last {
                    self.intern.remove(&old);
                }
            }
        }
    }
}

/// An index not yet over every key.
struct Building {
    index: FieldIndex,
    /// Last key indexed.
    through: Option<String>,
}

#[derive(Default)]
pub(crate) struct SowIndexes {
    fields: Vec<FieldIndex>,
    building: Option<Building>,
    /// Queries that wanted a field and had to scan; `None` once an index proved useless.
    demand: HashMap<Vec<String>, Option<u32>>,
    /// Selective lookups that named a concrete value (E11).
    value_demand: HashMap<(Vec<String>, String), u32>,
    /// Cooldown before retrying a rejected path.
    reject_cooldown: HashMap<Vec<String>, u32>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BuildSliceOutcome {
    pub index_complete: bool,
    pub timed_out: bool,
}

impl SowIndexes {
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Whether commits must be reported through [`Self::update`] and [`Self::remove`].
    pub fn is_live(&self) -> bool {
        !self.fields.is_empty() || self.building.is_some()
    }

    pub fn is_building(&self) -> bool {
        self.building.is_some()
    }

    fn has(&self, path: &[String]) -> bool {
        self.fields.iter().any(|f| f.path == path)
    }

    /// A query with these hints had to scan. Starts an index once its most selective-looking
    /// field has been asked for often enough.
    pub fn note_scan(&mut self, hints: &[EqualityHint]) {
        for hint in hints {
            for v in &hint.values {
                *self
                    .value_demand
                    .entry((hint.path.clone(), v.clone()))
                    .or_insert(0) += 1;
            }
        }
        let Some(hint) = hints
            .iter()
            .filter(|h| {
                !self.has(&h.path)
                    && self.demand.get(&h.path) != Some(&None)
                    && self.reject_cooldown.get(&h.path).copied().unwrap_or(0) == 0
            })
            .min_by_key(|h| h.values.len())
        else {
            return;
        };
        if !self.demand.contains_key(&hint.path) && self.demand.len() >= MAX_TRACKED_FIELDS {
            self.demand.retain(|_, asked| asked.is_none());
            if self.demand.len() >= MAX_TRACKED_FIELDS {
                return;
            }
        }
        let asked = self.demand.entry(hint.path.clone()).or_insert(Some(0));
        let Some(n) = asked.as_mut() else { return };
        *n += 1;
        if *n >= PROMOTE_AFTER && self.building.is_none() && self.fields.len() < MAX_MEMO_INDEXES {
            self.building = Some(Building {
                index: FieldIndex::new(hint.path.clone()),
                through: None,
            });
        }
    }

    /// The key the next slice of the unfinished index starts after.
    pub fn build_after(&self) -> Option<&str> {
        self.building.as_ref()?.through.as_deref()
    }

    /// Index the next rows, in key order from [`Self::build_after`]; `last` when no key
    /// follows them. An index whose values select too many keys on average to answer a
    /// query of `max_keys` is dropped unless small queried buckets are retained (E11).
    pub fn build_slice<'a>(
        &mut self,
        rows: impl Iterator<Item = (&'a str, RowDoc<'a>)>,
        last: bool,
        max_keys: usize,
        budget: Option<Instant>,
    ) -> BuildSliceOutcome {
        let Some(b) = self.building.as_mut() else {
            return BuildSliceOutcome::default();
        };
        let path = b.index.path.clone();
        let mut through = None;
        let mut timed_out = false;
        for (n, (key, doc)) in rows.enumerate() {
            if let Some(deadline) = budget {
                if n > 0 && n % BUILD_TIME_CHECK_EVERY == 0 && Instant::now() >= deadline {
                    timed_out = true;
                    break;
                }
            }
            b.index.set(key, doc.str_field(&path));
            through = Some(key);
        }
        if let Some(key) = through {
            b.through = Some(key.to_string());
        }
        if !last || timed_out {
            return BuildSliceOutcome {
                index_complete: false,
                timed_out,
            };
        }
        let Some(Building { index, .. }) = self.building.take() else {
            return BuildSliceOutcome::default();
        };
        let path = index.path.clone();
        if let Some(kept) = finish_field_index(index, max_keys, &self.value_demand) {
            self.demand.remove(&kept.path);
            self.reject_cooldown.remove(&kept.path);
            self.fields.push(kept);
        } else {
            self.demand.insert(path.clone(), None);
            self.reject_cooldown.insert(path, REJECT_COOLDOWN);
        }
        BuildSliceOutcome {
            index_complete: true,
            timed_out: false,
        }
    }

    /// Indexes that take `key`'s changes: the finished ones, and the unfinished one if it
    /// has passed the key.
    fn covering<'s>(&'s mut self, key: &'s str) -> impl Iterator<Item = &'s mut FieldIndex> {
        let passed = self
            .building
            .as_mut()
            .filter(|b| b.through.as_deref().is_some_and(|t| key <= t))
            .map(|b| &mut b.index);
        self.fields.iter_mut().chain(passed)
    }

    /// Record `key`'s new document (`None` when the record left the SOW).
    pub fn update(&mut self, key: &str, after: Option<&RowDoc<'_>>, touch: IndexTouch<'_>) {
        for f in self.covering(key) {
            if after.is_some() && !touch.touches_path(&f.path) {
                continue;
            }
            f.set(key, after.and_then(|d| d.str_field(&f.path)));
        }
    }

    pub fn remove(&mut self, key: &str) {
        for f in self.covering(key) {
            f.remove(key);
        }
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    pub fn decay_reject_cooldowns(&mut self) {
        self.reject_cooldown.retain(|_, n| {
            *n = n.saturating_sub(1);
            *n > 0
        });
    }

    /// Keys (sorted) that satisfy every indexed hint of `hints` (conjuncts of one filter),
    /// when at least one is indexed and no more than `max_keys` remain. Starts from the
    /// indexed hint matching the fewest keys and intersects with the others only when that
    /// alone is over `max_keys`, as long as that visits a bounded number of keys.
    pub fn lookup(&mut self, hints: &[EqualityHint], max_keys: usize) -> Option<Vec<Arc<str>>> {
        for hint in hints {
            for v in &hint.values {
                if self.has(&hint.path) {
                    *self
                        .value_demand
                        .entry((hint.path.clone(), v.clone()))
                        .or_insert(0) += 1;
                }
            }
        }
        let mut indexed: Vec<Selection<'_>> = hints
            .iter()
            .filter_map(|h| {
                let field = self.fields.iter().find(|f| f.path == h.path)?;
                Some(Selection::new(field, &h.values))
            })
            .collect();
        indexed.sort_by_key(|s| s.total);
        let (first, rest) = indexed.split_first()?;
        let mut keys: Vec<Arc<str>> = if first.total <= max_keys {
            first.sets.iter().flat_map(|s| s.iter().cloned()).collect()
        } else if rest.is_empty() || first.total > max_keys.saturating_mul(VISITS_PER_RESULT) {
            return None;
        } else {
            let mut kept = Vec::new();
            for key in first.sets.iter().flat_map(|s| s.iter()) {
                if rest.iter().all(|s| s.holds(key)) {
                    if kept.len() == max_keys {
                        return None;
                    }
                    kept.push(key.clone());
                }
            }
            kept
        };
        keys.sort_unstable();
        Some(keys)
    }
}

/// The keys one index holds for one hint's values.
struct Selection<'a> {
    field: &'a FieldIndex,
    values: Vec<&'a str>,
    sets: Vec<&'a HashSet<Arc<str>>>,
    total: usize,
}

impl<'a> Selection<'a> {
    fn new(field: &'a FieldIndex, values: &'a [String]) -> Self {
        let mut values: Vec<&str> = values.iter().map(String::as_str).collect();
        values.sort_unstable();
        values.dedup();
        let sets: Vec<&HashSet<Arc<str>>> = values
            .iter()
            .filter_map(|v| {
                field
                    .by_value
                    .iter()
                    .find(|(k, _)| &***k == *v)
                    .map(|(_, set)| set)
            })
            .collect();
        // Each key holds one value, so the sets are disjoint.
        let total = sets.iter().map(|s| s.len()).sum();
        Self {
            field,
            values,
            sets,
            total,
        }
    }

    fn holds(&self, key: &str) -> bool {
        self.field
            .value_of
            .get(key)
            .is_some_and(|v| self.values.binary_search(&&**v).is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use volts_model::OrderRow;

    fn row(key: &str) -> OrderRow {
        OrderRow {
            key: key.into(),
            ..OrderRow::default()
        }
    }

    fn build<'a>(
        idx: &mut SowIndexes,
        path: &str,
        rows: impl Iterator<Item = (&'a str, RowDoc<'a>)>,
    ) {
        let hint = EqualityHint {
            path: vec![path.to_string()],
            values: vec!["v".into()],
        };
        for _ in 0..PROMOTE_AFTER {
            assert!(!idx.is_building());
            idx.note_scan(std::slice::from_ref(&hint));
        }
        idx.build_slice(rows, true, usize::MAX, None);
        assert!(idx.has(&hint.path));
    }

    #[test]
    fn tracks_updates_moves_and_removals() {
        let path = vec!["symbol".to_string()];
        let (a, b) = (row("a"), row("b"));
        let (da, db) = (json!({"symbol": "X"}), json!({"symbol": "Y"}));
        let mut idx = SowIndexes::default();
        build(
            &mut idx,
            "symbol",
            [
                (
                    "a",
                    RowDoc {
                        row: &a,
                        doc: Some(&da),
                    },
                ),
                (
                    "b",
                    RowDoc {
                        row: &b,
                        doc: Some(&db),
                    },
                ),
            ]
            .into_iter(),
        );
        let hint = |v: &str| EqualityHint {
            path: path.clone(),
            values: vec![v.to_string()],
        };
        assert_eq!(
            idx.lookup(&[hint("X")], usize::MAX).unwrap(),
            vec![Arc::<str>::from("a")]
        );

        let moved = json!({"symbol": "Y"});
        idx.update(
            "a",
            Some(&RowDoc {
                row: &a,
                doc: Some(&moved),
            }),
            IndexTouch::All,
        );
        assert!(idx.lookup(&[hint("X")], usize::MAX).unwrap().is_empty());
        assert_eq!(idx.lookup(&[hint("Y")], usize::MAX).unwrap().len(), 2);
        assert!(
            idx.lookup(&[hint("Y")], 1).is_none(),
            "more matches than the bound"
        );
        let both = EqualityHint {
            path: path.clone(),
            values: vec!["Y".into(), "Y".into(), "X".into()],
        };
        assert_eq!(
            idx.lookup(&[both], 2).unwrap().len(),
            2,
            "repeated values count once"
        );

        idx.remove("b");
        idx.update("a", None, IndexTouch::All);
        assert!(idx.lookup(&[hint("Y")], usize::MAX).unwrap().is_empty());
        let other = EqualityHint {
            path: vec!["venue".into()],
            values: vec!["X".into()],
        };
        assert!(idx.lookup(&[other], usize::MAX).is_none());
    }

    #[test]
    fn picks_the_most_selective_index_and_intersects_past_the_bound() {
        let rows: Vec<(String, OrderRow, serde_json::Value)> = (0..40)
            .map(|i| {
                let k = format!("k{i:02}");
                let doc = json!({"venue": if i % 2 == 0 { "A" } else { "B" }, "sym": format!("S{}", i % 10)});
                (k.clone(), row(&k), doc)
            })
            .collect();
        let mut idx = SowIndexes::default();
        for path in ["venue", "sym"] {
            build(
                &mut idx,
                path,
                rows.iter().map(|(k, r, d)| {
                    (
                        k.as_str(),
                        RowDoc {
                            row: r,
                            doc: Some(d),
                        },
                    )
                }),
            );
        }
        let hint = |path: &str, v: &[&str]| EqualityHint {
            path: vec![path.to_string()],
            values: v.iter().map(|s| s.to_string()).collect(),
        };
        let venue = hint("venue", &["A"]);
        let sym = hint("sym", &["S2", "S3"]);
        let unindexed = hint("desk", &["x"]);
        let keys = |v: Vec<Arc<str>>| v.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        // sym selects 8 keys, venue 20: sym alone is used under a bound of 8.
        let by_sym = idx
            .lookup(&[venue.clone(), sym.clone(), unindexed.clone()], 8)
            .unwrap();
        assert_eq!(by_sym.len(), 8);
        // Under a bound of 4 only the intersection fits: S2 keys are even (venue A).
        let both = idx.lookup(&[venue.clone(), sym.clone()], 4).unwrap();
        assert_eq!(keys(both), ["k02", "k12", "k22", "k32"]);
        assert!(idx.lookup(&[venue.clone(), sym.clone()], 3).is_none());
        assert!(
            idx.lookup(&[venue.clone(), sym.clone()], 1).is_none(),
            "8 candidates are more than 4 visits per result"
        );
        assert!(
            idx.lookup(&[venue], 19).is_none(),
            "nothing to intersect with"
        );
        assert!(idx.lookup(&[unindexed], usize::MAX).is_none());
    }

    #[test]
    fn a_sliced_build_is_exact_whatever_commits_between_slices() {
        let doc = |v: &str| json!({ "sym": v });
        let mut live: std::collections::BTreeMap<String, serde_json::Value> =
            (0..30).map(|i| (format!("k{i:02}"), doc("A"))).collect();
        let hint = |v: &str| EqualityHint {
            path: vec!["sym".into()],
            values: vec![v.into()],
        };
        let mut idx = SowIndexes::default();
        idx.note_scan(&[hint("A")]);
        assert!(!idx.is_live(), "one query is not enough");
        idx.note_scan(&[hint("A")]);
        let r = row("");
        for slice in 0.. {
            let after = idx.build_after().map(str::to_string);
            let rows: Vec<_> = live
                .iter()
                .filter(|(k, _)| after.as_ref().is_none_or(|a| *k > a))
                .take(7)
                .map(|(k, d)| (k.clone(), d.clone()))
                .collect();
            let last = rows.len() < 7;
            idx.build_slice(
                rows.iter().map(|(k, d)| {
                    (
                        k.as_str(),
                        RowDoc {
                            row: &r,
                            doc: Some(d),
                        },
                    )
                }),
                last,
                usize::MAX,
                None,
            );
            if last {
                break;
            }
            // One change behind the build, one ahead of it, one removal on each side.
            for (key, value) in [("k01", "B"), ("k29", "B")] {
                let d = doc(value);
                idx.update(
                    key,
                    Some(&RowDoc {
                        row: &r,
                        doc: Some(&d),
                    }),
                    IndexTouch::All,
                );
                live.insert(key.into(), d);
            }
            for key in [format!("k{:02}", slice + 2), format!("k{:02}", 28 - slice)] {
                idx.remove(&key);
                live.remove(&key);
            }
        }
        for value in ["A", "B"] {
            let want: Vec<&String> = live
                .iter()
                .filter(|(_, d)| d["sym"] == value)
                .map(|(k, _)| k)
                .collect();
            let got = idx.lookup(&[hint(value)], usize::MAX).unwrap();
            assert!(got.iter().map(|k| &**k).eq(want.iter().map(|k| k.as_str())));
        }
    }

    #[test]
    fn queried_rare_bucket_survives_skewed_field() {
        let path = vec!["side".to_string()];
        let rare = "RARE";
        let common = "COMMON";
        let rows: Vec<(String, serde_json::Value)> = (0..40)
            .map(|i| {
                let k = format!("k{i:02}");
                let side = if i == 0 { rare } else { common };
                (k, json!({ "side": side }))
            })
            .collect();
        let r = row("");
        let hint = EqualityHint {
            path: path.clone(),
            values: vec![rare.into()],
        };
        let mut idx = SowIndexes::default();
        for _ in 0..PROMOTE_AFTER {
            idx.note_scan(std::slice::from_ref(&hint));
        }
        let docs = rows.iter().map(|(k, doc)| {
            (
                k.as_str(),
                RowDoc {
                    row: &r,
                    doc: Some(doc),
                },
            )
        });
        idx.build_slice(docs, true, 5, None);
        assert!(
            idx.lookup(&[hint.clone()], usize::MAX).is_some(),
            "rare bucket stays indexed under skew"
        );
        assert_eq!(idx.lookup(&[hint], usize::MAX).unwrap().len(), 1);
    }

    #[test]
    fn a_field_that_selects_too_much_is_not_indexed_again() {
        let rows: Vec<String> = (0..20).map(|i| format!("k{i:02}")).collect();
        let (r, same) = (row(""), json!({"side": "BUY"}));
        let hint = EqualityHint {
            path: vec!["side".into()],
            values: vec!["BUY".into()],
        };
        let mut idx = SowIndexes::default();
        for _ in 0..PROMOTE_AFTER {
            idx.note_scan(std::slice::from_ref(&hint));
        }
        let docs = rows.iter().map(|k| {
            (
                k.as_str(),
                RowDoc {
                    row: &r,
                    doc: Some(&same),
                },
            )
        });
        idx.build_slice(docs, true, 10, None);
        assert!(!idx.is_live());
        for _ in 0..10 {
            idx.note_scan(std::slice::from_ref(&hint));
        }
        assert!(!idx.is_live());
    }
}
