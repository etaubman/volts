//! Inverted subscription routing: exact-match buckets on hot fields plus a residual scan list.
//!
//! A subscription whose filter has a top-level conjunct `/field = 'v'` (or `/field IN (...)`)
//! can only change membership for records where `field` equals one of those values before or
//! after the mutation, so only those buckets are consulted. Everything else (match-all,
//! OR/range/LIKE-only filters) sits on the scan list and is evaluated directly.
//!
//! Subscriptions with the same filter share one predicate: a commit evaluates it once,
//! however many of them there are. A field path is probed only while a live predicate needs
//! it.

use std::collections::HashMap;

use volts_model::{FieldRef, FieldSource, Filter};

#[derive(Debug, Default)]
struct FieldIndex {
    path: Vec<String>,
    /// Predicates that can match each value.
    buckets: HashMap<String, Vec<usize>>,
}

#[derive(Debug)]
struct Predicate {
    filter: Filter,
    slots: Vec<usize>,
    /// Indexed field and its values; `None` on the scan list.
    route: Option<(Vec<String>, Vec<String>)>,
    /// The [`SubscriptionRouter::candidates`] call that last returned it.
    seen: u64,
}

/// `Filter::parse` depends on nothing but the source text.
type FilterKey = (bool, String);

fn filter_key(filter: &Filter) -> FilterKey {
    (filter.is_match_all(), filter.source().to_string())
}

#[derive(Debug, Default)]
pub struct SubscriptionRouter {
    fields: Vec<FieldIndex>,
    scan: Vec<usize>,
    predicates: Vec<Option<Predicate>>,
    free: Vec<usize>,
    by_filter: HashMap<FilterKey, usize>,
    /// Predicate of each subscribed slot.
    of_slot: HashMap<usize, usize>,
    calls: u64,
}

fn str_at<'a>(doc: &'a impl FieldSource, path: &[String]) -> Option<&'a str> {
    match doc.field(path) {
        FieldRef::Str(s) => Some(s),
        _ => None,
    }
}

impl SubscriptionRouter {
    pub fn insert(&mut self, slot: usize, filter: &Filter) {
        self.remove(slot);
        let key = filter_key(filter);
        let id = match self.by_filter.get(&key) {
            Some(&id) => id,
            None => {
                let id = self.add_predicate(filter.clone());
                self.by_filter.insert(key, id);
                id
            }
        };
        if let Some(p) = &mut self.predicates[id] {
            p.slots.push(slot);
        }
        self.of_slot.insert(slot, id);
    }

    fn add_predicate(&mut self, filter: Filter) -> usize {
        let id = self.free.pop().unwrap_or_else(|| {
            self.predicates.push(None);
            self.predicates.len() - 1
        });
        let route = filter.equality_hint().map(|hint| {
            let mut values = hint.values;
            values.sort();
            values.dedup();
            (hint.path, values)
        });
        match &route {
            Some((path, values)) => {
                let field = match self.fields.iter().position(|f| f.path == *path) {
                    Some(i) => i,
                    None => {
                        self.fields.push(FieldIndex {
                            path: path.clone(),
                            buckets: HashMap::new(),
                        });
                        self.fields.len() - 1
                    }
                };
                let buckets = &mut self.fields[field].buckets;
                for v in values {
                    buckets.entry(v.clone()).or_default().push(id);
                }
            }
            None => self.scan.push(id),
        }
        self.predicates[id] = Some(Predicate {
            filter,
            slots: Vec::new(),
            route,
            seen: 0,
        });
        id
    }

    pub fn remove(&mut self, slot: usize) {
        let Some(id) = self.of_slot.remove(&slot) else {
            return;
        };
        let Some(p) = &mut self.predicates[id] else {
            return;
        };
        p.slots.retain(|s| *s != slot);
        if !p.slots.is_empty() {
            return;
        }
        let Some(p) = self.predicates[id].take() else {
            return;
        };
        self.free.push(id);
        self.by_filter.remove(&filter_key(&p.filter));
        let Some((path, values)) = p.route else {
            self.scan.retain(|s| *s != id);
            return;
        };
        let Some(field) = self.fields.iter().position(|f| f.path == path) else {
            return;
        };
        let buckets = &mut self.fields[field].buckets;
        for v in values {
            if let Some(bucket) = buckets.get_mut(&v) {
                bucket.retain(|s| *s != id);
                if bucket.is_empty() {
                    buckets.remove(&v);
                }
            }
        }
        if buckets.is_empty() {
            self.fields.swap_remove(field);
        }
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    pub fn is_empty(&self) -> bool {
        self.of_slot.is_empty()
    }

    /// Subscriptions routed by a field value.
    pub fn indexed_len(&self) -> usize {
        let indexed = |p: &&Predicate| p.route.is_some();
        self.predicates
            .iter()
            .flatten()
            .filter(indexed)
            .map(|p| p.slots.len())
            .sum()
    }

    /// Field paths a commit probes.
    #[cfg(test)]
    fn field_count(&self) -> usize {
        self.fields.len()
    }

    /// The filter of a predicate [`Self::candidates`] returned, and the slots subscribed
    /// with it.
    pub fn predicate(&self, id: usize) -> (&Filter, &[usize]) {
        match self.predicates[id].as_ref() {
            Some(p) => (&p.filter, &p.slots),
            None => unreachable!("no route leads to a removed predicate"),
        }
    }

    /// Predicates whose membership may change for a record moving from `before` to
    /// `after`, each once.
    pub fn candidates(
        &mut self,
        before: Option<&impl FieldSource>,
        after: Option<&impl FieldSource>,
        out: &mut Vec<usize>,
    ) {
        out.clear();
        out.extend_from_slice(&self.scan);
        self.calls += 1;
        for idx in &self.fields {
            let was = before.and_then(|d| str_at(d, &idx.path));
            let is = after.and_then(|d| str_at(d, &idx.path));
            let moved = if was == is { None } else { was };
            for v in [is, moved].into_iter().flatten() {
                for &id in idx.buckets.get(v).into_iter().flatten() {
                    if let Some(p) = &mut self.predicates[id] {
                        if p.seen != self.calls {
                            p.seen = self.calls;
                            out.push(id);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use volts_model::{OrderRow, RowDoc};

    fn slots(
        r: &mut SubscriptionRouter,
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> Vec<usize> {
        let row = OrderRow {
            key: "k".into(),
            ..OrderRow::default()
        };
        let before = before.map(|doc| RowDoc {
            row: &row,
            doc: Some(doc),
        });
        let after = after.map(|doc| RowDoc {
            row: &row,
            doc: Some(doc),
        });
        let mut ids = Vec::new();
        r.candidates(before.as_ref(), after.as_ref(), &mut ids);
        let mut out: Vec<usize> = ids
            .iter()
            .flat_map(|id| r.predicate(*id).1.to_vec())
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn buckets_route_only_matching_values() {
        let mut r = SubscriptionRouter::default();
        r.insert(0, &Filter::parse("/desk = 'EMEA'").unwrap());
        r.insert(1, &Filter::parse("/desk = 'AMER'").unwrap());
        r.insert(
            2,
            &Filter::parse("/venue IN ('XNAS','ARCX') AND /px > 10").unwrap(),
        );
        r.insert(3, &Filter::match_all());
        let doc = json!({"desk": "EMEA", "venue": "XNAS"});
        assert_eq!(slots(&mut r, None, Some(&doc)), vec![0, 2, 3]);
        let moved = json!({"desk": "AMER", "venue": "ARCX"});
        assert_eq!(slots(&mut r, Some(&doc), Some(&moved)), vec![0, 1, 2, 3]);
        r.remove(0);
        assert_eq!(slots(&mut r, None, Some(&doc)), vec![2, 3]);
        assert_eq!(r.indexed_len(), 2);
    }

    #[test]
    fn a_route_costs_nothing_once_its_subscriptions_end() {
        let mut r = SubscriptionRouter::default();
        r.insert(0, &Filter::parse("/desk = 'A'").unwrap());
        for i in 0..10_000 {
            r.insert(1, &Filter::parse(&format!("/f{i} = 'x'")).unwrap());
        }
        assert_eq!(r.field_count(), 2);
        r.remove(1);
        assert_eq!(r.field_count(), 1);
        assert!(r.predicates.len() <= 2, "predicate ids are reused");
        assert_eq!(slots(&mut r, None, Some(&json!({"desk": "A"}))), vec![0]);
        r.remove(0);
        assert!(r.is_empty() && r.fields.is_empty() && r.by_filter.is_empty());
    }

    #[test]
    fn random_churn_never_misses_a_membership_change() {
        let filters = [
            "/desk = 'A'",
            "/desk IN ('A', 'B')",
            "/venue = 'X' AND /desk = 'B'",
            "/venue IN ('X', 'Y')",
            "/desk = 'A' OR /venue = 'Y'",
        ];
        let filters: Vec<Filter> = filters.iter().map(|f| Filter::parse(f).unwrap()).collect();
        let mut state = 9u64;
        let mut next = |n: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) % n) as usize
        };
        let mut r = SubscriptionRouter::default();
        let mut live: HashMap<usize, usize> = HashMap::new();
        for _ in 0..5_000 {
            let slot = next(40);
            if next(3) == 0 {
                r.remove(slot);
                live.remove(&slot);
            } else {
                let f = next(filters.len() as u64);
                r.insert(slot, &filters[f]);
                live.insert(slot, f);
            }
            let docs = [0, 1].map(|_| {
                let (desk, venue) = (["A", "B", "C"][next(3)], ["X", "Y", "Z"][next(3)]);
                json!({"desk": desk, "venue": venue})
            });
            let routed = slots(&mut r, Some(&docs[0]), Some(&docs[1]));
            for (slot, f) in &live {
                let hit = docs.iter().any(|d| filters[*f].matches_value(d));
                assert!(!hit || routed.contains(slot));
            }
            let mut unique = routed.clone();
            unique.dedup();
            assert_eq!(unique, routed);
        }
    }
}
