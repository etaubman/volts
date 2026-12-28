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

use crate::doc::IndexTouch;

#[derive(Debug, Default)]
struct FieldIndex {
    path: Vec<String>,
    /// Predicates that can match each value.
    buckets: HashMap<String, Vec<usize>>,
}

#[derive(Debug)]
struct Predicate {
    filter: Filter,
    slots: SharedSlots,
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

/// Tombstone in a shared predicate's slot vector. Never a live subscription index.
const SLOT_TOMBSTONE: usize = usize::MAX;

/// Compact when at least this many holes accumulate (bounded work per removal).
const SLOT_COMPACT_HOLES: usize = 64;

/// Slots sharing one predicate, in stable subscription order.
#[derive(Debug, Default)]
struct SharedSlots {
    order: Vec<usize>,
    /// Live slot → index in `order`.
    index: HashMap<usize, usize>,
    holes: usize,
}

impl SharedSlots {
    fn len(&self) -> usize {
        self.order.len().saturating_sub(self.holes)
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn push(&mut self, slot: usize) {
        if self.holes >= SLOT_COMPACT_HOLES && self.holes * 2 >= self.order.len() {
            self.compact();
        }
        let pos = self.order.len();
        self.order.push(slot);
        self.index.insert(slot, pos);
    }

    fn remove(&mut self, slot: usize) -> bool {
        let Some(&pos) = self.index.get(&slot) else {
            return false;
        };
        if self.order[pos] == SLOT_TOMBSTONE {
            return false;
        }
        self.order[pos] = SLOT_TOMBSTONE;
        self.index.remove(&slot);
        self.holes += 1;
        true
    }

    fn compact(&mut self) {
        if self.holes == 0 {
            return;
        }
        let mut write = 0;
        for read in 0..self.order.len() {
            let s = self.order[read];
            if s != SLOT_TOMBSTONE {
                if write != read {
                    self.order[write] = s;
                    self.index.insert(s, write);
                }
                write += 1;
            }
        }
        self.order.truncate(write);
        self.holes = 0;
    }

    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.order.iter().copied().filter(|s| *s != SLOT_TOMBSTONE)
    }
}

#[derive(Debug, Default)]
pub struct SubscriptionRouter {
    fields: Vec<FieldIndex>,
    scan: Vec<usize>,
    /// Predicate id → position in `scan` for O(1) removal when the last slot ends.
    scan_pos: HashMap<usize, usize>,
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
    fn remove_from_scan(&mut self, id: usize) {
        let Some(pos) = self.scan_pos.remove(&id) else {
            return;
        };
        let last = self.scan.len() - 1;
        if pos != last {
            let moved = self.scan[last];
            self.scan[pos] = moved;
            self.scan_pos.insert(moved, pos);
        }
        self.scan.pop();
    }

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
            None => {
                let pos = self.scan.len();
                self.scan.push(id);
                self.scan_pos.insert(id, pos);
            }
        }
        self.predicates[id] = Some(Predicate {
            filter,
            slots: SharedSlots::default(),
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
        if !p.slots.remove(slot) {
            return;
        }
        if !p.slots.is_empty() {
            return;
        }
        let Some(p) = self.predicates[id].take() else {
            return;
        };
        self.free.push(id);
        self.by_filter.remove(&filter_key(&p.filter));
        let Some((path, values)) = p.route else {
            self.remove_from_scan(id);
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

    /// Filter for a predicate id returned by [`Self::candidates`].
    pub fn predicate_filter(&self, id: usize) -> &Filter {
        match self.predicates[id].as_ref() {
            Some(p) => &p.filter,
            None => unreachable!("no route leads to a removed predicate"),
        }
    }

    /// Slots subscribed with this predicate, in stable insertion order.
    pub fn predicate_slots(&self, id: usize) -> impl Iterator<Item = usize> + '_ {
        match self.predicates[id].as_ref() {
            Some(p) => p.slots.iter(),
            None => unreachable!("no route leads to a removed predicate"),
        }
    }

    /// Predicates whose membership may change for a record moving from `before` to
    /// `after`, each once.
    pub fn candidates(
        &mut self,
        before: Option<&impl FieldSource>,
        after: Option<&impl FieldSource>,
        touch: IndexTouch<'_>,
        out: &mut Vec<usize>,
    ) {
        out.clear();
        out.extend_from_slice(&self.scan);
        self.calls += 1;
        let amendment =
            matches!(touch, IndexTouch::Amend(_)) && before.is_some() && after.is_some();
        for idx in &self.fields {
            let only_after_bucket = amendment && !touch.touches_path(&idx.path);
            let is = after.and_then(|d| str_at(d, &idx.path));
            if only_after_bucket {
                if let Some(v) = is {
                    for &id in idx.buckets.get(v).into_iter().flatten() {
                        if let Some(p) = &mut self.predicates[id] {
                            if p.seen != self.calls {
                                p.seen = self.calls;
                                out.push(id);
                            }
                        }
                    }
                }
                continue;
            }
            let was = before.and_then(|d| str_at(d, &idx.path));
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
        routed_slots(r, before, after, IndexTouch::All, false)
    }

    fn routed_slots(
        r: &mut SubscriptionRouter,
        before: Option<&Value>,
        after: Option<&Value>,
        touch: IndexTouch<'_>,
        skip_inactive_predicates: bool,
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
        r.candidates(before.as_ref(), after.as_ref(), touch, &mut ids);
        let mut out = Vec::new();
        for id in ids {
            let filter = r.predicate_filter(id);
            let was = before.as_ref().is_some_and(|d| filter.matches_source(d));
            let is = after.as_ref().is_some_and(|d| filter.matches_source(d));
            if skip_inactive_predicates && !was && !is {
                continue;
            }
            out.extend(r.predicate_slots(id));
        }
        out.sort_unstable();
        out
    }

    fn oracle_slots(
        live: &std::collections::HashMap<usize, &Filter>,
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> Vec<usize> {
        let mut out = Vec::new();
        for (&slot, filter) in live {
            let was = before.is_some_and(|d| filter.matches_value(d));
            let is = after.is_some_and(|d| filter.matches_value(d));
            if was || is {
                out.push(slot);
            }
        }
        out.sort_unstable();
        out
    }

    #[test]
    fn amendment_unchanged_deps_see_candidate_once() {
        let mut r = SubscriptionRouter::default();
        let f = Filter::parse("/venue = 'X' AND /tag = 'a'").unwrap();
        r.insert(0, &f);
        let row = OrderRow {
            key: "k".into(),
            ..OrderRow::default()
        };
        let before_doc = json!({"venue": "X", "tag": "a", "qty": 1});
        let after_doc = json!({"venue": "X", "tag": "a", "qty": 9});
        let before = RowDoc {
            row: &row,
            doc: Some(&before_doc),
        };
        let after = RowDoc {
            row: &row,
            doc: Some(&after_doc),
        };
        assert!(f.amendment_dependencies_unchanged(
            &[("qty".into(), Some(json!(1)))].into_iter().collect()
        ));
        let mut ids = Vec::new();
        let changed = [("qty".into(), Some(json!(9)))].into_iter().collect();
        r.candidates(
            Some(&before),
            Some(&after),
            IndexTouch::Amend(&changed),
            &mut ids,
        );
        assert_eq!(ids.len(), 1);
    }

    #[test]
    fn same_field_or_routes_like_in() {
        let mut r = SubscriptionRouter::default();
        r.insert(
            0,
            &Filter::parse("/desk = 'A' OR /desk = 'B' OR /desk = 'C'").unwrap(),
        );
        assert_eq!(r.field_count(), 1);
        let doc = json!({"desk": "B"});
        assert_eq!(slots(&mut r, None, Some(&doc)), vec![0]);
        let other = json!({"desk": "Z"});
        assert!(slots(&mut r, None, Some(&other)).is_empty());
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
    fn identical_shared_slots_keep_stable_survivor_order() {
        let filter = Filter::parse("/desk = 'A'").unwrap();
        let mut r = SubscriptionRouter::default();
        for slot in 0..256 {
            r.insert(slot, &filter);
        }
        for slot in (0..256).step_by(2) {
            r.remove(slot);
        }
        let row = OrderRow {
            key: "k".into(),
            ..OrderRow::default()
        };
        let doc = json!({"desk": "A"});
        let after = RowDoc {
            row: &row,
            doc: Some(&doc),
        };
        let mut ids = Vec::new();
        r.candidates(None::<&RowDoc<'_>>, Some(&after), IndexTouch::All, &mut ids);
        assert_eq!(ids.len(), 1);
        let survivors: Vec<_> = r.predicate_slots(ids[0]).collect();
        let want: Vec<_> = (1..256).step_by(2).collect();
        assert_eq!(survivors, want);
    }

    #[test]
    fn recycled_predicate_slot_storage_is_fresh() {
        let f1 = Filter::parse("/desk = 'A'").unwrap();
        let f2 = Filter::parse("/desk = 'B'").unwrap();
        let mut r = SubscriptionRouter::default();
        for slot in 0..128 {
            r.insert(slot, &f1);
        }
        for slot in 0..128 {
            r.remove(slot);
        }
        assert!(r.is_empty());
        r.insert(0, &f2);
        let mut ids = Vec::new();
        let doc = json!({"desk": "B"});
        let row = OrderRow {
            key: "k".into(),
            ..OrderRow::default()
        };
        let after = RowDoc {
            row: &row,
            doc: Some(&doc),
        };
        r.candidates(None::<&RowDoc<'_>>, Some(&after), IndexTouch::All, &mut ids);
        assert_eq!(ids.len(), 1);
        assert_eq!(r.predicate_slots(ids[0]).collect::<Vec<_>>(), vec![0]);
    }

    #[test]
    fn inactive_shared_predicate_skips_slot_scan() {
        for n in [1usize, 100, 20_000] {
            let filter = Filter::parse("/desk = 'A'").unwrap();
            let mut r = SubscriptionRouter::default();
            for slot in 0..n {
                r.insert(slot, &filter);
            }
            let miss = json!({"desk": "Z"});
            let hit = json!({"desk": "A"});
            let routed_inactive = routed_slots(&mut r, None, Some(&miss), IndexTouch::All, true);
            assert!(routed_inactive.is_empty(), "n={n}");
            let mut live = std::collections::HashMap::new();
            for slot in 0..n {
                live.insert(slot, &filter);
            }
            assert_eq!(routed_inactive, oracle_slots(&live, None, Some(&miss)));
            let routed_hit = routed_slots(&mut r, None, Some(&hit), IndexTouch::All, true);
            assert_eq!(routed_hit.len(), n);
            let removed = routed_slots(&mut r, Some(&hit), Some(&miss), IndexTouch::All, true);
            assert_eq!(removed.len(), n);
            assert_eq!(removed, oracle_slots(&live, Some(&hit), Some(&miss)));
        }
    }

    #[test]
    fn amendment_routing_matches_oracle_with_many_slots() {
        let filter = Filter::parse("/venue = 'X' AND /tag = 'a'").unwrap();
        for n in [1usize, 100, 20_000] {
            let mut r = SubscriptionRouter::default();
            for slot in 0..n {
                r.insert(slot, &filter);
            }
            let before_doc = json!({"venue": "X", "tag": "a", "qty": 1});
            let after_doc = json!({"venue": "X", "tag": "a", "qty": 9});
            let changed = [("qty".into(), Some(json!(9)))].into_iter().collect();
            let routed = routed_slots(
                &mut r,
                Some(&before_doc),
                Some(&after_doc),
                IndexTouch::Amend(&changed),
                true,
            );
            assert_eq!(routed.len(), n, "n={n}");
            let mut live = std::collections::HashMap::new();
            for slot in 0..n {
                live.insert(slot, &filter);
            }
            assert_eq!(
                routed,
                oracle_slots(&live, Some(&before_doc), Some(&after_doc))
            );
        }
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
