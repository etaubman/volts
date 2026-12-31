//! Shared ranked evaluator for one authorized plan.
//!
//! Incremental updates publish one immutable revision per complete cut.
//! Private per-stream execution stays authoritative until the P16 switch.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde_json::Value;

use crate::plan_identity::SortIdentity;

pub const SOURCE_LIMIT: usize = 4096;
pub const HISTORY_REVISIONS: usize = 256;
pub const HISTORY_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct RankedRow {
    pub key: String,
    pub version: u64,
    pub data: Arc<Value>,
}

#[derive(Clone, Debug)]
pub struct RankedRevision {
    pub cut: u64,
    pub keys: Arc<Vec<String>>,
    pub rows: Arc<BTreeMap<String, RankedRow>>,
    pub bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvalFault {
    Budget,
    Gap,
    Retention,
}

pub struct RankedEval {
    sort: Vec<SortIdentity>,
    rows: BTreeMap<String, RankedRow>,
    order: Vec<String>,
    held: usize,
    cut: u64,
    history: VecDeque<RankedRevision>,
    history_bytes: usize,
    predicate_calls: u64,
}

impl RankedEval {
    pub fn new(sort: Vec<SortIdentity>) -> Self {
        Self {
            sort,
            rows: BTreeMap::new(),
            order: Vec::new(),
            held: 0,
            cut: 0,
            history: VecDeque::new(),
            history_bytes: 0,
            predicate_calls: 0,
        }
    }

    pub fn predicate_calls(&self) -> u64 {
        self.predicate_calls
    }

    pub fn cut(&self) -> u64 {
        self.cut
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn ordered_keys(&self) -> &[String] {
        &self.order
    }

    pub fn row(&self, key: &str) -> Option<&RankedRow> {
        self.rows.get(key)
    }

    /// Replace the authorized image at a complete cut. Over-limit work is rejected
    /// before any partial image is published.
    pub fn rebuild<F>(
        &mut self,
        cut: u64,
        incoming: Vec<RankedRow>,
        mut matches: F,
    ) -> Result<(), EvalFault>
    where
        F: FnMut(&Value) -> bool,
    {
        if incoming.len() > SOURCE_LIMIT {
            return Err(EvalFault::Budget);
        }
        let mut next = BTreeMap::new();
        let mut held = 0usize;
        for row in incoming {
            self.predicate_calls += 1;
            if !matches(&row.data) {
                continue;
            }
            held += row_cost(&row);
            if next.len() >= SOURCE_LIMIT || held > HISTORY_BYTES {
                return Err(EvalFault::Budget);
            }
            next.insert(row.key.clone(), row);
        }
        self.rows = next;
        self.held = held;
        self.resort();
        self.cut = cut;
        self.publish()
    }

    /// Apply one complete source change. Interior transaction cuts must not call this.
    pub fn apply<F>(
        &mut self,
        cut: u64,
        key: String,
        version: u64,
        data: Option<Arc<Value>>,
        mut matches: F,
    ) -> Result<(), EvalFault>
    where
        F: FnMut(&Value) -> bool,
    {
        if cut <= self.cut {
            return Err(EvalFault::Gap);
        }
        if let Some(previous) = self.rows.remove(&key) {
            self.held = self.held.saturating_sub(row_cost(&previous));
            self.order.retain(|item| item != &key);
        }
        if let Some(data) = data {
            self.predicate_calls += 1;
            if matches(&data) {
                if self.rows.len() >= SOURCE_LIMIT {
                    return Err(EvalFault::Budget);
                }
                let row = RankedRow {
                    key: key.clone(),
                    version,
                    data,
                };
                let cost = row_cost(&row);
                if self.held + cost > HISTORY_BYTES {
                    return Err(EvalFault::Budget);
                }
                self.held += cost;
                self.rows.insert(key, row);
                self.resort();
            }
        }
        self.cut = cut;
        self.publish()
    }

    pub fn window(&self, offset: usize, limit: usize) -> Vec<RankedRow> {
        self.order
            .iter()
            .skip(offset)
            .take(limit)
            .filter_map(|key| self.rows.get(key).cloned())
            .collect()
    }

    pub fn revision_at(&self, cut: u64) -> Result<RankedRevision, EvalFault> {
        if cut == self.cut {
            return Ok(self.current_revision());
        }
        self.history
            .iter()
            .find(|revision| revision.cut == cut)
            .cloned()
            .ok_or(EvalFault::Retention)
    }

    pub fn suffix_after(&self, cut: u64) -> Result<Vec<RankedRevision>, EvalFault> {
        if cut > self.cut {
            return Err(EvalFault::Gap);
        }
        if cut
            < self
                .history
                .front()
                .map(|item| item.cut)
                .unwrap_or(self.cut)
            && cut != self.cut
        {
            return Err(EvalFault::Retention);
        }
        Ok(self
            .history
            .iter()
            .filter(|revision| revision.cut > cut)
            .cloned()
            .collect())
    }

    fn resort(&mut self) {
        let rows = &self.rows;
        let sort = &self.sort;
        self.order = rows.keys().cloned().collect();
        self.order.sort_by(|left, right| {
            compare_rows(sort, rows.get(left).unwrap(), rows.get(right).unwrap())
        });
    }

    fn publish(&mut self) -> Result<(), EvalFault> {
        let revision = self.current_revision();
        self.history_bytes += revision.bytes;
        self.history.push_back(revision);
        while self.history.len() > HISTORY_REVISIONS || self.history_bytes > HISTORY_BYTES {
            if let Some(old) = self.history.pop_front() {
                self.history_bytes = self.history_bytes.saturating_sub(old.bytes);
            } else {
                break;
            }
        }
        Ok(())
    }

    fn current_revision(&self) -> RankedRevision {
        RankedRevision {
            cut: self.cut,
            keys: Arc::new(self.order.clone()),
            rows: Arc::new(self.rows.clone()),
            bytes: self.held + self.order.len() * 24,
        }
    }
}

fn row_cost(row: &RankedRow) -> usize {
    row.data.to_string().len() + row.key.len() + 96
}

pub fn compare_rows(
    sort: &[SortIdentity],
    left: &RankedRow,
    right: &RankedRow,
) -> std::cmp::Ordering {
    for spec in sort {
        let order = compare_field(
            spec,
            left.data.get(&spec.field),
            right.data.get(&spec.field),
        );
        if !order.is_eq() {
            return order;
        }
    }
    left.key.cmp(&right.key)
}

fn compare_field(
    spec: &SortIdentity,
    left: Option<&Value>,
    right: Option<&Value>,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let order = match (left, right) {
        (None, None) => Ordering::Equal,
        (None, _) => Ordering::Greater,
        (_, None) => Ordering::Less,
        (Some(Value::Null), Some(Value::Null)) => Ordering::Equal,
        (Some(Value::Null), _) => Ordering::Greater,
        (_, Some(Value::Null)) => Ordering::Less,
        (Some(left), Some(right)) => match (left, right) {
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Number(a), Value::Number(b)) => decimal_cmp(&a.to_string(), &b.to_string()),
            (Value::String(a), Value::String(b)) if spec.exact => decimal_cmp(a, b),
            (Value::String(a), Value::String(b)) => a.cmp(b),
            _ => kind(left).cmp(&kind(right)),
        },
    };
    if spec.dir == "desc" {
        order.reverse()
    } else {
        order
    }
}

fn decimal_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    fn parts(v: &str) -> (bool, &str, &str) {
        let unsigned = v.trim_start_matches('-');
        let (whole, frac) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        (
            v.starts_with('-') && (whole != "0" || !frac.trim_end_matches('0').is_empty()),
            whole,
            frac.trim_end_matches('0'),
        )
    }
    let (negative, x, xf) = parts(a);
    let (other, y, yf) = parts(b);
    if negative != other {
        return other.cmp(&negative);
    }
    let order = x
        .len()
        .cmp(&y.len())
        .then_with(|| x.cmp(y))
        .then_with(|| xf.cmp(yf));
    if negative {
        order.reverse()
    } else {
        order
    }
}

fn kind(value: &Value) -> u8 {
    match value {
        Value::Bool(_) => 0,
        Value::Number(_) => 1,
        Value::String(_) => 2,
        _ => 3,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sort_qty() -> Vec<SortIdentity> {
        vec![SortIdentity {
            field: "qty".into(),
            dir: "asc".into(),
            nulls: "last".into(),
            exact: false,
        }]
    }

    fn row(key: &str, version: u64, qty: i64) -> RankedRow {
        RankedRow {
            key: key.into(),
            version,
            data: Arc::new(json!({"qty": qty, "status": "WORKING"})),
        }
    }

    /// Independent full rebuild. Does not call RankedEval helpers.
    fn oracle(rows: &[RankedRow]) -> Vec<String> {
        let mut items = rows.to_vec();
        items.sort_by(|a, b| {
            let aq = a.data["qty"].as_i64().unwrap_or(i64::MAX);
            let bq = b.data["qty"].as_i64().unwrap_or(i64::MAX);
            aq.cmp(&bq).then(a.key.cmp(&b.key))
        });
        items.into_iter().map(|row| row.key).collect()
    }

    #[test]
    fn ten_thousand_mixed_transitions_match_full_rebuild() {
        let mut eval = RankedEval::new(sort_qty());
        let mut image: BTreeMap<String, RankedRow> = BTreeMap::new();
        eval.rebuild(0, vec![], |_| true).unwrap();
        let mut cut = 0u64;
        for step in 1..=10_000u64 {
            cut += 1;
            let key = format!("k{}", step % 40);
            if step % 11 == 0 {
                image.remove(&key);
                eval.apply(cut, key, cut, None, |_| true).unwrap();
            } else {
                let next = row(&key, cut, ((step * 7) % 97) as i64);
                image.insert(key.clone(), next.clone());
                eval.apply(cut, key, cut, Some(next.data), |_| true)
                    .unwrap();
            }
            if step % 17 == 0 {
                // Transaction-end cut: publish once after a private pair of updates.
                cut += 1;
                let extra = format!("k{}", (step + 3) % 40);
                let next = row(&extra, cut, ((step * 3) % 89) as i64);
                image.insert(extra.clone(), next.clone());
                eval.apply(cut, extra, cut, Some(next.data), |_| true)
                    .unwrap();
            }
            let expected = oracle(&image.values().cloned().collect::<Vec<_>>());
            assert_eq!(
                eval.ordered_keys(),
                expected.as_slice(),
                "cut {}",
                eval.cut()
            );
        }
    }

    #[test]
    fn held_snapshot_keeps_suffix_or_reports_retention() {
        let mut eval = RankedEval::new(sort_qty());
        eval.rebuild(1, vec![row("A", 1, 1)], |_| true).unwrap();
        let held = eval.revision_at(1).unwrap();
        eval.apply(2, "B".into(), 2, Some(row("B", 2, 2).data), |_| true)
            .unwrap();
        eval.apply(3, "A".into(), 3, Some(row("A", 3, 0).data), |_| true)
            .unwrap();
        let suffix = eval.suffix_after(held.cut).unwrap();
        assert_eq!(
            suffix.iter().map(|item| item.cut).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(held.keys.as_slice(), ["A"]);
        for _ in 0..HISTORY_REVISIONS + 2 {
            let cut = eval.cut() + 1;
            eval.apply(
                cut,
                "B".into(),
                cut,
                Some(row("B", cut, cut as i64).data),
                |_| true,
            )
            .unwrap();
        }
        assert_eq!(eval.revision_at(1).unwrap_err(), EvalFault::Retention);
        assert_eq!(eval.suffix_after(1).unwrap_err(), EvalFault::Retention);
    }

    #[test]
    fn source_limits_reject_over_cap_without_partial_accept() {
        for count in [125usize, 1_000, 4_096] {
            let mut eval = RankedEval::new(sort_qty());
            let rows = (0..count)
                .map(|i| row(&format!("k{i:04}"), i as u64 + 1, i as i64))
                .collect::<Vec<_>>();
            eval.rebuild(1, rows, |_| true).unwrap();
            assert_eq!(eval.len(), count);
        }
        let mut eval = RankedEval::new(sort_qty());
        eval.rebuild(1, vec![row("keep", 1, 1)], |_| true).unwrap();
        let too_many = (0..SOURCE_LIMIT + 1)
            .map(|i| row(&format!("k{i:04}"), i as u64 + 1, i as i64))
            .collect::<Vec<_>>();
        assert_eq!(eval.rebuild(2, too_many, |_| true), Err(EvalFault::Budget));
        assert_eq!(eval.len(), 1);
        assert_eq!(eval.ordered_keys(), ["keep"]);
    }
}
