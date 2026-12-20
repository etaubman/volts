//! Incremental GROUP BY aggregates with exact retractions.

use std::collections::{BTreeMap, HashMap};

use sha2::{Digest, Sha256};
use volts_types::VoltsError;

use crate::record::{GroupAgg, GroupKey, TradeOrder};

#[derive(Debug, Default)]
pub struct CountedValues {
    values: BTreeMap<i64, u64>,
}

impl CountedValues {
    pub fn add(&mut self, v: i64) {
        *self.values.entry(v).or_insert(0) += 1;
    }

    pub fn remove(&mut self, v: i64) {
        if let Some(c) = self.values.get_mut(&v) {
            *c -= 1;
            if *c == 0 {
                self.values.remove(&v);
            }
        }
    }

    pub fn min(&self) -> Option<i64> {
        self.values.keys().next().copied()
    }

    pub fn max(&self) -> Option<i64> {
        self.values.keys().next_back().copied()
    }
}

#[derive(Debug, Default)]
struct GroupState {
    agg: GroupAgg,
    minmax: CountedValues,
}

#[derive(Debug, Default)]
pub struct GroupedView {
    groups: BTreeMap<GroupKey, GroupState>,
    per_order: HashMap<String, (GroupKey, i64)>,
    source_watermark: u64,
    completed_watermark: u64,
}

impl GroupedView {
    pub fn source_watermark(&self) -> u64 {
        self.source_watermark
    }

    pub fn completed_watermark(&self) -> u64 {
        self.completed_watermark
    }

    pub fn set_completed_watermark(&mut self, w: u64) {
        self.completed_watermark = w;
    }

    pub fn apply_order(&mut self, offset: u64, order: &TradeOrder) -> Result<(), VoltsError> {
        self.source_watermark = offset;
        if let Some((old_key, old_qty)) = self.per_order.remove(&order.order_key) {
            self.retract_contribution(&old_key, old_qty)?;
        }
        if order.deleted {
            return Ok(());
        }
        let key = GroupKey {
            desk: order.desk.clone(),
            currency: order.currency.clone(),
        };
        self.per_order
            .insert(order.order_key.clone(), (key.clone(), order.quantity));
        self.add_contribution(&key, order.quantity)?;
        Ok(())
    }

    fn add_contribution(&mut self, key: &GroupKey, qty: i64) -> Result<(), VoltsError> {
        let st = self.groups.entry(key.clone()).or_default();
        st.agg.add_qty(qty)?;
        st.minmax.add(qty);
        st.agg.min_qty = st.minmax.min();
        st.agg.max_qty = st.minmax.max();
        Ok(())
    }

    fn retract_contribution(&mut self, key: &GroupKey, qty: i64) -> Result<(), VoltsError> {
        if let Some(st) = self.groups.get_mut(key) {
            st.minmax.remove(qty);
            st.agg.retract_qty(qty)?;
            st.agg.min_qty = st.minmax.min();
            st.agg.max_qty = st.minmax.max();
            if st.agg.count == 0 {
                self.groups.remove(key);
            }
        }
        Ok(())
    }

    pub fn group_aggs(&self) -> BTreeMap<GroupKey, GroupAgg> {
        self.groups
            .iter()
            .map(|(k, st)| (k.clone(), st.agg))
            .collect()
    }

    pub fn digest(&self) -> String {
        let mut h = Sha256::new();
        for (k, st) in &self.groups {
            h.update(k.desk.as_bytes());
            h.update(k.currency.as_bytes());
            h.update(st.agg.count.to_le_bytes());
            h.update(st.agg.sum_qty.to_le_bytes());
            if let Some(mn) = st.agg.min_qty {
                h.update(mn.to_le_bytes());
            }
            if let Some(mx) = st.agg.max_qty {
                h.update(mx.to_le_bytes());
            }
        }
        hex::encode(h.finalize())
    }
}

pub fn scan_aggregate(orders: &BTreeMap<String, TradeOrder>) -> BTreeMap<GroupKey, GroupAgg> {
    let mut out = BTreeMap::new();
    for o in orders.values() {
        if o.deleted {
            continue;
        }
        let key = GroupKey {
            desk: o.desk.clone(),
            currency: o.currency.clone(),
        };
        let entry = out.entry(key).or_insert_with(GroupAgg::default);
        if entry.add_qty(o.quantity).is_err() {
            continue;
        }
    }
    for (key, agg) in out.iter_mut() {
        let mut mm = CountedValues::default();
        for o in orders.values() {
            if o.deleted {
                continue;
            }
            if o.desk == key.desk && o.currency == key.currency {
                mm.add(o.quantity);
            }
        }
        agg.min_qty = mm.min();
        agg.max_qty = mm.max();
    }
    out
}
