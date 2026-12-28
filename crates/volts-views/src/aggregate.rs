//! Incremental GROUP BY aggregates with exact retractions.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use volts_types::VoltsError;

use crate::image::{digest_groups, GroupImage, CHUNK_GROUPS};
use crate::record::{GroupAgg, GroupKey, TradeOrder};

/// Track multiplicity as well as order. Retracting one of two equal minima
/// must leave the other value available as the group minimum.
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

/// Per-desk and currency totals with the last contribution of every order.
/// Keeping the contribution lets a replacement move an order between groups
/// without rescanning unrelated orders.
#[derive(Debug, Default)]
pub struct GroupedView {
    groups: BTreeMap<GroupKey, GroupState>,
    per_order: HashMap<String, (GroupKey, i64)>,
    source_watermark: u64,
    completed_watermark: u64,
    /// Follows `groups` from the first [`GroupedView::image`] on.
    image: Option<Arc<GroupImage>>,
}

impl GroupedView {
    pub fn source_watermark(&self) -> u64 {
        self.source_watermark
    }

    /// Last cut the owner has marked complete. A dependent join may still be
    /// processing rows through the newer [`Self::source_watermark`].
    pub fn completed_watermark(&self) -> u64 {
        self.completed_watermark
    }

    pub(crate) fn reserve(&mut self, orders: usize) {
        self.per_order.reserve(orders);
    }

    pub(crate) fn set_watermark(&mut self, cut: u64) {
        self.source_watermark = cut;
        self.completed_watermark = cut;
    }

    pub fn set_completed_watermark(&mut self, w: u64) {
        self.completed_watermark = w;
    }

    /// Retract the previous quantity before applying the new one. For a delete
    /// the stored contribution supplies both the old group and the quantity.
    pub fn apply_order(&mut self, offset: u64, order: &TradeOrder) -> Result<(), VoltsError> {
        self.source_watermark = offset;
        if let Some((old_key, old_qty)) = self.per_order.remove(&order.order_key) {
            if order.deleted {
                return self.retract_contribution(&old_key, old_qty);
            }
            let key = GroupKey {
                desk: order.desk.clone(),
                currency: order.currency.clone(),
            };
            if old_key == key && old_qty == order.quantity {
                self.per_order
                    .insert(order.order_key.clone(), (key, order.quantity));
                return Ok(());
            }
            if old_key == key {
                self.per_order
                    .insert(order.order_key.clone(), (key.clone(), order.quantity));
                return self.replace_qty(&key, old_qty, order.quantity);
            }
            self.retract_contribution(&old_key, old_qty)?;
        } else if order.deleted {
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
        let st = match self.groups.get_mut(key) {
            Some(st) => st,
            None => self.groups.entry(key.clone()).or_default(),
        };
        st.agg.add_qty(qty)?;
        st.minmax.add(qty);
        st.agg.min_qty = st.minmax.min();
        st.agg.max_qty = st.minmax.max();
        if let Some(image) = self.image.as_mut() {
            Arc::make_mut(image).set(key, Some(st.agg));
        }
        Ok(())
    }

    fn replace_qty(
        &mut self,
        key: &GroupKey,
        old_qty: i64,
        new_qty: i64,
    ) -> Result<(), VoltsError> {
        let Some(st) = self.groups.get_mut(key) else {
            return Ok(());
        };
        st.minmax.remove(old_qty);
        st.minmax.add(new_qty);
        let delta = volts_model::checked_add_i64(new_qty, -old_qty)?;
        st.agg.sum_qty = volts_model::checked_add_i64(st.agg.sum_qty, delta)?;
        st.agg.min_qty = st.minmax.min();
        st.agg.max_qty = st.minmax.max();
        if let Some(image) = self.image.as_mut() {
            Arc::make_mut(image).set(key, Some(st.agg));
        }
        Ok(())
    }

    fn retract_contribution(&mut self, key: &GroupKey, qty: i64) -> Result<(), VoltsError> {
        if let Some(st) = self.groups.get_mut(key) {
            st.minmax.remove(qty);
            st.agg.retract_qty(qty)?;
            st.agg.min_qty = st.minmax.min();
            st.agg.max_qty = st.minmax.max();
            let agg = (st.agg.count > 0).then_some(st.agg);
            if agg.is_none() {
                self.groups.remove(key);
            }
            if let Some(image) = self.image.as_mut() {
                Arc::make_mut(image).set(key, agg);
            }
        }
        Ok(())
    }

    pub fn group_of(&self, order_key: &str) -> Option<&GroupKey> {
        self.per_order.get(order_key).map(|(k, _)| k)
    }

    pub fn group(&self, key: &GroupKey) -> Option<GroupAgg> {
        self.groups.get(key).map(|st| st.agg)
    }

    pub fn group_aggs(&self) -> BTreeMap<GroupKey, GroupAgg> {
        self.groups
            .iter()
            .map(|(k, st)| (k.clone(), st.agg))
            .collect()
    }

    /// Groups in key order without cloning the map.
    pub fn groups_in_order(&self) -> impl Iterator<Item = (&GroupKey, GroupAgg)> + '_ {
        self.groups.iter().map(|(k, st)| (k, st.agg))
    }

    pub fn digest(&self) -> String {
        digest_groups(self.groups.iter().map(|(k, st)| (k, &st.agg)))
    }

    /// So few groups that a digest costs less than an image to take it from later.
    pub fn is_small(&self) -> bool {
        self.groups.len() <= CHUNK_GROUPS
    }

    /// The groups as they are now, to digest later.
    pub fn image(&mut self) -> Arc<GroupImage> {
        self.image
            .get_or_insert_with(|| {
                Arc::new(GroupImage::new(
                    self.groups.iter().map(|(k, st)| (k.clone(), st.agg)),
                ))
            })
            .clone()
    }

    /// Stop following changes for images nobody takes.
    pub fn drop_image(&mut self) {
        self.image = None;
    }
}

/// One-pass grouped sum and count for SQL `SELECT … GROUP BY` shapes that do not
/// need min/max extrema.
pub fn scan_aggregate_sum_count(
    orders: &BTreeMap<String, TradeOrder>,
) -> BTreeMap<GroupKey, GroupAgg> {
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
        let _ = entry.add_qty(o.quantity);
    }
    out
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn order(key: &str, desk: &str, qty: i64) -> TradeOrder {
        TradeOrder {
            order_key: key.into(),
            desk: desk.into(),
            currency: "USD".into(),
            instrument_id: "I1".into(),
            quantity: qty,
            deleted: false,
        }
    }

    #[test]
    fn projection_preserving_updates_skip_aggregate_work() {
        let mut view = GroupedView::default();
        view.apply_order(1, &order("o1", "A", 10)).unwrap();
        let before = view.digest();
        view.apply_order(2, &order("o1", "A", 10)).unwrap();
        assert_eq!(view.digest(), before);
        assert_eq!(view.group_of("o1").unwrap().desk, "A");
        view.apply_order(3, &order("o1", "A", 12)).unwrap();
        assert_eq!(
            view.group(&GroupKey {
                desk: "A".into(),
                currency: "USD".into(),
            })
            .unwrap()
            .sum_qty,
            12
        );
        let mut orders = BTreeMap::new();
        orders.insert("o1".into(), order("o1", "A", 12));
        assert_eq!(view.group_aggs(), scan_aggregate(&orders));
    }

    #[test]
    fn sum_count_scan_matches_aggregate_totals() {
        let mut orders = BTreeMap::new();
        for i in 0..200 {
            orders.insert(
                format!("o{i}"),
                order(&format!("o{i}"), &format!("d{}", i % 7), i as i64),
            );
        }
        let full = scan_aggregate(&orders);
        let fast = scan_aggregate_sum_count(&orders);
        assert_eq!(full.len(), fast.len());
        for (k, agg) in &full {
            let other = &fast[k];
            assert_eq!(agg.count, other.count);
            assert_eq!(agg.sum_qty, other.sum_qty);
        }
    }
}
