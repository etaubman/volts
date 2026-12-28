//! Shared live view with shadow revision build and atomic switch.

use std::collections::{BTreeSet, HashMap, VecDeque};

use crate::aggregate::{scan_aggregate, GroupedView};
use crate::image::view_checksum;
use crate::join::{scan_join, JoinEngine};
use crate::record::{GroupKey, SecurityRef, TradeOrder};

/// Deleted keys remembered so a stale upsert cannot resurrect them.
pub const DEFAULT_TOMBSTONE_CAP: usize = 65_536;

/// View rows touched by one applied change.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ViewChanges {
    pub groups: BTreeSet<GroupKey>,
    pub joined: BTreeSet<String>,
    /// The change was older than the version already applied for its key.
    pub stale: bool,
}

impl ViewChanges {
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty() && self.joined.is_empty()
    }

    pub fn merge(&mut self, other: ViewChanges) {
        self.groups.extend(other.groups);
        self.joined.extend(other.joined);
        self.stale |= other.stale;
    }
}

/// Highest applied version per key, with a bounded tombstone horizon.
#[derive(Debug)]
struct Versions {
    applied: HashMap<String, u64>,
    tombstones: VecDeque<(u64, String)>,
    cap: usize,
}

impl Default for Versions {
    fn default() -> Self {
        Self {
            applied: HashMap::new(),
            tombstones: VecDeque::new(),
            cap: DEFAULT_TOMBSTONE_CAP,
        }
    }
}

const TOMBSTONE_GC_PER_DELETE: usize = 8;

impl Versions {
    fn admit(&mut self, key: &str, version: u64, deleted: bool) -> bool {
        match self.applied.get_mut(key) {
            Some(applied) if version < *applied => return false,
            Some(applied) => *applied = version,
            None => {
                self.applied.insert(key.to_string(), version);
            }
        }
        if deleted {
            self.tombstones.push_back((version, key.to_string()));
            let _ = self.prune_tombstones(TOMBSTONE_GC_PER_DELETE);
        }
        true
    }

    fn prune_tombstones(&mut self, budget: usize) -> usize {
        let mut n = 0usize;
        while n < budget && self.tombstones.len() > self.cap {
            let Some((v, k)) = self.tombstones.pop_front() else {
                break;
            };
            // The key may have been recreated since deletion. An old tombstone
            // must never discard a newer version’s protection against stale data.
            if self.applied.get(&k) == Some(&v) {
                self.applied.remove(&k);
            }
            n += 1;
        }
        n
    }

    fn tombstone_debt(&self) -> usize {
        self.tombstones.len().saturating_sub(self.cap)
    }
}

/// Coordinated aggregate and join state. Order and security versions are
/// tracked independently because the same key can occur on both inputs.
#[derive(Debug, Default)]
pub struct LiveViewStack {
    pub join: JoinEngine,
    pub grouped: GroupedView,
    shadow_grouped: Option<GroupedView>,
    revision: u64,
    order_versions: Versions,
    security_versions: Versions,
}

impl LiveViewStack {
    /// Room for this many records per side, so that loading them never stops to rehash.
    pub fn with_capacity(orders: usize, securities: usize) -> Self {
        let mut views = Self::default();
        views.grouped.reserve(orders);
        views.order_versions.applied.reserve(orders);
        views.security_versions.applied.reserve(securities);
        views
    }

    /// Set the number of deletion records retained per input, with a minimum
    /// of one. Once a deletion ages out, stale updates need to be excluded by
    /// the source’s replay boundary.
    pub fn with_tombstone_cap(mut self, cap: usize) -> Self {
        self.order_versions.cap = cap.max(1);
        self.security_versions.cap = cap.max(1);
        self
    }

    /// Declare the views complete through `cut`, whatever order their rows were applied in.
    pub fn set_watermark(&mut self, cut: u64) {
        self.join.set_watermark(cut);
        self.grouped.set_watermark(cut);
    }

    /// Incrementally drop view tombstones that exceed the configured horizon.
    pub fn prune_tombstones(&mut self, budget: usize) -> usize {
        if budget == 0 {
            return 0;
        }
        let order_debt = self.order_versions.tombstone_debt();
        let security_debt = self.security_versions.tombstone_debt();
        if order_debt == 0 && security_debt == 0 {
            return 0;
        }
        let half = budget.max(1) / 2;
        let order_take = if order_debt >= security_debt {
            half + budget % 2
        } else {
            half
        };
        let security_take = budget.saturating_sub(order_take);
        self.order_versions.prune_tombstones(order_take)
            + self.security_versions.prune_tombstones(security_take)
    }

    /// Delete an order at `offset` (SOW delete, expiry or eviction).
    pub fn remove_order(&mut self, offset: u64, key: &str) -> anyhow::Result<ViewChanges> {
        self.apply_order_tracked(
            offset,
            TradeOrder {
                order_key: key.to_string(),
                desk: String::new(),
                currency: String::new(),
                instrument_id: String::new(),
                quantity: 0,
                deleted: true,
            },
        )
    }

    pub fn apply_order(&mut self, offset: u64, order: TradeOrder) -> anyhow::Result<()> {
        self.apply_order_tracked(offset, order).map(drop)
    }

    /// Apply an order version and report the view rows it changed. A version
    /// older than the one already applied for the key is ignored.
    pub fn apply_order_tracked(
        &mut self,
        offset: u64,
        order: TradeOrder,
    ) -> anyhow::Result<ViewChanges> {
        let mut changes = ViewChanges::default();
        if !self
            .order_versions
            .admit(&order.order_key, offset, order.deleted)
        {
            changes.stale = true;
            return Ok(changes);
        }
        // A desk or currency change affects two output rows. Capture the
        // previous group before replacing its contribution. The set also
        // collapses both references when only the quantity changes.
        if let Some(old) = self.grouped.group_of(&order.order_key) {
            changes.groups.insert(old.clone());
        }
        if !order.deleted {
            changes.groups.insert(GroupKey {
                desk: order.desk.clone(),
                currency: order.currency.clone(),
            });
        }
        changes.joined.insert(order.order_key.clone());
        let grouped = self.grouped.apply_order(offset, &order);
        self.join.upsert_order(offset, order);
        grouped.map_err(|e| anyhow::anyhow!("{e}"))?;
        if self.join.published_watermark() < self.join.source_watermark() && self.join.is_stale() {
            self.grouped
                .set_completed_watermark(self.join.published_watermark());
        } else {
            self.grouped.set_completed_watermark(offset);
        }
        Ok(changes)
    }

    pub fn apply_security(&mut self, offset: u64, sec: SecurityRef) -> anyhow::Result<()> {
        self.apply_security_versioned(offset, offset, sec).map(drop)
    }

    /// Apply a right-side row at `offset` of the left (order) stream. `version`
    /// orders updates of the same instrument; older versions are ignored.
    pub fn apply_security_versioned(
        &mut self,
        offset: u64,
        version: u64,
        sec: SecurityRef,
    ) -> anyhow::Result<ViewChanges> {
        let mut changes = ViewChanges::default();
        if !self
            .security_versions
            .admit(&sec.instrument_id, version, sec.deleted)
        {
            changes.stale = true;
            return Ok(changes);
        }
        self.join.enqueue_security(offset, sec);
        while self.join.is_stale() {
            changes
                .joined
                .extend(self.join.fan_out(usize::MAX, usize::MAX));
        }
        Ok(changes)
    }

    /// Like [`Self::apply_security_versioned`], leaving the rows that change to
    /// [`Self::fan_out_securities`]. A version already applied is ignored.
    pub fn enqueue_security_versioned(&mut self, offset: u64, version: u64, sec: SecurityRef) {
        let versions = &mut self.security_versions;
        if versions.applied.get(&sec.instrument_id) != Some(&version)
            && versions.admit(&sec.instrument_id, version, sec.deleted)
        {
            self.join.enqueue_security(offset, sec);
        }
    }

    /// Rejoin up to `max_orders` orders across at most `max_passes` security passes.
    pub fn fan_out_securities(&mut self, max_orders: usize, max_passes: usize) -> ViewChanges {
        ViewChanges {
            joined: self
                .join
                .fan_out(max_orders, max_passes)
                .into_iter()
                .collect(),
            ..ViewChanges::default()
        }
    }

    /// Start an empty candidate aggregate at the given cut. Replaying its
    /// input leaves the currently published aggregate available to readers.
    pub fn start_shadow_rebuild(&mut self, pin_cut: u64) {
        self.shadow_grouped = Some(GroupedView::default());
        if let Some(shadow) = self.shadow_grouped.as_mut() {
            shadow.set_completed_watermark(pin_cut);
        }
        self.revision += 1;
    }

    pub fn replay_shadow(&mut self, orders: &[(&u64, &TradeOrder)]) -> anyhow::Result<()> {
        let Some(shadow) = self.shadow_grouped.as_mut() else {
            return Ok(());
        };
        for (off, order) in orders {
            shadow
                .apply_order(**off, order)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok(())
    }

    pub fn checksum_at_cut(&self, cut: u64) -> String {
        view_checksum(cut, &self.grouped.digest())
    }

    /// Compare both aggregate digests under the same cut label. Callers must
    /// bring both views to that position before making the comparison.
    pub fn shadow_matches_live_at_cut(&self, cut: u64) -> bool {
        let Some(shadow) = &self.shadow_grouped else {
            return false;
        };
        view_checksum(cut, &shadow.digest()) == self.checksum_at_cut(cut)
    }

    /// Install the candidate aggregate if one exists. The caller decides when
    /// to switch and must check [`Self::shadow_matches_live_at_cut`] first if
    /// equivalence is required. The join state is unaffected.
    pub fn switch_subscribers(&mut self) -> bool {
        let Some(shadow) = self.shadow_grouped.take() else {
            return false;
        };
        self.grouped = shadow;
        true
    }

    pub fn verify_oracle_grouped(
        &self,
        orders: &std::collections::BTreeMap<String, TradeOrder>,
    ) -> bool {
        let scan = scan_aggregate(orders);
        self.grouped.group_aggs() == scan
    }

    pub fn verify_oracle_join(
        &self,
        orders: &std::collections::BTreeMap<String, TradeOrder>,
        securities: &std::collections::BTreeMap<String, SecurityRef>,
    ) -> bool {
        scan_join(orders, securities) == *self.join.joined()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn order(key: &str, desk: &str, inst: &str, qty: i64) -> TradeOrder {
        TradeOrder {
            order_key: key.into(),
            desk: desk.into(),
            currency: "USD".into(),
            instrument_id: inst.into(),
            quantity: qty,
            deleted: false,
        }
    }

    fn sec(inst: &str, price: i64, deleted: bool) -> SecurityRef {
        SecurityRef {
            instrument_id: inst.into(),
            symbol: format!("{inst}.SYM"),
            price,
            deleted,
        }
    }

    #[test]
    fn a_joined_row_taken_by_a_reader_keeps_its_values() {
        let mut stack = LiveViewStack::default();
        stack.apply_order(1, order("O1", "D1", "I1", 10)).unwrap();
        let taken = stack.join.joined()["O1"].clone();
        stack.apply_order(2, order("O1", "D2", "I2", 20)).unwrap();
        stack.apply_order(3, order("O1", "D2", "I2", 30)).unwrap();
        assert_eq!((taken.desk.as_str(), taken.quantity), ("D1", 10));
        let now = &stack.join.joined()["O1"];
        assert_eq!((now.instrument_id.as_str(), now.quantity), ("I2", 30));
    }

    #[test]
    fn stale_and_out_of_order_versions_never_regress_a_view() {
        let mut stack = LiveViewStack::default();
        stack.apply_order(5, order("o1", "A", "I1", 10)).unwrap();
        let stale = stack
            .apply_order_tracked(3, order("o1", "B", "I1", 99))
            .unwrap();
        assert!(stale.stale && stale.is_empty());
        assert_eq!(stack.grouped.group_of("o1").unwrap().desk, "A");

        stack.remove_order(7, "o1").unwrap();
        let resurrect = stack
            .apply_order_tracked(6, order("o1", "A", "I1", 10))
            .unwrap();
        assert!(resurrect.stale);
        assert!(stack.join.joined().is_empty());
        assert!(stack.grouped.group_aggs().is_empty());

        stack
            .apply_security_versioned(8, 20, sec("I1", 100, false))
            .unwrap();
        assert!(
            stack
                .apply_security_versioned(9, 19, sec("I1", 1, false))
                .unwrap()
                .stale
        );
        assert_eq!(stack.join.securities()["I1"].price, 100);
    }

    #[test]
    fn changes_name_every_touched_group_and_joined_row() {
        let mut stack = LiveViewStack::default();
        stack.apply_order(1, order("o1", "A", "I1", 10)).unwrap();
        stack.apply_order(2, order("o2", "A", "I1", 5)).unwrap();
        let moved = stack
            .apply_order_tracked(3, order("o1", "B", "I1", 10))
            .unwrap();
        let desks: Vec<&str> = moved.groups.iter().map(|g| g.desk.as_str()).collect();
        assert_eq!(desks, vec!["A", "B"]);
        let price = stack
            .apply_security_versioned(4, 1, sec("I1", 7, false))
            .unwrap();
        assert_eq!(
            price.joined.into_iter().collect::<Vec<_>>(),
            vec!["o1".to_string(), "o2".to_string()]
        );
    }

    #[test]
    fn a_security_fans_out_in_turns_between_order_commits() {
        let mut stack = LiveViewStack::default();
        for i in 0..100u64 {
            stack
                .apply_order(i + 1, order(&format!("o{i:03}"), "A", "I1", 1))
                .unwrap();
        }
        stack.enqueue_security_versioned(100, 1, sec("I1", 7, false));
        let first = stack.fan_out_securities(30, usize::MAX).joined;
        assert_eq!(first.len(), 30);
        assert!(stack.join.is_stale());

        // A second price mid-pass gets its own pass; later repeats join it.
        stack.enqueue_security_versioned(100, 2, sec("I1", 8, false));
        stack.enqueue_security_versioned(100, 3, sec("I1", 9, false));
        stack.enqueue_security_versioned(100, 3, sec("I1", 9, false));
        stack.apply_order(101, order("o099", "A", "I1", 2)).unwrap();
        stack.remove_order(102, "o050").unwrap();
        assert_eq!(stack.join.published_watermark(), 100);
        let mut turns = 0;
        let mut touched = BTreeSet::new();
        while stack.join.is_stale() {
            let turn = stack.fan_out_securities(30, usize::MAX).joined;
            assert!(turn.len() <= 30);
            touched.extend(turn);
            turns += 1;
        }
        assert!(turns <= 7, "{turns} turns for two passes of 99 orders");
        assert_eq!(stack.join.published_watermark(), 102);
        assert_eq!(touched.len(), 98, "o099 was already current");
        let rows = stack.join.joined();
        assert_eq!(rows.len(), 99);
        assert!(rows.values().all(|r| r.security_price == Some(9)));
    }

    #[test]
    fn random_interleavings_match_the_scan_oracle() {
        let mut stack = LiveViewStack::default().with_tombstone_cap(8);
        let mut orders = BTreeMap::new();
        let mut secs = BTreeMap::new();
        let mut state = 99u64;
        for offset in 1..=5_000u64 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let key = format!("o{}", (state >> 33) % 64);
            let inst = format!("I{}", (state >> 40) % 6);
            match (state >> 50) % 6 {
                0 => {
                    stack.remove_order(offset, &key).unwrap();
                    orders.remove(&key);
                }
                1 => {
                    let s = sec(&inst, (state % 1000) as i64, (state >> 12) % 4 == 0);
                    stack
                        .apply_security_versioned(offset, offset, s.clone())
                        .unwrap();
                    secs.insert(inst, s);
                }
                _ => {
                    let desk = ["A", "B", "C"][((state >> 20) % 3) as usize];
                    let o = order(&key, desk, &inst, ((state >> 24) % 50) as i64 + 1);
                    stack.apply_order(offset, o.clone()).unwrap();
                    orders.insert(key, o);
                }
            }
        }
        assert!(stack.verify_oracle_grouped(&orders));
        assert!(stack.verify_oracle_join(&orders, &secs));
    }
}
