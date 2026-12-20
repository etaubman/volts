//! Shared live view with shadow revision build and atomic switch.

use sha2::{Digest, Sha256};

use crate::aggregate::{scan_aggregate, GroupedView};
use crate::join::{scan_join, JoinEngine};
use crate::record::{SecurityRef, TradeOrder};

#[derive(Debug, Default)]
pub struct LiveViewStack {
    pub join: JoinEngine,
    pub grouped: GroupedView,
    shadow_grouped: Option<GroupedView>,
    revision: u64,
}

impl LiveViewStack {
    pub fn apply_order(&mut self, offset: u64, order: TradeOrder) -> anyhow::Result<()> {
        self.join
            .upsert_order(offset, order.clone())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        self.grouped
            .apply_order(offset, &order)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if self.join.published_watermark() < self.join.source_watermark() && self.join.is_stale() {
            self.grouped
                .set_completed_watermark(self.join.published_watermark());
        } else {
            self.grouped.set_completed_watermark(offset);
        }
        Ok(())
    }

    pub fn apply_security(&mut self, offset: u64, sec: SecurityRef) -> anyhow::Result<()> {
        self.join
            .upsert_security(offset, sec)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(())
    }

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
        let mut h = Sha256::new();
        h.update(cut.to_le_bytes());
        h.update(self.grouped.digest().as_bytes());
        hex::encode(h.finalize())
    }

    pub fn shadow_matches_live_at_cut(&self, cut: u64) -> bool {
        let Some(shadow) = &self.shadow_grouped else {
            return false;
        };
        let mut h = Sha256::new();
        h.update(cut.to_le_bytes());
        h.update(shadow.digest().as_bytes());
        let shadow_sum = hex::encode(h.finalize());
        shadow_sum == self.checksum_at_cut(cut)
    }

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
