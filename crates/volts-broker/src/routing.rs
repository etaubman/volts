//! Inverted subscription routing (R6.7): bucket overlapping filters for sub-linear fan-out.

use std::collections::HashMap;

use volts_model::{Filter, OrderRow, SubscriptionIndex};

#[derive(Debug, Default)]
pub struct SubscriptionRouter {
    index: SubscriptionIndex,
    sid_by_slot: Vec<String>,
    slot_by_sid: HashMap<String, usize>,
}

impl SubscriptionRouter {
    pub fn rebuild<I: Iterator<Item = (String, Filter)>>(&mut self, subs: I) {
        self.sid_by_slot.clear();
        self.slot_by_sid.clear();
        let mut filters = Vec::new();
        for (sid, filter) in subs {
            self.slot_by_sid.insert(sid.clone(), filters.len());
            self.sid_by_slot.push(sid);
            filters.push(filter);
        }
        self.index = SubscriptionIndex::build(filters);
    }

    pub fn eligible_sids(&self, row: &OrderRow) -> Vec<&str> {
        let mut out = Vec::new();
        for (key, ids) in self.index.predicate_buckets() {
            let _ = key;
            let sample = &self.index.filters()[ids[0]];
            if sample.matches(row) {
                for &id in ids {
                    if self.index.filters()[id].matches(row) {
                        if let Some(sid) = self.sid_by_slot.get(id) {
                            out.push(sid.as_str());
                        }
                    }
                }
            }
        }
        out
    }
}
