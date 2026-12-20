//! Bounded inspector ring semantics (V11).

use crate::filter::{order_row_json, Filter};
use crate::record::OrderRow;
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct RingRecord {
    pub id: u64,
    pub payload: Value,
}

#[derive(Debug, Clone, Default)]
pub struct InspectorRing {
    capacity: usize,
    inner: Vec<RingRecord>,
    next_id: u64,
    evictions: u64,
    frozen_view: Option<Vec<RingRecord>>,
}

impl InspectorRing {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Vec::new(),
            next_id: 1,
            evictions: 0,
            frozen_view: None,
        }
    }

    pub fn push_matching(&mut self, row: &OrderRow, filter: &Filter) {
        if !filter.matches(row) {
            return;
        }
        let id = self.next_id;
        self.next_id += 1;
        let rec = RingRecord {
            id,
            payload: order_row_json(row),
        };
        self.inner.push(rec);
        while self.inner.len() > self.capacity {
            self.inner.remove(0);
            self.evictions += 1;
        }
    }

    pub fn freeze_at(&mut self, record_index: usize) {
        let view: Vec<_> = self.inner.iter().take(record_index).cloned().collect();
        self.frozen_view = Some(view);
    }

    pub fn frozen(&self) -> Option<&[RingRecord]> {
        self.frozen_view.as_deref()
    }

    pub fn live(&self) -> &[RingRecord] {
        &self.inner
    }

    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    pub fn ids_live(&self) -> Vec<u64> {
        self.inner.iter().map(|r| r.id).collect()
    }
}
