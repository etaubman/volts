//! Unique-key left join with reverse maps and chunked fan-out.

use std::collections::{BTreeMap, HashMap, VecDeque};

use sha2::{Digest, Sha256};

use crate::record::{JoinedOrder, SecurityRef, TradeOrder};
use volts_types::{ErrorCode, VoltsError};

const DEFAULT_CHUNK: usize = 512;

#[derive(Debug)]
pub struct JoinEngine {
    orders: BTreeMap<String, TradeOrder>,
    securities: BTreeMap<String, SecurityRef>,
    joined: BTreeMap<String, JoinedOrder>,
    reverse: HashMap<String, Vec<String>>,
    fan_out_queue: VecDeque<(String, u64)>,
    pending_cut: Option<u64>,
    published_watermark: u64,
    source_watermark: u64,
    chunk_budget: usize,
    stale: bool,
}

impl Default for JoinEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl JoinEngine {
    pub fn new() -> Self {
        Self {
            orders: BTreeMap::new(),
            securities: BTreeMap::new(),
            joined: BTreeMap::new(),
            reverse: HashMap::new(),
            fan_out_queue: VecDeque::new(),
            pending_cut: None,
            published_watermark: 0,
            source_watermark: 0,
            chunk_budget: DEFAULT_CHUNK,
            stale: false,
        }
    }

    pub fn with_chunk_budget(mut self, n: usize) -> Self {
        self.chunk_budget = n.max(1);
        self
    }

    pub fn source_watermark(&self) -> u64 {
        self.source_watermark
    }

    pub fn published_watermark(&self) -> u64 {
        self.published_watermark
    }

    pub fn is_stale(&self) -> bool {
        self.stale
    }

    pub fn validate_no_duplicate_active_securities(
        securities: &[(String, SecurityRef)],
    ) -> Result<(), VoltsError> {
        let mut seen = std::collections::HashSet::new();
        for (key, sec) in securities {
            if sec.deleted {
                continue;
            }
            if sec.instrument_id != *key {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "security key mismatch".into(),
                    retryable: false,
                });
            }
            if !seen.insert(sec.instrument_id.clone()) {
                return Err(VoltsError::Coded {
                    code: ErrorCode::BadSchema,
                    message: "duplicate right key".into(),
                    retryable: false,
                });
            }
        }
        Ok(())
    }

    pub fn upsert_security(&mut self, offset: u64, sec: SecurityRef) -> Result<(), VoltsError> {
        self.source_watermark = offset;
        let instrument = sec.instrument_id.clone();
        if sec.deleted {
            self.securities.remove(&instrument);
        } else {
            self.securities.insert(instrument.clone(), sec);
        }
        self.pending_cut = Some(offset);
        self.stale = true;
        self.fan_out_queue.push_back((instrument, offset));
        self.drain_fan_out_chunks()?;
        Ok(())
    }

    pub fn upsert_order(&mut self, offset: u64, order: TradeOrder) -> Result<(), VoltsError> {
        self.source_watermark = offset;
        if let Some(prev_inst) = self
            .orders
            .get(&order.order_key)
            .map(|p| p.instrument_id.clone())
        {
            if prev_inst != order.instrument_id {
                self.remove_reverse(&prev_inst, &order.order_key);
            }
        }
        if order.deleted {
            if let Some(prev) = self.orders.remove(&order.order_key) {
                self.remove_reverse(&prev.instrument_id, &order.order_key);
            }
            self.joined.remove(&order.order_key);
        } else {
            self.orders.insert(order.order_key.clone(), order.clone());
            self.add_reverse(&order.instrument_id, &order.order_key);
            let row = self.materialize_row(&order);
            self.joined.insert(order.order_key.clone(), row);
        }
        self.try_publish(offset);
        Ok(())
    }

    fn add_reverse(&mut self, instrument: &str, order_key: &str) {
        self.reverse
            .entry(instrument.to_string())
            .or_default()
            .push(order_key.to_string());
    }

    fn remove_reverse(&mut self, instrument: &str, order_key: &str) {
        if let Some(v) = self.reverse.get_mut(instrument) {
            v.retain(|k| k != order_key);
            if v.is_empty() {
                self.reverse.remove(instrument);
            }
        }
    }

    fn materialize_row(&self, order: &TradeOrder) -> JoinedOrder {
        let sec = self.securities.get(&order.instrument_id);
        JoinedOrder {
            order_key: order.order_key.clone(),
            desk: order.desk.clone(),
            currency: order.currency.clone(),
            instrument_id: order.instrument_id.clone(),
            quantity: order.quantity,
            security_symbol: sec.filter(|s| !s.deleted).map(|s| s.symbol.clone()),
            security_price: sec.filter(|s| !s.deleted).map(|s| s.price),
        }
    }

    fn drain_fan_out_chunks(&mut self) -> Result<(), VoltsError> {
        while let Some((instrument, cut)) = self.fan_out_queue.pop_front() {
            let keys: Vec<String> = self.reverse.get(&instrument).cloned().unwrap_or_default();
            for chunk in keys.chunks(self.chunk_budget) {
                for order_key in chunk {
                    if let Some(order) = self.orders.get(order_key) {
                        let row = self.materialize_row(order);
                        self.joined.insert(order_key.clone(), row);
                    }
                }
                self.try_publish(cut);
            }
            if self.fan_out_queue.is_empty() {
                self.pending_cut = None;
                self.stale = false;
                self.published_watermark = cut;
            }
        }
        Ok(())
    }

    fn try_publish(&mut self, cut: u64) {
        if self.fan_out_queue.is_empty() && self.pending_cut.is_none() {
            self.published_watermark = self.published_watermark.max(cut);
            self.stale = false;
        }
    }

    pub fn joined(&self) -> &BTreeMap<String, JoinedOrder> {
        &self.joined
    }

    pub fn digest(&self) -> String {
        let mut h = Sha256::new();
        for (k, row) in &self.joined {
            h.update(k.as_bytes());
            h.update(row.desk.as_bytes());
            h.update(row.currency.as_bytes());
            h.update(row.quantity.to_le_bytes());
            h.update(row.instrument_id.as_bytes());
            match &row.security_symbol {
                Some(s) => h.update(s.as_bytes()),
                None => h.update(b"\0"),
            }
            match row.security_price {
                Some(p) => h.update(p.to_le_bytes()),
                None => h.update(b"\xff"),
            }
        }
        hex::encode(h.finalize())
    }
}

pub fn scan_join(
    orders: &BTreeMap<String, TradeOrder>,
    securities: &BTreeMap<String, SecurityRef>,
) -> BTreeMap<String, JoinedOrder> {
    let mut out = BTreeMap::new();
    for o in orders.values() {
        if o.deleted {
            continue;
        }
        let sec = securities.get(&o.instrument_id).filter(|s| !s.deleted);
        out.insert(
            o.order_key.clone(),
            JoinedOrder {
                order_key: o.order_key.clone(),
                desk: o.desk.clone(),
                currency: o.currency.clone(),
                instrument_id: o.instrument_id.clone(),
                quantity: o.quantity,
                security_symbol: sec.map(|s| s.symbol.clone()),
                security_price: sec.map(|s| s.price),
            },
        );
    }
    out
}
