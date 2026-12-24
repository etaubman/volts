//! Unique-key left join with reverse maps and chunked fan-out.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::record::{JoinedOrder, SecurityRef, TradeOrder};
use volts_types::{ErrorCode, VoltsError};

/// One changed security whose orders are being rejoined.
#[derive(Debug)]
struct FanOut {
    instrument: String,
    /// Source offset the change was applied at.
    cut: u64,
    /// Last order rejoined.
    after: Option<String>,
}

/// Left join keyed by order ID. The reverse index maps each security to
/// its dependent orders, in key order so a suspended pass can resume without
/// holding a reference into a collection that other commits may change.
#[derive(Debug)]
pub struct JoinEngine {
    orders: BTreeMap<String, TradeOrder>,
    securities: BTreeMap<String, SecurityRef>,
    joined: BTreeMap<String, Arc<JoinedOrder>>,
    reverse: HashMap<String, BTreeSet<String>>,
    fan_out: VecDeque<FanOut>,
    /// Instruments in `fan_out` whose pass has not started.
    waiting: HashSet<String>,
    published_watermark: u64,
    source_watermark: u64,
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
            fan_out: VecDeque::new(),
            waiting: HashSet::new(),
            published_watermark: 0,
            source_watermark: 0,
        }
    }

    /// Latest source offset admitted, including queued reference changes.
    pub fn source_watermark(&self) -> u64 {
        self.source_watermark
    }

    /// Every joined row reflects both sides through here. Holds still while a security's
    /// orders are being rejoined.
    pub fn published_watermark(&self) -> u64 {
        self.published_watermark
    }

    pub(crate) fn set_watermark(&mut self, cut: u64) {
        self.source_watermark = cut;
        self.published_watermark = cut;
    }

    /// Whether any reference change still has a pending fan-out pass.
    pub fn is_stale(&self) -> bool {
        !self.fan_out.is_empty()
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

    /// Apply a security and rejoin all of its orders.
    pub fn upsert_security(&mut self, offset: u64, sec: SecurityRef) {
        self.enqueue_security(offset, sec);
        while self.is_stale() {
            self.fan_out(usize::MAX);
        }
    }

    /// Apply a security; [`Self::fan_out`] rejoins its orders.
    pub fn enqueue_security(&mut self, offset: u64, sec: SecurityRef) {
        self.source_watermark = offset;
        let instrument = sec.instrument_id.clone();
        if sec.deleted {
            self.securities.remove(&instrument);
        } else {
            self.securities.insert(instrument.clone(), sec);
        }
        if self.waiting.insert(instrument.clone()) {
            self.fan_out.push_back(FanOut {
                instrument,
                cut: offset,
                after: None,
            });
        }
    }

    /// Visit up to `max_orders` dependent orders and return the keys whose
    /// projected rows changed. A zero budget still visits up to one order.
    /// Check [`Self::is_stale`] even when the result is empty.
    pub fn fan_out(&mut self, max_orders: usize) -> Vec<String> {
        let mut changed = Vec::new();
        let mut left = max_orders.max(1);
        while left > 0 {
            let Some(mut pass) = self.fan_out.pop_front() else {
                break;
            };
            // Before the first row, several edits can share a single pass over
            // the latest security. Once scanning starts, a later edit must also
            // revisit rows behind this cursor, so it needs a fresh pass.
            if pass.after.is_none() {
                self.waiting.remove(&pass.instrument);
            }
            let from = match pass.after.as_deref() {
                Some(k) => Bound::Excluded(k),
                None => Bound::Unbounded,
            };
            let orders = self.reverse.get(&pass.instrument);
            let mut last = None;
            let mut more = false;
            for key in orders
                .into_iter()
                .flat_map(|o| o.range::<str, _>((from, Bound::Unbounded)))
            {
                if left == 0 {
                    more = true;
                    break;
                }
                left -= 1;
                last = Some(key);
                let Some(order) = self.orders.get(key) else {
                    continue;
                };
                let row = self.materialize_row(order);
                if self.joined.get(key).map(Arc::as_ref) != Some(&row) {
                    self.joined.insert(key.clone(), Arc::new(row));
                    changed.push(key.clone());
                }
            }
            if more {
                pass.after = last.cloned().or(pass.after);
                self.fan_out.push_front(pass);
                break;
            }
            // The next outstanding change is the first cut we cannot yet
            // publish. With no pending work, both watermarks can coincide.
            let through = match self.fan_out.front() {
                Some(next) => next.cut.saturating_sub(1),
                None => self.source_watermark,
            };
            self.published_watermark = self.published_watermark.max(through);
        }
        changed
    }

    pub fn upsert_order(&mut self, offset: u64, order: TradeOrder) {
        self.source_watermark = offset;
        let moved_from = self
            .orders
            .get(&order.order_key)
            .filter(|prev| prev.instrument_id != order.instrument_id)
            .map(|prev| prev.instrument_id.clone());
        if let Some(instrument) = moved_from {
            self.remove_reverse(&instrument, &order.order_key);
        }
        if order.deleted {
            if let Some(prev) = self.orders.remove(&order.order_key) {
                self.remove_reverse(&prev.instrument_id, &order.order_key);
            }
            self.joined.remove(&order.order_key);
        } else {
            self.add_reverse(&order.instrument_id, &order.order_key);
            let row = self.materialize_row(&order);
            match self.joined.get_mut(&order.order_key) {
                Some(shared) => match Arc::get_mut(shared) {
                    Some(joined) => *joined = row,
                    None => *shared = Arc::new(row),
                },
                None => {
                    self.joined.insert(order.order_key.clone(), Arc::new(row));
                }
            }
            match self.orders.get_mut(&order.order_key) {
                Some(prev) => *prev = order,
                None => {
                    self.orders.insert(order.order_key.clone(), order);
                }
            }
        }
        if self.fan_out.is_empty() {
            self.published_watermark = self.published_watermark.max(offset);
        }
    }

    fn add_reverse(&mut self, instrument: &str, order_key: &str) {
        if let Some(set) = self.reverse.get_mut(instrument) {
            if !set.contains(order_key) {
                set.insert(order_key.to_string());
            }
            return;
        }
        self.reverse
            .entry(instrument.to_string())
            .or_default()
            .insert(order_key.to_string());
    }

    fn remove_reverse(&mut self, instrument: &str, order_key: &str) {
        if let Some(v) = self.reverse.get_mut(instrument) {
            v.remove(order_key);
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

    pub fn securities(&self) -> &BTreeMap<String, SecurityRef> {
        &self.securities
    }

    pub fn joined(&self) -> &BTreeMap<String, Arc<JoinedOrder>> {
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
) -> BTreeMap<String, Arc<JoinedOrder>> {
    let mut out = BTreeMap::new();
    for o in orders.values() {
        if o.deleted {
            continue;
        }
        let sec = securities.get(&o.instrument_id).filter(|s| !s.deleted);
        out.insert(
            o.order_key.clone(),
            Arc::new(JoinedOrder {
                order_key: o.order_key.clone(),
                desk: o.desk.clone(),
                currency: o.currency.clone(),
                instrument_id: o.instrument_id.clone(),
                quantity: o.quantity,
                security_symbol: sec.map(|s| s.symbol.clone()),
                security_price: sec.map(|s| s.price),
            }),
        );
    }
    out
}
