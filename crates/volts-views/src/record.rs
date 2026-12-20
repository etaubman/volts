//! F8 demo keyed records: trade orders and security reference rows.

use serde::{Deserialize, Serialize};
use volts_model::checked_add_i64;
use volts_types::{ErrorCode, VoltsError};

/// Left-side order keyed by `order_key`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradeOrder {
    pub order_key: String,
    pub desk: String,
    pub currency: String,
    pub instrument_id: String,
    pub quantity: i64,
    #[serde(default)]
    pub deleted: bool,
}

/// Right-side security reference keyed uniquely by `instrument_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecurityRef {
    pub instrument_id: String,
    pub symbol: String,
    pub price: i64,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinedOrder {
    pub order_key: String,
    pub desk: String,
    pub currency: String,
    pub instrument_id: String,
    pub quantity: i64,
    pub security_symbol: Option<String>,
    pub security_price: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct GroupKey {
    pub desk: String,
    pub currency: String,
}

impl GroupKey {
    pub fn mixed_currency_error() -> VoltsError {
        VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "cannot aggregate mixed currencies without explicit conversion".into(),
            retryable: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupAgg {
    pub count: u64,
    pub sum_qty: i64,
    pub min_qty: Option<i64>,
    pub max_qty: Option<i64>,
}

impl GroupAgg {
    pub fn avg_qty(&self) -> Option<i64> {
        if self.count == 0 {
            return None;
        }
        Some(self.sum_qty / self.count as i64)
    }

    pub fn retract_qty(&mut self, qty: i64) -> Result<(), VoltsError> {
        if self.count == 0 {
            return Ok(());
        }
        let new_sum = checked_add_i64(self.sum_qty, -qty)?;
        self.count -= 1;
        self.sum_qty = if self.count == 0 { 0 } else { new_sum };
        if self.count > 0 {
            self.refresh_min_max_on_retract(qty);
        } else {
            self.min_qty = None;
            self.max_qty = None;
        }
        Ok(())
    }

    pub fn add_qty(&mut self, qty: i64) -> Result<(), VoltsError> {
        let new_sum = checked_add_i64(self.sum_qty, qty)?;
        self.count += 1;
        self.sum_qty = new_sum;
        self.min_qty = Some(self.min_qty.map_or(qty, |m| m.min(qty)));
        self.max_qty = Some(self.max_qty.map_or(qty, |m| m.max(qty)));
        Ok(())
    }

    fn refresh_min_max_on_retract(&mut self, qty: i64) {
        if self.count == 0 {
            self.min_qty = None;
            self.max_qty = None;
            return;
        }
        let need_rescan = self.min_qty == Some(qty) || self.max_qty == Some(qty);
        if !need_rescan {
            return;
        }
        self.min_qty = None;
        self.max_qty = None;
    }

    pub fn note_value_for_minmax(&mut self, qty: i64) {
        self.min_qty = Some(self.min_qty.map_or(qty, |m| m.min(qty)));
        self.max_qty = Some(self.max_qty.map_or(qty, |m| m.max(qty)));
    }
}
