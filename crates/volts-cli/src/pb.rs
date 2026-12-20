//! Generated from `proto/analytics.proto` (checked in; regenerate when schema changes).

use prost::Message;

#[derive(Clone, PartialEq, Message)]
pub struct TradeRow {
    #[prost(string, tag = "1")]
    pub order_key: String,
    #[prost(string, tag = "2")]
    pub desk: String,
    #[prost(string, tag = "3")]
    pub currency: String,
    #[prost(string, tag = "4")]
    pub instrument_id: String,
    #[prost(int64, tag = "5")]
    pub quantity: i64,
    #[prost(int64, optional, tag = "6")]
    pub security_price: Option<i64>,
}
