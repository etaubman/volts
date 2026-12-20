//! Sliding-window trade analytics (requirements §12 fixtures).

use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    Trade,
    Quote,
}

#[derive(Debug, Clone)]
pub struct MarketEvent {
    pub source_seq: u64,
    pub symbol: String,
    pub event_type: EventType,
    /// Seconds relative to evaluation time T (negative = before T).
    pub rel_secs: i64,
    pub price: i64,
    pub quantity: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowStats {
    pub volume: i64,
    pub high: Option<i64>,
    pub low: Option<i64>,
    pub vwap_milli: Option<i64>,
}

fn vwap_four_dp(numerator: i128, denominator: i128) -> i64 {
    if denominator == 0 {
        return 0;
    }
    let scaled = numerator * 10_000 / denominator;
    let rem = (numerator * 10_000) % denominator;
    let half = denominator / 2;
    let rounded = if rem.abs() * 2 >= denominator.abs() {
        if scaled >= 0 {
            scaled + 1
        } else {
            scaled - 1
        }
    } else {
        scaled
    };
    let _ = half;
    rounded as i64
}

/// Events in (T-W, T] for symbol, TRADE only.
pub fn window_stats(events: &[MarketEvent], symbol: &str, window_secs: i64) -> WindowStats {
    let mut volume = 0i64;
    let mut high: Option<i64> = None;
    let mut low: Option<i64> = None;
    let mut num = 0i128;
    let mut den = 0i128;
    let mut seen = BTreeMap::new();

    for ev in events {
        if ev.symbol != symbol || ev.event_type != EventType::Trade {
            continue;
        }
        if ev.rel_secs <= -window_secs || ev.rel_secs > 0 {
            continue;
        }
        if ev.quantity <= 0 {
            continue;
        }
        if seen.contains_key(&ev.source_seq) {
            continue;
        }
        seen.insert(ev.source_seq, ());
        volume += ev.quantity;
        high = Some(high.map_or(ev.price, |h| h.max(ev.price)));
        low = Some(low.map_or(ev.price, |l| l.min(ev.price)));
        num += ev.price as i128 * ev.quantity as i128;
        den += ev.quantity as i128;
    }

    WindowStats {
        volume,
        high,
        low,
        vwap_milli: if den > 0 {
            Some(vwap_four_dp(num, den))
        } else {
            None
        },
    }
}

pub fn section12_fixture() -> Vec<MarketEvent> {
    vec![
        MarketEvent {
            source_seq: 1,
            symbol: "A".into(),
            event_type: EventType::Trade,
            rel_secs: -10,
            price: 90,
            quantity: 5,
        },
        MarketEvent {
            source_seq: 2,
            symbol: "A".into(),
            event_type: EventType::Trade,
            rel_secs: -9,
            price: 100,
            quantity: 10,
        },
        MarketEvent {
            source_seq: 3,
            symbol: "B".into(),
            event_type: EventType::Trade,
            rel_secs: -5,
            price: 500,
            quantity: 20,
        },
        MarketEvent {
            source_seq: 4,
            symbol: "A".into(),
            event_type: EventType::Quote,
            rel_secs: -3,
            price: 200,
            quantity: 10,
        },
        MarketEvent {
            source_seq: 5,
            symbol: "A".into(),
            event_type: EventType::Trade,
            rel_secs: 0,
            price: 103,
            quantity: 20,
        },
    ]
}
