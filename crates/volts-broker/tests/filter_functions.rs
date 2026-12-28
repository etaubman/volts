//! SOW queries and live subscriptions with LIKE, arithmetic, field-vs-field and functions.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use volts_broker::{Counters, DeliverySink, Engine, OutFrame, SessionWireSink, SubscribeOptions};
use volts_model::Filter;

const SYMS: [&str; 10] = [
    "AAPL", "AMZN", "aapl", "AAL", "MSFT", "IBM", "ÄPPLE", "GOOG", "AA", "TSLA",
];

struct Row {
    sym: &'static str,
    qty: i64,
    px: f64,
    bid: i64,
    ask: i64,
    pnl: i64,
}

fn row(i: i64) -> Row {
    Row {
        sym: SYMS[i as usize % SYMS.len()],
        qty: (i + 1) * 10,
        px: 1.0 + i as f64 * 0.5,
        bid: i,
        ask: if i % 3 == 0 { i - 1 } else { i + 1 },
        pnl: (i - 25) * 3,
    }
}

fn engine() -> Engine {
    let mut eng = Engine::new(
        "g".into(),
        "orders".into(),
        "t".into(),
        Arc::new(Counters::default()),
        1000,
        1024,
        512,
    );
    for i in 0..50 {
        let r = row(i);
        eng.publish(
            format!("k{i:02}"),
            Some(json!({
                "sym": r.sym, "qty": r.qty, "px": r.px, "bid": r.bid, "ask": r.ask, "pnl": r.pnl
            })),
            false,
            None,
            "p",
        )
        .expect("publish");
    }
    eng
}

fn frame_keys(frames: &[Value]) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for f in frames {
        if let Some(rows) = f["rows"].as_array() {
            keys.extend(rows.iter().map(|r| r["key"].as_str().unwrap().to_string()));
        } else if f["op"] == "UPSERT" {
            keys.insert(f["key"].as_str().unwrap().to_string());
        }
    }
    keys
}

fn sow(eng: &mut Engine, sid: &str, filter: &str) -> BTreeSet<String> {
    let filter = Filter::parse(filter).unwrap_or_else(|e| panic!("{filter}: {e}"));
    assert!(filter.is_compiled());
    let frames: Vec<Value> = eng
        .subscribe(
            sid.into(),
            filter,
            SubscribeOptions::default(),
            "r",
            None,
            None,
        )
        .expect("subscribe")
        .into_iter()
        .map(|f| f.render().to_value())
        .collect();
    frame_keys(&frames)
}

fn expected(pred: impl Fn(&Row) -> bool) -> BTreeSet<String> {
    (0..50)
        .filter(|i| pred(&row(*i)))
        .map(|i| format!("k{i:02}"))
        .collect()
}

#[test]
fn sow_queries_with_like_arithmetic_and_functions() {
    let mut eng = engine();
    type Case = (&'static str, Box<dyn Fn(&Row) -> bool>);
    let cases: Vec<Case> = vec![
        ("/sym LIKE 'AA%'", Box::new(|r| r.sym.starts_with("AA"))),
        ("/sym LIKE '%PL'", Box::new(|r| r.sym.ends_with("PL"))),
        ("/sym LIKE 'A__L%'", Box::new(|r| r.sym == "AAPL")),
        ("/sym LIKE '_PP%'", Box::new(|r| r.sym == "ÄPPLE")),
        ("/sym LIKE '^A'", Box::new(|r| r.sym.starts_with('A'))),
        ("/sym LIKE 'PL'", Box::new(|r| r.sym.contains("PL"))),
        ("/sym NOT LIKE '%A%'", Box::new(|r| !r.sym.contains('A'))),
        (
            "/qty * /px >= 5000",
            Box::new(|r| r.qty as f64 * r.px >= 5000.0),
        ),
        ("/qty / 10 - 1 = /bid AND /pnl < 0", Box::new(|r| r.pnl < 0)),
        ("/bid < /ask", Box::new(|r| r.bid < r.ask)),
        ("/ask + 1 = /bid", Box::new(|r| r.ask + 1 == r.bid)),
        (
            "UPPER(/sym) = 'AAPL'",
            Box::new(|r| r.sym.eq_ignore_ascii_case("AAPL")),
        ),
        (
            "lower(/sym) LIKE 'a%'",
            Box::new(|r| r.sym.to_lowercase().starts_with('a')),
        ),
        ("LEN(/sym) = 4", Box::new(|r| r.sym.chars().count() == 4)),
        ("ABS(/pnl) > 60", Box::new(|r| r.pnl.abs() > 60)),
        (
            "UPPER(/sym) LIKE 'AA%' AND -/pnl >= 30",
            Box::new(|r| r.sym.to_uppercase().starts_with("AA") && -r.pnl >= 30),
        ),
        (
            "(/qty + /bid) * 2 > 1000 OR LEN(/sym) = 5",
            Box::new(|r| (r.qty + r.bid) * 2 > 1000 || r.sym.chars().count() == 5),
        ),
    ];
    for (n, (filter, pred)) in cases.iter().enumerate() {
        let want = expected(pred);
        assert!(!want.is_empty() && want.len() < 50, "{filter} is selective");
        assert_eq!(sow(&mut eng, &format!("s{n}"), filter), want, "{filter}");
    }
    assert!(sow(&mut eng, "none", "/qty / 0 > 0").is_empty());
    assert!(sow(&mut eng, "none2", "/missing * 2 > 0").is_empty());
}

fn drain(rx: &mut mpsc::Receiver<OutFrame>) -> Vec<(String, String, Option<String>)> {
    let mut out = Vec::new();
    while let Ok(f) = rx.try_recv() {
        let v = f.to_value();
        if v["op"] == "UPSERT" || v["op"] == "REMOVE" {
            out.push((
                v["op"].as_str().unwrap().to_string(),
                v["key"].as_str().unwrap().to_string(),
                v["reason"].as_str().map(str::to_string),
            ));
        }
    }
    out
}

#[test]
fn live_subscription_enters_and_exits_on_computed_filter() {
    let mut eng = engine();
    let (tx, mut rx) = mpsc::channel(64);
    eng.subscribe(
        "live".into(),
        Filter::parse("/qty * /px > 1000 AND UPPER(/sym) LIKE 'AA%' AND /bid < /ask").unwrap(),
        SubscribeOptions {
            snapshot: false,
            ..SubscribeOptions::default()
        },
        "r",
        Some(DeliverySink::Wire(SessionWireSink::single(tx))),
        None,
    )
    .expect("subscribe");
    let mut put = |sym: &str, qty: i64, px: f64| {
        eng.publish(
            "live1".into(),
            Some(json!({"sym": sym, "qty": qty, "px": px, "bid": 1, "ask": 2})),
            false,
            None,
            "p",
        )
        .expect("publish");
    };
    put("msft", 100, 20.0);
    put("aapl", 100, 20.0);
    put("aapl", 200, 20.0);
    put("aapl", 10, 20.0);
    put("aapl", 10, 200.0);
    assert_eq!(
        drain(&mut rx),
        vec![
            ("UPSERT".into(), "live1".into(), None),
            ("UPSERT".into(), "live1".into(), None),
            ("REMOVE".into(), "live1".into(), Some("FILTER_EXIT".into())),
            ("UPSERT".into(), "live1".into(), None),
        ]
    );
}
