//! Slow-consumer policies over real sockets: a subscriber stops reading while a publisher
//! floods its topic, so its kernel buffers and session queue fill.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, SlowClientCounters};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

const MESSAGES: u64 = 4000;

async fn broker() -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"1","versions":[1],"client":"t"}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap();
    ws
}

async fn subscribe(ws: &mut Ws, slow_client: Option<Value>) {
    let mut sub =
        json!({"op":"SUBSCRIBE","rid":"2","sid":"slow","topic":"orders","mode":"snapshot_live"});
    if let Some(policy) = slow_client {
        sub["slowClient"] = policy;
    }
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(
            !text.contains("\"op\":\"ERROR\""),
            "subscribe failed: {text}"
        );
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }
}

/// Publish [`MESSAGES`] 8 KiB documents (more than the loopback buffers hold) and wait
/// for every ack.
async fn flood(url: &str) {
    let ws = hello(url).await;
    let pad = "x".repeat(8 * 1024);
    let (mut tx, mut rx) = ws.split();
    let reader = tokio::spawn(async move {
        let mut acks = 0;
        while acks < MESSAGES {
            let text = rx.next().await.unwrap().unwrap().into_text().unwrap();
            if text.contains("\"op\":\"ACK\"") {
                acks += 1;
            }
        }
    });
    for n in 0..MESSAGES {
        let frame = json!({
            "op":"PUBLISH","rid":format!("p{n}"),"topic":"orders","key":format!("K-{}", n % 50),
            "data":{"region":"EMEA","status":"WORKING","n":n,"pad":pad}
        });
        tx.send(Message::Text(frame.to_string())).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(60), reader)
        .await
        .expect("acks")
        .unwrap();
}

struct Received {
    /// `(dseq, n)` of every UPSERT, in arrival order.
    upserts: Vec<(u64, u64)>,
    error: Option<Value>,
    closed: bool,
}

/// Read until the session closes or stays quiet for a second.
async fn drain(ws: &mut Ws) -> Received {
    let mut out = Received {
        upserts: Vec::new(),
        error: None,
        closed: false,
    };
    loop {
        match tokio::time::timeout(Duration::from_secs(1), ws.next()).await {
            Err(_) => return out,
            Ok(None) | Ok(Some(Err(_))) => {
                out.closed = true;
                return out;
            }
            Ok(Some(Ok(Message::Close(_)))) => {
                out.closed = true;
                return out;
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                let v: Value = serde_json::from_str(&text).unwrap();
                match v.get("op").and_then(Value::as_str) {
                    Some("UPSERT") => out.upserts.push((
                        v["dseq"]
                            .as_str()
                            .and_then(|d| d.parse().ok())
                            .expect("dseq"),
                        v["data"]["n"].as_u64().expect("n"),
                    )),
                    Some("ERROR") => out.error = Some(v),
                    _ => {}
                }
            }
            Ok(Some(Ok(_))) => {}
        }
    }
}

fn slow_counter(rt: &BrokerRuntime, pick: fn(&SlowClientCounters) -> &AtomicU64) -> u64 {
    pick(&rt.counters.slow_clients).load(Ordering::Relaxed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_policy_ends_the_session_with_slow_client() {
    let (rt, url) = broker().await;
    let mut sub = hello(&url).await;
    subscribe(&mut sub, Some(json!("disconnect"))).await;
    flood(&url).await;
    let got = drain(&mut sub).await;
    let err = got.error.expect("SLOW_CLIENT error before close");
    assert_eq!(err["code"], "SLOW_CLIENT");
    assert_eq!(err["sid"], "slow");
    assert!(got.closed, "session must close");
    assert!((got.upserts.len() as u64) < MESSAGES);
    assert_eq!(slow_counter(&rt, |c| &c.disconnects), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_newest_default_keeps_the_session_and_reports_gaps() {
    let (rt, url) = broker().await;
    let mut sub = hello(&url).await;
    subscribe(&mut sub, None).await;
    flood(&url).await;
    let got = drain(&mut sub).await;
    assert!(!got.closed && got.error.is_none());
    let n = got.upserts.len() as u64;
    assert!(n < MESSAGES, "the flood must overflow the subscriber");
    let dropped = slow_counter(&rt, |c| &c.dropped_newest);
    assert!(dropped > 0);
    assert_eq!(n + dropped, MESSAGES);
    let tail_missing = got.upserts.last().map(|u| u.1) != Some(MESSAGES - 1);
    let has_dseq_gap = got.upserts.windows(2).any(|w| w[1].0 > w[0].0 + 1);
    assert!(
        has_dseq_gap || tail_missing,
        "drops must appear as dseq gaps or a missing final message"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_oldest_ring_delivers_the_newest_messages() {
    let (rt, url) = broker().await;
    let mut sub = hello(&url).await;
    subscribe(
        &mut sub,
        Some(json!({"policy":"drop_oldest","backlog":100})),
    )
    .await;
    flood(&url).await;
    let got = drain(&mut sub).await;
    assert!(!got.closed && got.error.is_none());
    assert!(slow_counter(&rt, |c| &c.dropped_oldest) > 0);
    let tail: Vec<u64> = got.upserts.iter().rev().take(100).map(|u| u.1).collect();
    let expected: Vec<u64> = (MESSAGES - 100..MESSAGES).rev().collect();
    assert_eq!(
        tail, expected,
        "the ring keeps the newest 100 messages, in order"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_enough_backlog_delivers_everything_in_order() {
    let (rt, url) = broker().await;
    let mut sub = hello(&url).await;
    subscribe(
        &mut sub,
        Some(json!({"policy":"disconnect","backlog":MESSAGES})),
    )
    .await;
    flood(&url).await;
    let got = drain(&mut sub).await;
    assert!(!got.closed && got.error.is_none());
    let ns: Vec<u64> = got.upserts.iter().map(|u| u.1).collect();
    assert_eq!(ns, (0..MESSAGES).collect::<Vec<_>>());
    assert!(got.upserts.windows(2).all(|w| w[1].0 == w[0].0 + 1));
    assert!(
        slow_counter(&rt, |c| &c.backlogged) > 0,
        "the backlog was used"
    );
    assert_eq!(slow_counter(&rt, |c| &c.disconnects), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflate_policy_converges_to_the_latest_state_of_every_key() {
    let (rt, url) = broker().await;
    let mut sub = hello(&url).await;
    subscribe(&mut sub, Some(json!({"policy":"conflate"}))).await;
    flood(&url).await;
    let got = drain(&mut sub).await;
    assert!(!got.closed && got.error.is_none());
    assert!(
        (got.upserts.len() as u64) < MESSAGES,
        "the stall was conflated"
    );
    assert!(slow_counter(&rt, |c| &c.coalesced) > 0);
    assert_eq!(slow_counter(&rt, |c| &c.disconnects), 0);
    let mut latest = std::collections::BTreeMap::new();
    for (_, n) in &got.upserts {
        latest.insert(n % 50, *n);
    }
    let expected: std::collections::BTreeMap<u64, u64> =
        (0..50).map(|k| (k, MESSAGES - 50 + k)).collect();
    assert_eq!(latest, expected, "every key ends at its newest version");
    assert!(got.upserts.windows(2).all(|w| w[1].0 > w[0].0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflation_key_coalesces_a_window_by_payload_field() {
    let (_rt, url) = broker().await;
    let mut sub = hello(&url).await;
    let frame = json!({
        "op":"SUBSCRIBE","rid":"2","sid":"c","topic":"orders","mode":"snapshot_live",
        "conflationMs":"250ms","conflationKey":"/region"
    });
    sub.send(Message::Text(frame.to_string())).await.unwrap();
    loop {
        let text = sub.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(!text.contains("\"op\":\"ERROR\""), "{text}");
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }
    let mut publisher = hello(&url).await;
    for n in 0..100u64 {
        let frame = json!({
            "op":"PUBLISH","rid":format!("p{n}"),"topic":"orders","key":format!("K-{n}"),
            "data":{"region":"EMEA","n":n}
        });
        publisher
            .send(Message::Text(frame.to_string()))
            .await
            .unwrap();
    }
    let got = drain(&mut sub).await;
    assert!(
        !got.upserts.is_empty() && got.upserts.len() < 10,
        "{:?}",
        got.upserts
    );
    assert_eq!(got.upserts.last().map(|u| u.1), Some(99));
}

#[tokio::test]
async fn bad_conflation_settings_are_rejected() {
    let (_rt, url) = broker().await;
    let mut ws = hello(&url).await;
    ws.send(Message::Text(
        json!({"op":"SUBSCRIBE","rid":"2","sid":"s","topic":"orders","conflationKey":"region"})
            .to_string(),
    ))
    .await
    .unwrap();
    let text = loop {
        let text = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("reply within 10 s")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if !text.contains("HEARTBEAT") {
            break text;
        }
    };
    assert!(text.contains("BAD_SCHEMA"), "{text}");
}

#[tokio::test]
async fn unknown_policy_is_rejected() {
    let (_rt, url) = broker().await;
    let mut ws = hello(&url).await;
    ws.send(Message::Text(
        json!({"op":"SUBSCRIBE","rid":"2","sid":"s","topic":"orders","slowClient":"pause"})
            .to_string(),
    ))
    .await
    .unwrap();
    let text = loop {
        let text = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("reply within 10 s")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if !text.contains("HEARTBEAT") {
            break text;
        }
    };
    assert!(
        text.contains("BAD_SCHEMA") && text.contains("pause"),
        "{text}"
    );
}
