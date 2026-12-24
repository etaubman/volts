//! `sow_and_subscribe` over a real WebSocket while two publishers rewrite, delete and
//! insert keys on the same topic. The publishers' acknowledged offsets give the exact SOW
//! at any offset, so the test checks that the snapshot is the SOW at its cut, that every
//! later write arrives once and in commit order, that the final view equals the SOW, and
//! that the publishers kept committing while the snapshot streamed.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

const ROWS: u64 = 20_000;

async fn start() -> (String, tokio::task::JoinHandle<anyhow::Result<()>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: "127.0.0.1:0".parse().unwrap(),
        volatile_retention_entries: 1_000_000,
        delivery_queue_capacity: 1 << 20,
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let task = tokio::spawn(async move { rt.run_ws(state).await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    (format!("ws://127.0.0.1:{port}/v1/ws"), task)
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    send(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"t"}),
    )
    .await;
    loop {
        let v = next(&mut ws).await;
        if v["op"] == "WELCOME" {
            return ws;
        }
    }
}

async fn send(ws: &mut Ws, v: Value) {
    tokio::time::timeout(
        Duration::from_secs(10),
        ws.send(Message::Text(v.to_string())),
    )
    .await
    .expect("send within 10 s")
    .unwrap();
}

/// Publishes in flight while loading. Unread acks back up into the broker's socket, and
/// on Windows loopback that stalls both directions well before 20,000 pipelined frames.
const LOAD_WINDOW: u64 = 256;

/// Next non-heartbeat frame; panics after 20 s without one (heartbeats do not extend it).
async fn next(ws: &mut Ws) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let text = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("frame")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        if v["op"] != "HEARTBEAT" {
            return v;
        }
    }
}

/// One acknowledged write: `n` is unique per write; `None` for a delete.
#[derive(Debug, Clone)]
struct Write {
    offset: u64,
    key: String,
    n: Option<u64>,
    acked: Instant,
    latency: Duration,
}

fn publish_frame(rid: &str, key: &str, n: Option<u64>) -> Value {
    match n {
        Some(n) => json!({"op":"PUBLISH","rid":rid,"topic":"orders","key":key,
            "data":{"region":"EMEA","status":"WORKING","n":n}}),
        None => json!({"op":"PUBLISH","rid":rid,"topic":"orders","key":key,"delete":true}),
    }
}

fn ack_offset(v: &Value) -> u64 {
    assert_eq!(v["op"], "ACK", "{v}");
    v["offset"].as_str().unwrap().parse().unwrap()
}

/// Load `ROWS` keys with pipelined publishes, at most [`LOAD_WINDOW`] in flight.
async fn load(url: &str) -> Vec<Write> {
    let mut ws = hello(url).await;
    let started = Instant::now();
    let mut sent = 0u64;
    let mut out = Vec::new();
    while (out.len() as u64) < ROWS {
        while sent < ROWS && sent - (out.len() as u64) < LOAD_WINDOW {
            let key = format!("k{sent:06}");
            send(
                &mut ws,
                publish_frame(&format!("l{sent}"), &key, Some(sent)),
            )
            .await;
            sent += 1;
        }
        let v = next(&mut ws).await;
        if v["op"] != "ACK" {
            continue;
        }
        let i: u64 = v["rid"].as_str().unwrap()[1..].parse().unwrap();
        out.push(Write {
            offset: ack_offset(&v),
            key: format!("k{i:06}"),
            n: Some(i),
            acked: Instant::now(),
            latency: started.elapsed(),
        });
    }
    out
}

/// Publish until `stop`, one write in flight at a time: rewrites, deletes and inserts on
/// both sides of the key range.
async fn churn(url: String, writer: u64, stop: Arc<AtomicBool>) -> Vec<Write> {
    let mut ws = hello(&url).await;
    let mut out = Vec::new();
    let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ writer;
    let mut i = 0u64;
    while !stop.load(Ordering::Relaxed) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let key = match x % 4 {
            0 => format!("a{:06}", x % 3_000),
            1 => format!("z{:06}", x % 3_000),
            _ => format!("k{:06}", x % ROWS),
        };
        let n = (x % 5 != 0).then_some(1_000_000_000 * (writer + 1) + i);
        let rid = format!("w{i}");
        let sent = Instant::now();
        send(&mut ws, publish_frame(&rid, &key, n)).await;
        let v = loop {
            let v = next(&mut ws).await;
            if v["rid"] == rid {
                break v;
            }
        };
        i += 1;
        if v["op"] != "ACK" {
            // Deleting a key that does not exist.
            assert!(n.is_none(), "{v}");
            continue;
        }
        if v["level"] != "APPLIED" {
            continue;
        }
        out.push(Write {
            offset: ack_offset(&v),
            key,
            n,
            acked: Instant::now(),
            latency: sent.elapsed(),
        });
    }
    out
}

fn sow_at(writes: &[Write], through: u64) -> BTreeMap<String, u64> {
    let mut sow = BTreeMap::new();
    for w in writes.iter().filter(|w| w.offset <= through) {
        match w.n {
            Some(n) => sow.insert(w.key.clone(), n),
            None => sow.remove(&w.key),
        };
    }
    sow
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_under_same_topic_churn_is_point_in_time_and_does_not_starve_publishers() {
    let (url, _broker) = start().await;
    let mut writes = load(&url).await;

    let stop = Arc::new(AtomicBool::new(false));
    let churners: Vec<_> = (0..2)
        .map(|w| tokio::spawn(churn(url.clone(), w, stop.clone())))
        .collect();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut sub = hello(&url).await;
    let subscribed = Instant::now();
    send(
        &mut sub,
        json!({"op":"SUBSCRIBE","rid":"s","sid":"churn","topic":"orders"}),
    )
    .await;
    let mut snapshot: BTreeMap<String, u64> = BTreeMap::new();
    let cut = loop {
        let v = next(&mut sub).await;
        match v["op"].as_str().unwrap() {
            "ERROR" => panic!("subscription failed: {v}"),
            "ROWS" => {
                for row in v["rows"].as_array().unwrap() {
                    let key = row["key"].as_str().unwrap().to_string();
                    let n = row["data"]["n"].as_u64().unwrap();
                    assert!(snapshot.insert(key.clone(), n).is_none(), "{key} twice");
                }
            }
            "SNAPSHOT_END" => break v["cut"]["0"].as_str().unwrap().parse::<u64>().unwrap(),
            op @ ("UPSERT" | "REMOVE") => panic!("live {op} before SNAPSHOT_END"),
            _ => {}
        }
    };
    let snapshot_end_at = Instant::now();
    // Keep churning briefly so live changes follow the snapshot.
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.store(true, Ordering::Relaxed);
    for c in churners {
        writes.extend(c.await.unwrap());
    }
    writes.sort_by_key(|w| w.offset);
    let final_offset = writes.last().unwrap().offset;
    let mut changes: Vec<(u64, String, Option<u64>)> = Vec::new();
    let mut last_seen = cut;
    let deadline = Instant::now() + Duration::from_secs(60);
    while last_seen < final_offset {
        assert!(
            Instant::now() < deadline,
            "subscriber stuck at offset {last_seen} of {final_offset}"
        );
        let v = next(&mut sub).await;
        if let op @ ("UPSERT" | "REMOVE") = v["op"].as_str().unwrap() {
            let offset: u64 = v["offset"].as_str().unwrap().parse().unwrap();
            assert!(offset > last_seen, "offsets in commit order");
            last_seen = offset;
            let key = v["key"].as_str().unwrap().to_string();
            let n = (op == "UPSERT").then(|| v["data"]["n"].as_u64().unwrap());
            changes.push((offset, key, n));
        }
    }

    assert_eq!(
        snapshot,
        sow_at(&writes, cut),
        "snapshot is the SOW at its cut"
    );
    let expected: Vec<(u64, String, Option<u64>)> = writes
        .iter()
        .filter(|w| w.offset > cut)
        .map(|w| (w.offset, w.key.clone(), w.n))
        .collect();
    assert_eq!(changes, expected, "every later write once, in commit order");
    let mut view = snapshot.clone();
    for (_, key, n) in &changes {
        match n {
            Some(n) => view.insert(key.clone(), *n),
            None => view.remove(key),
        };
    }
    assert_eq!(
        view,
        sow_at(&writes, final_offset),
        "view converges on the SOW"
    );

    let during: Vec<&Write> = writes
        .iter()
        .filter(|w| w.offset > cut && w.acked >= subscribed && w.acked <= snapshot_end_at)
        .collect();
    let mut latencies: Vec<Duration> = during.iter().map(|w| w.latency).collect();
    latencies.sort();
    let max = latencies.last().copied().unwrap_or_default();
    eprintln!(
        "snapshot of {} rows in {:?}; {} same-topic writes committed during it, ack max {:?}; {} live changes after",
        snapshot.len(),
        snapshot_end_at - subscribed,
        during.len(),
        max,
        changes.len()
    );
    assert!(
        !during.is_empty(),
        "same-topic publishers committed while the snapshot streamed"
    );
    assert!(
        max < Duration::from_secs(2),
        "a same-topic publish waited {max:?} behind the snapshot"
    );
}
