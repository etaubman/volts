//! Protected feeds over one real socket: quotes, orders, executions and control share a
//! session whose reader stalls past every queue. Protected subscriptions must either
//! deliver every message with contiguous `dseq`, or break explicitly (`SLOW_CLIENT` with a
//! cursor, or the session closing) and resume from the last offset without a gap.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// More than a protected subscription's default backlog plus its session queue.
const PER_TOPIC: u64 = 6_000;
const KEYS: u64 = 50;
const QUOTES: &str = "td.quotes";
const PROTECTED: [&str; 3] = ["td.orders", "td.executions", "td.control"];

async fn broker() -> (Arc<BrokerRuntime>, String) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    drop(ws_listener);
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    drop(admin_listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{ws_port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ws_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    let admin_addr: std::net::SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(admin_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (rt, format!("ws://127.0.0.1:{ws_port}/v1/ws"))
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"t"}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap();
    ws
}

async fn next_json(ws: &mut Ws) -> Option<Value> {
    loop {
        match tokio::time::timeout(Duration::from_secs(20), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] != "HEARTBEAT" {
                    return Some(v);
                }
            }
            Ok(Some(Ok(Message::Close(_)))) | Ok(None) | Ok(Some(Err(_))) => return None,
            Ok(Some(Ok(_))) => {}
            Err(_) => panic!("no frame within 20 s"),
        }
    }
}

/// Subscribe and read through `SNAPSHOT_END` / `REPLAY_END`; `Err` carries an `ERROR`.
async fn subscribe(
    ws: &mut Ws,
    sid: &str,
    topic: &str,
    slow_client: Option<&Value>,
    bookmark: Option<Value>,
) -> Result<Vec<Value>, Value> {
    let mut sub =
        json!({"op":"SUBSCRIBE","rid":sid,"sid":sid,"topic":topic,"mode":"snapshot_live"});
    if let Some(p) = slow_client {
        sub["slowClient"] = p.clone();
    }
    if let Some(b) = bookmark {
        sub["bookmark"] = b;
    }
    ws.send(Message::Text(sub.to_string())).await.unwrap();
    let mut frames = Vec::new();
    loop {
        let v = next_json(ws).await.expect("socket open while subscribing");
        if v["op"] == "ERROR" && (v["rid"] == sid || v["sid"] == sid) {
            return Err(v);
        }
        let end = v["op"] == "SNAPSHOT_END" || v["op"] == "REPLAY_END";
        frames.push(v);
        if end {
            return Ok(frames);
        }
    }
}

/// Publish [`PER_TOPIC`] documents to every topic, round robin, and wait for every ack.
async fn flood(url: &str) {
    let ws = hello(url).await;
    let pad = "x".repeat(2 * 1024);
    let (mut tx, mut rx) = ws.split();
    let total = PER_TOPIC * (PROTECTED.len() as u64 + 1);
    let reader = tokio::spawn(async move {
        let mut acks = 0;
        while acks < total {
            let text = rx.next().await.unwrap().unwrap().into_text().unwrap();
            assert!(!text.contains("\"op\":\"ERROR\""), "{text}");
            if text.contains("\"op\":\"ACK\"") {
                acks += 1;
            }
        }
    });
    for n in 0..PER_TOPIC {
        for topic in std::iter::once(QUOTES).chain(PROTECTED) {
            let frame = json!({
                "op":"PUBLISH","rid":format!("{topic}-{n}"),"topic":topic,
                "key":format!("K-{}", n % KEYS),"data":{"n":n,"pad":pad}
            });
            tx.send(Message::Text(frame.to_string())).await.unwrap();
        }
    }
    tokio::time::timeout(Duration::from_secs(120), reader)
        .await
        .expect("acks")
        .unwrap();
}

#[derive(Default, Debug)]
struct Feed {
    /// `(dseq, offset, n)` of every UPSERT, in arrival order.
    upserts: Vec<(u64, u64, u64)>,
    error: Option<Value>,
}

/// Read until the session closes or stays quiet; returns per-sid feeds and whether it closed.
async fn read_all(ws: &mut Ws) -> (HashMap<String, Feed>, bool) {
    let mut feeds: HashMap<String, Feed> = HashMap::new();
    loop {
        let msg = match tokio::time::timeout(Duration::from_secs(2), ws.next()).await {
            Err(_) => return (feeds, false),
            Ok(m) => m,
        };
        let text = match msg {
            Some(Ok(Message::Text(t))) => t,
            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return (feeds, true),
            Some(Ok(_)) => continue,
        };
        let v: Value = serde_json::from_str(&text).unwrap();
        let Some(sid) = v["sid"].as_str() else {
            continue;
        };
        let feed = feeds.entry(sid.to_string()).or_default();
        match v["op"].as_str() {
            Some("UPSERT") => feed.upserts.push((
                v["dseq"].as_str().unwrap().parse().unwrap(),
                v["offset"].as_str().unwrap().parse().unwrap(),
                v["data"]["n"].as_u64().unwrap(),
            )),
            Some("ERROR") => feed.error = Some(v),
            _ => {}
        }
    }
}

fn lossy(policy: &Option<Value>) -> bool {
    policy.as_ref().is_some_and(|p| {
        let name = p.as_str().or_else(|| p["policy"].as_str()).unwrap_or("");
        name != "disconnect"
    })
}

async fn run(policy: Option<Value>) {
    let (rt, url) = broker().await;
    let mut ws = hello(&url).await;
    subscribe(&mut ws, "q", QUOTES, policy.as_ref(), None)
        .await
        .expect("quotes take any policy");
    for topic in PROTECTED {
        let sid = topic.trim_start_matches("td.");
        if lossy(&policy) {
            let err = subscribe(
                &mut ws,
                &format!("{sid}-lossy"),
                topic,
                policy.as_ref(),
                None,
            )
            .await
            .expect_err("lossy policies are refused on protected topics");
            assert_eq!(err["code"], "BAD_SCHEMA", "{err}");
            subscribe(&mut ws, sid, topic, None, None).await.unwrap();
        } else {
            subscribe(&mut ws, sid, topic, policy.as_ref(), None)
                .await
                .unwrap();
        }
    }

    flood(&url).await;
    let (feeds, closed) = read_all(&mut ws).await;
    let mut broke = false;
    for topic in PROTECTED {
        let sid = topic.trim_start_matches("td.");
        let feed = feeds.get(sid).map_or(&[][..], |f| &f.upserts[..]);
        for (i, (dseq, _, n)) in feed.iter().enumerate() {
            assert_eq!(*dseq, 3 + i as u64, "{policy:?} {sid}: dseq is contiguous");
            assert_eq!(*n, i as u64, "{policy:?} {sid}: no message skipped");
        }
        let got = feed.len() as u64;
        if got == PER_TOPIC {
            continue;
        }
        assert!(
            closed,
            "{policy:?} {sid}: {got} of {PER_TOPIC} without a break"
        );
        broke = true;
        let last = feed.last().map_or(0, |u| u.1);
        if let Some(err) = feeds.get(sid).and_then(|f| f.error.as_ref()) {
            assert_eq!(err["code"], "SLOW_CLIENT");
            assert_eq!(err["retryable"], true);
            assert_eq!(
                err["cursor"]["0"],
                last.to_string(),
                "{policy:?} {sid}: the cursor is the last delivered offset"
            );
        }
        let mut resumed = hello(&url).await;
        let replay = subscribe(
            &mut resumed,
            sid,
            topic,
            None,
            Some(json!({"0": last.to_string()})),
        )
        .await
        .unwrap();
        let ns: Vec<u64> = replay
            .iter()
            .filter(|f| f["op"] == "UPSERT")
            .map(|f| f["data"]["n"].as_u64().unwrap())
            .collect();
        assert_eq!(
            ns,
            (got..PER_TOPIC).collect::<Vec<_>>(),
            "{policy:?} {sid}: the resume replays exactly what was missed"
        );
    }
    if policy.is_none() {
        assert!(broke, "the stall must overflow a protected subscription");
        let kicked = feeds.values().filter(|f| f.error.is_some()).count();
        assert!(
            kicked >= 1,
            "an explicit SLOW_CLIENT names the subscription"
        );
    }

    // Quotes always converge on the latest state of every key.
    let mut fresh = hello(&url).await;
    let snap = subscribe(&mut fresh, "book", QUOTES, None, None)
        .await
        .unwrap();
    let mut book = BTreeMap::new();
    for f in snap.iter().filter(|f| f["op"] == "ROWS") {
        for row in f["rows"].as_array().unwrap() {
            book.insert(
                row["key"].as_str().unwrap().to_string(),
                row["data"]["n"].as_u64().unwrap(),
            );
        }
    }
    let expected: BTreeMap<String, u64> = (0..KEYS)
        .map(|k| (format!("K-{k}"), PER_TOPIC - KEYS + k))
        .collect();
    assert_eq!(book, expected);
    if !closed {
        let mut live = BTreeMap::new();
        for (_, _, n) in &feeds["q"].upserts {
            live.insert(format!("K-{}", n % KEYS), *n);
        }
        assert_eq!(live, expected, "{policy:?}: the quote view converges");
    }
    assert_eq!(
        rt.counters
            .slow_clients
            .dropped_newest
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "{policy:?}: nothing was silently dropped"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_socket_stall_under_the_default_policy() {
    run(None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_socket_stall_under_drop_newest() {
    run(Some(json!("drop_newest"))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_socket_stall_under_drop_oldest() {
    run(Some(json!({"policy":"drop_oldest","backlog":100}))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_socket_stall_under_disconnect() {
    run(Some(json!({"policy":"disconnect","backlog":256}))).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_socket_stall_under_conflate() {
    run(Some(json!("conflate"))).await;
}

#[tokio::test]
async fn protected_topics_refuse_conflation_windows() {
    let (_rt, url) = broker().await;
    let mut ws = hello(&url).await;
    for topic in PROTECTED {
        ws.send(Message::Text(
            json!({"op":"SUBSCRIBE","rid":"c","sid":"c","topic":topic,"conflationMs":"50ms"})
                .to_string(),
        ))
        .await
        .unwrap();
        let v = next_json(&mut ws).await.unwrap();
        assert_eq!(
            (&v["op"], &v["code"]),
            (&json!("ERROR"), &json!("BAD_SCHEMA")),
            "{v}"
        );
    }
    subscribe(&mut ws, "c", QUOTES, None, None).await.unwrap();
}
