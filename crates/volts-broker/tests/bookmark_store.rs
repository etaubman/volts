//! Server-side named bookmarks (`BOOKMARK_ACK` + `MOST_RECENT`) and timestamp bookmarks,
//! across a broker restart on the same data directory.

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Broker {
    url: String,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start(data_dir: Option<&Path>) -> Broker {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: "127.0.0.1:0".parse().unwrap(),
        data_dir: data_dir.map(Path::to_path_buf),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let task = tokio::spawn(async move { rt.run_ws(state).await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    Broker {
        url: format!("ws://127.0.0.1:{port}/v1/ws"),
        task,
    }
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    send(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"t"}),
    )
    .await;
    reply(&mut ws, "h").await;
    ws
}

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

/// Next frame answering `rid` (skipping heartbeats and deliveries).
async fn reply(ws: &mut Ws, rid: &str) -> Value {
    loop {
        let text = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("reply")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        if v["rid"] == rid {
            return v;
        }
    }
}

async fn publish(url: &str, from: u64, to: u64) {
    let mut ws = hello(url).await;
    for n in from..to {
        let rid = format!("p{n}");
        send(
            &mut ws,
            json!({"op":"PUBLISH","rid":rid,"topic":"orders","key":format!("K{n}"),
                "data":{"region":"EMEA","status":"WORKING","n":n}}),
        )
        .await;
        let ack = reply(&mut ws, &rid).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
    }
}

/// Subscribe with `bookmark` and return the `n` of every replayed UPSERT.
async fn replay(url: &str, bookmark: Value, name: Option<&str>) -> Vec<u64> {
    let mut ws = hello(url).await;
    let mut sub =
        json!({"op":"SUBSCRIBE","rid":"s","sid":"replay","topic":"orders","bookmark":bookmark});
    if let Some(name) = name {
        sub["bookmarkName"] = json!(name);
    }
    send(&mut ws, sub).await;
    let mut got = Vec::new();
    loop {
        let text = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("replay frames")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        match v["op"].as_str() {
            Some("UPSERT") => got.push(v["data"]["n"].as_u64().unwrap()),
            Some("REPLAY_END") => return got,
            Some("ERROR") => panic!("subscribe failed: {v}"),
            _ => {}
        }
    }
}

async fn bookmark_ack(url: &str, name: &str, offset: u64) -> Value {
    let mut ws = hello(url).await;
    send(
        &mut ws,
        json!({"op":"BOOKMARK_ACK","rid":"b","topic":"orders","name":name,"bookmark":offset.to_string()}),
    )
    .await;
    reply(&mut ws, "b").await
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn most_recent_resumes_after_the_stored_bookmark_across_restart() {
    let dir = tempfile::TempDir::new().unwrap();
    let broker = start(Some(dir.path())).await;
    publish(&broker.url, 0, 10).await;
    assert_eq!(
        replay(&broker.url, json!("MOST_RECENT"), Some("risk")).await,
        (0..10).collect::<Vec<_>>(),
        "nothing stored yet: MOST_RECENT starts at EPOCH"
    );
    let ack = bookmark_ack(&broker.url, "risk", 4).await;
    assert_eq!(
        (ack["op"].as_str(), ack["level"].as_str()),
        (Some("ACK"), Some("PERSISTED"))
    );
    let back = bookmark_ack(&broker.url, "risk", 2).await;
    assert_eq!(back["bookmark"], "4", "bookmarks never move backwards");
    drop(broker);

    let broker = start(Some(dir.path())).await;
    assert_eq!(
        replay(&broker.url, json!("MOST_RECENT"), Some("risk")).await,
        (4..10).collect::<Vec<_>>()
    );
    assert_eq!(
        replay(&broker.url, json!("MOST_RECENT"), Some("other")).await,
        (0..10).collect::<Vec<_>>()
    );
    publish(&broker.url, 10, 12).await;
    bookmark_ack(&broker.url, "risk", 11).await;
    assert_eq!(
        replay(&broker.url, json!("MOST_RECENT"), Some("risk")).await,
        vec![11]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn most_recent_without_a_name_is_rejected() {
    let broker = start(None).await;
    let mut ws = hello(&broker.url).await;
    send(
        &mut ws,
        json!({"op":"SUBSCRIBE","rid":"s","sid":"x","topic":"orders","bookmark":"MOST_RECENT"}),
    )
    .await;
    let err = reply(&mut ws, "s").await;
    assert_eq!(err["code"], "BAD_SCHEMA", "{err}");
}

async fn timestamp_replay(durable: bool) {
    let dir = tempfile::TempDir::new().unwrap();
    let data_dir = durable.then_some(dir.path());
    let mut broker = start(data_dir).await;
    publish(&broker.url, 0, 5).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mark = now_ns();
    tokio::time::sleep(Duration::from_millis(20)).await;
    publish(&broker.url, 5, 9).await;
    if durable {
        // A fresh broker has no in-memory commit times: the lookup scans the WAL.
        drop(broker);
        broker = start(data_dir).await;
    }
    assert_eq!(
        replay(&broker.url, json!({ "timestampNs": mark }), None).await,
        vec![5, 6, 7, 8]
    );
    assert_eq!(
        replay(&broker.url, json!({ "timestampNs": 1 }), None).await,
        (0..9).collect::<Vec<_>>(),
        "a time before the first message replays everything"
    );
    assert!(replay(
        &broker.url,
        json!({ "timestampNs": now_ns() + 60_000_000_000u64 }),
        None
    )
    .await
    .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_bookmarks_replay_from_the_volatile_window() {
    timestamp_replay(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_bookmarks_replay_from_the_wal_after_restart() {
    timestamp_replay(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rfc3339_timestamp_bookmarks_parse_on_the_wire() {
    let broker = start(None).await;
    publish(&broker.url, 0, 3).await;
    assert_eq!(
        replay(&broker.url, json!("TS:1970-01-01T00:00:01Z"), None).await,
        vec![0, 1, 2]
    );
}
