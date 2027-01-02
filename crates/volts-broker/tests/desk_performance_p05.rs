//! P05 concurrent independent owner lanes with ordered replies.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn start() -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_bind = listener.local_addr().unwrap();
    let config = BrokerConfig {
        ws_bind,
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready.clone(), None);
        async move { rt.run_ws_on(listener, state).await }
    });
    (rt, format!("ws://{ws_bind}/v1/ws"))
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({
            "op":"HELLO","rid":"h","versions":[1],"client":"p05",
            "capabilities":["dx_extensions_v1","dx_multi_topic_publish_v1","dx_read_v1"]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&frame).unwrap();
        if v["op"] == "WELCOME" {
            return ws;
        }
    }
}

async fn send(ws: &mut Ws, req: Value) {
    ws.send(Message::Text(req.to_string())).await.unwrap();
}

async fn recv_ops(ws: &mut Ws, n: usize) -> Vec<Value> {
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while out.len() < n {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                out.push(v);
            }
        }
    })
    .await
    .expect("replies");
    out
}

fn independent(rid: &str, topic: &str, key: &str, qty: i64) -> Value {
    json!({
        "op":"PUBLISH","rid":rid,"topic":topic,"key":key,
        "data":{"qty": qty},"independentTopics": true
    })
}

#[tokio::test]
async fn held_lane_a_lets_b_commit_without_crossing_a_reply() {
    let (rt, url) = start().await;
    let engine_a = rt.topics.engine_for(Some("laneA")).await.unwrap();
    let mut ws = hello(&url).await;
    let hold = engine_a.write_owned().await;
    send(&mut ws, independent("a1", "laneA", "x", 1)).await;
    // Force separate socket reads so the first run is already assigned.
    tokio::time::sleep(Duration::from_millis(25)).await;
    send(&mut ws, independent("b1", "laneB", "y", 1)).await;
    send(&mut ws, independent("a2", "laneA", "x", 2)).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let early = tokio::time::timeout(Duration::from_millis(50), recv_ops(&mut ws, 1)).await;
    assert!(early.is_err(), "no reply should cross the held A slot");

    let observer = rt.topics.engine_for(Some("laneB")).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        if observer.read().await.committed_offset() >= 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "B should commit while A is held"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(hold);
    let replies = recv_ops(&mut ws, 3).await;
    let rids: Vec<_> = replies
        .iter()
        .map(|v| v["rid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(rids, ["a1", "b1", "a2"]);
    assert_eq!(replies[0]["offset"], "1");
    assert_eq!(replies[2]["offset"], "2");
}

#[tokio::test]
async fn disconnect_does_not_resubmit_an_admitted_write() {
    let (rt, url) = start().await;
    let mut ws = hello(&url).await;
    let a = rt.topics.engine_for(Some("gapA")).await.unwrap();
    let b = rt.topics.engine_for(Some("gapB")).await.unwrap();
    let hold = a.clone().write_owned().await;
    send(&mut ws, independent("a1", "gapA", "x", 1)).await;
    send(&mut ws, independent("b1", "gapB", "y", 1)).await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while b.read().await.committed_offset() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(ws);
    drop(hold);
    tokio::time::timeout(Duration::from_secs(3), async {
        while a.read().await.committed_offset() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(a.read().await.committed_offset(), 1);
    assert_eq!(b.read().await.committed_offset(), 1);
}

#[tokio::test]
async fn blocked_lane_backpressures_without_losing_later_completions() {
    let (rt, url) = start().await;
    let hold = rt
        .topics
        .engine_for(Some("holdA"))
        .await
        .unwrap()
        .write_owned()
        .await;
    let b = rt.topics.engine_for(Some("freeB")).await.unwrap();
    let mut ws = hello(&url).await;
    send(&mut ws, independent("a1", "holdA", "x", 1)).await;
    for i in 1..=512 {
        send(&mut ws, independent(&format!("b{i}"), "freeB", "y", i)).await;
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while b.read().await.committed_offset() < 255 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), recv_ops(&mut ws, 1))
            .await
            .is_err()
    );
    assert_eq!(b.read().await.committed_offset(), 255);
    drop(hold);
    let replies = recv_ops(&mut ws, 513).await;
    assert_eq!(replies[0]["rid"], "a1");
    for (i, reply) in replies.iter().enumerate().skip(1) {
        assert_eq!(reply["op"], "ACK");
        assert_eq!(reply["rid"], format!("b{i}"));
        assert_eq!(reply["offset"], i.to_string());
        assert_eq!(reply["level"], "APPLIED");
        assert_eq!(reply["achieved"], "APPLIED");
    }
}
