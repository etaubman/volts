//! P06 journaled non-strict eligibility and receipt boundaries.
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

async fn start(root: &std::path::Path) -> (Arc<BrokerRuntime>, Ws) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_bind = listener.local_addr().unwrap();
    let config = BrokerConfig {
        ws_bind,
        data_dir: Some(root.to_path_buf()),
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let server = rt.clone();
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    tokio::spawn(async move { server.run_ws_on(listener, state).await });
    let ws = hello(
        &format!("ws://{ws_bind}/v1/ws"),
        vec![
            "dx_extensions_v1",
            "dx_multi_topic_publish_v1",
            "dx_read_v1",
        ],
    )
    .await;
    (rt, ws)
}

async fn hello(url: &str, caps: Vec<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p06","capabilities":caps})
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
    tokio::time::timeout(Duration::from_secs(6), async {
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

fn publish(rid: &str, topic: &str, qty: usize) -> Value {
    json!({"op":"PUBLISH","rid":rid,"topic":topic,"key":"k","data":{"qty":qty},"independentTopics":true})
}

fn producer(rid: &str) -> Value {
    let mut req = publish(rid, "journal", 3);
    req["producerId"] = json!("p");
    req["producerSeq"] = json!("1");
    req
}

#[tokio::test]
async fn batch_inner_results_stay_ordered_and_outer_receipt_is_not_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, mut ws) = start(dir.path()).await;
    send(&mut ws, publish("before", "other", 1)).await;
    let mut version = publish("i2", "journal", 2);
    version["expectedVersion"] = json!("9");
    send(
        &mut ws,
        json!({"op":"BATCH","rid":"batch",
        "entries":[publish("i1","journal",1), version, producer("i3")]}),
    )
    .await;
    send(&mut ws, producer("retry")).await;
    send(&mut ws, publish("after", "other", 2)).await;
    let replies = recv_ops(&mut ws, 7).await;
    for (reply, rid) in replies
        .iter()
        .zip(["before", "i1", "i2", "i3", "batch", "retry", "after"])
    {
        assert_eq!(reply["rid"], rid);
        assert_eq!(reply["op"], "ACK", "{reply}");
    }
    assert_eq!(replies[1]["offset"], "1");
    assert_eq!(replies[2]["level"], "REJECTED");
    assert_eq!(replies[3]["offset"], "2");
    assert_eq!(replies[4]["level"], "RECEIVED");
    assert!(replies[4].get("achieved").is_none());
    assert_eq!(replies[5]["duplicate"], true);
    assert_eq!(replies[5]["offset"], "2");
    assert_eq!(replies[6]["offset"], "2");
    let engine = rt.topics.engine_for(Some("journal")).await.unwrap();
    assert_eq!(engine.read().await.committed_offset(), 2);
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn written_receipt_ledger_survives_runtime_restart_and_producer_retry() {
    let dir = tempfile::tempdir().unwrap();
    // Drop the entire first runtime before reopening. No checkpoint or
    // shutdown flush is requested between the observer ledger and recovery.
    let ledger = runtime().block_on(async {
        let (_rt, mut ws) = start(dir.path()).await;
        for n in 0..160 {
            let mut write = publish(&n.to_string(), &format!("book{}", n % 10), n);
            write["key"] = json!(format!("k{n}"));
            send(&mut ws, write).await;
        }
        send(&mut ws, producer("once")).await;
        let ledger = recv_ops(&mut ws, 161).await;
        for (n, ack) in ledger.iter().enumerate() {
            assert_eq!(ack["op"], "ACK", "{ack}");
            assert_eq!(ack["level"], "APPLIED");
            assert!(
                matches!(ack["achieved"].as_str(), Some("WRITTEN" | "DURABLE")),
                "{ack}"
            );
            if n < 160 {
                assert_eq!(ack["rid"], n.to_string());
                assert_eq!(ack["offset"], (n / 10 + 1).to_string());
            }
        }
        ledger
    });
    runtime().block_on(async {
        let (rt, mut ws) = start(dir.path()).await;
        for (n, ack) in ledger.iter().take(160).enumerate() {
            let topic = format!("book{}", n % 10);
            send(
                &mut ws,
                json!({"op":"GET","rid":"g","topic":topic,"key":format!("k{n}")}),
            )
            .await;
            let reply = recv_ops(&mut ws, 1).await;
            assert_eq!(reply[0]["row"]["data"]["qty"], n, "{reply:?}");
            assert_eq!(reply[0]["row"]["version"], ack["offset"]);
            assert_eq!(reply[0]["cut"]["offset"], "16");
        }
        send(&mut ws, producer("retry")).await;
        let retry = recv_ops(&mut ws, 1).await;
        assert_eq!(retry[0]["duplicate"], true, "{retry:?}");
        assert_eq!(retry[0]["offset"], ledger[160]["offset"]);
        let engine = rt.topics.engine_for(Some("journal")).await.unwrap();
        assert_eq!(engine.read().await.committed_offset(), 1);
    });
}
