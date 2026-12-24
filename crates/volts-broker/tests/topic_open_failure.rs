//! A durable broker never serves a topic whose log it cannot open: the write is refused, the
//! topic is not listed, and the next request tries again.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn start(data_dir: &std::path::Path) -> (Arc<BrokerRuntime>, Ws) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind = listener.local_addr().unwrap();
    drop(listener);
    let rt = Arc::new(
        BrokerRuntime::new(BrokerConfig {
            ws_bind: bind,
            data_dir: Some(data_dir.into()),
            ..Default::default()
        })
        .unwrap(),
    );
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(state).await }
    });
    let url = format!("ws://{bind}/v1/ws");
    let mut ws = loop {
        match connect_async(&url).await {
            Ok((ws, _)) => break ws,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
        }
    };
    let hello = json!({"op": "HELLO", "rid": "h", "versions": [1], "client": "t",
        "capabilities": []});
    assert_eq!(request(&mut ws, hello).await["op"], "WELCOME");
    (rt, ws)
}

async fn request(ws: &mut Ws, msg: Value) -> Value {
    ws.send(Message::Text(msg.to_string())).await.unwrap();
    loop {
        match ws.next().await.expect("open").expect("frame") {
            Message::Text(t) if !t.contains("HEARTBEAT") => {
                return serde_json::from_str(&t).unwrap()
            }
            _ => continue,
        }
    }
}

fn publish(rid: &str) -> Value {
    json!({"op": "PUBLISH", "rid": rid, "topic": "fills", "key": "F1",
        "data": {"qty": "7"}, "delete": false})
}

#[tokio::test]
async fn a_topic_that_cannot_open_its_log_is_refused_then_recovers() {
    let tmp = tempfile::tempdir().unwrap();
    let (rt, mut ws) = start(tmp.path()).await;
    // A file where the topic's directory belongs: opening the log fails with an I/O error.
    let topic_dir = tmp.path().join("topics").join("fills");
    std::fs::create_dir_all(topic_dir.parent().unwrap()).unwrap();
    std::fs::write(&topic_dir, b"in the way").unwrap();

    for rid in ["p1", "p2"] {
        let reply = request(&mut ws, publish(rid)).await;
        assert_eq!(reply["op"], "ERROR", "{reply}");
        assert_eq!(reply["rid"], rid);
        assert_eq!(reply["code"], "BUSY");
        assert_eq!(reply["retryable"], true);
        assert!(rt.topics.existing(Some("fills")).is_none());
    }
    // Topics that can open are unaffected.
    let mut other = publish("p3");
    other["topic"] = json!("trades");
    assert_eq!(request(&mut ws, other).await["op"], "ACK");

    std::fs::remove_file(&topic_dir).unwrap();
    let reply = request(&mut ws, publish("p4")).await;
    assert_eq!(reply["op"], "ACK", "{reply}");
    let fills = rt.topics.existing(Some("fills")).expect("open now");
    assert!(fills.read().await.durable_lane().is_some());
    assert!(topic_dir.join("partition").is_dir());
}

#[tokio::test]
async fn a_damaged_topic_log_is_a_permanent_corrupt_log_error() {
    let tmp = tempfile::tempdir().unwrap();
    let (rt, mut ws) = start(tmp.path()).await;
    let partition = tmp.path().join("topics").join("fills").join("partition");
    std::fs::create_dir_all(&partition).unwrap();
    std::fs::write(partition.join("segment-00000000.log"), [7u8; 4096]).unwrap();

    let reply = request(&mut ws, publish("p1")).await;
    assert_eq!(reply["op"], "ERROR", "{reply}");
    assert_eq!(reply["code"], "CORRUPT_LOG");
    assert_eq!(reply["retryable"], false);
    assert!(rt.topics.existing(Some("fills")).is_none());
}
