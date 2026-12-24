//! Live views over real sockets: a `view:join` subscriber on `orders` sees the join with
//! the `securities` topic move with both topics, and its replica, built only from the
//! frames it was sent, matches the broker's view.

use std::collections::BTreeMap;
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
    let ws_state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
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

async fn publish(ws: &mut Ws, topic: &str, key: &str, data: Option<Value>) {
    let mut frame = json!({"op":"PUBLISH","rid":"p","topic":topic,"key":key});
    match data {
        Some(d) => frame["data"] = d,
        None => frame["delete"] = json!(true),
    }
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    loop {
        let v: Value =
            serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        if v["op"] == "ACK" {
            return;
        }
        assert_ne!(v["op"], "ERROR", "{v}");
    }
}

/// The first view of a large topic is built beside live writes, and the subscriber still
/// converges on the topic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_first_asked_for_under_load_converges() {
    let (rt, url) = broker().await;
    let engine = rt.topics.engine_for(Some("orders")).await.unwrap();
    for i in 0..20_000 {
        let doc = json!({"desk": "D", "currency": "USD", "quantity": 1});
        engine
            .write()
            .await
            .publish(format!("k{i:05}"), Some(doc), false, None, "p")
            .unwrap();
    }
    let mut viewer = hello(&url).await;
    let subscribe = json!({"op":"SUBSCRIBE","rid":"s","sid":"view:grouped","topic":"orders"});
    viewer
        .send(Message::Text(subscribe.to_string()))
        .await
        .unwrap();
    let mut writer = hello(&url).await;
    for i in 0..200 {
        let doc = json!({"desk": "D", "currency": "USD", "quantity": 3});
        publish(
            &mut writer,
            "orders",
            &format!("k{:05}", i * 100),
            Some(doc),
        )
        .await;
    }
    let mut replica = BTreeMap::new();
    follow(&mut viewer, &mut replica, |v| {
        let sum = |d: &Value| d["sumQty"] == 20_400;
        sum(&v["data"])
            || v["rows"]
                .as_array()
                .is_some_and(|rows| rows.iter().any(|r| sum(&r["data"])))
    })
    .await;
    assert_eq!(replica.len(), 1);
}

/// Apply frames until `until` returns true for one of them.
async fn follow(
    ws: &mut Ws,
    replica: &mut BTreeMap<String, Value>,
    until: impl Fn(&Value) -> bool,
) {
    loop {
        let text = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("view frame")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        match v["op"].as_str().unwrap_or_default() {
            "ROWS" => {
                for row in v["rows"].as_array().unwrap() {
                    replica.insert(row["key"].as_str().unwrap().into(), row["data"].clone());
                }
            }
            "UPSERT" => {
                replica.insert(v["key"].as_str().unwrap().into(), v["data"].clone());
            }
            "REMOVE" => {
                replica.remove(v["key"].as_str().unwrap());
            }
            "ERROR" => panic!("{v}"),
            _ => {}
        }
        if until(&v) {
            return;
        }
    }
}

fn order(desk: &str, inst: &str, qty: i64) -> Option<Value> {
    Some(json!({"desk": desk, "currency": "USD", "instrument_id": inst, "quantity": qty}))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_join_follows_orders_and_securities_from_snapshot_to_deltas() {
    let (rt, url) = broker().await;
    let mut p = hello(&url).await;
    publish(
        &mut p,
        "securities",
        "I1",
        Some(json!({"symbol":"AAA","price":101})),
    )
    .await;
    publish(&mut p, "orders", "o1", order("d1", "I1", 10)).await;
    publish(&mut p, "orders", "o2", order("d1", "I2", 20)).await;

    let mut sub = hello(&url).await;
    sub.send(Message::Text(
        json!({"op":"SUBSCRIBE","rid":"2","sid":"view:join","topic":"orders"}).to_string(),
    ))
    .await
    .unwrap();
    let mut replica = BTreeMap::new();
    follow(&mut sub, &mut replica, |v| v["op"] == "SNAPSHOT_END").await;
    assert_eq!(replica["o1"]["securityPrice"], 101);
    assert!(replica["o2"]["securityPrice"].is_null());

    // Right side arrives later; the join catches up on the next tick.
    publish(
        &mut p,
        "securities",
        "I2",
        Some(json!({"symbol":"BBB","price":7})),
    )
    .await;
    follow(&mut sub, &mut replica, |v| {
        v["op"] == "UPSERT" && v["key"] == "o2" && v["data"]["securityPrice"] == 7
    })
    .await;

    // Partial update keeps the desk and instrument from the merged SOW document.
    publish(&mut p, "orders", "o1", Some(json!({"quantity": 15}))).await;
    publish(&mut p, "securities", "I1", None).await;
    publish(&mut p, "orders", "o2", None).await;
    // The security delete is pulled in before the order delete commits, so o1 loses
    // its price in the same fan-out that removes o2.
    follow(&mut sub, &mut replica, |v| {
        v["op"] == "REMOVE" && v["key"] == "o2"
    })
    .await;

    let engine = rt.engine.read().await;
    let want: BTreeMap<String, Value> = engine.view_rows(true).into_iter().collect();
    assert_eq!(replica, want);
    assert_eq!(want.len(), 1);
    assert_eq!(want["o1"]["desk"], "d1");
    assert_eq!(want["o1"]["quantity"], 15);
    assert!(want["o1"]["securityPrice"].is_null());
}
