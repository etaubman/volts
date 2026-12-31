//! Viewport subscriptions, MOVE_VIEWPORT overlap deltas, and replaceable conflation.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use tokio::net::TcpListener;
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
    let (mut ws, _) = connect_async(url).await.expect("connect");
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"viewport-it"}).to_string(),
    ))
    .await
    .unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        if text.contains("WELCOME") {
            break;
        }
    }
    ws
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn viewport_subscribe_and_move_overlap_delta() {
    let (_rt, url) = broker().await;
    let mut pub_ws = hello(&url).await;
    for i in 0..20u64 {
        let frame = json!({
            "op":"PUBLISH","rid":format!("p{i}"),"topic":"orders","key":format!("K-{i:02}"),
            "data":{"n":i,"status":"WORKING","region":"DESK"}
        });
        pub_ws.send(Message::Text(frame.to_string())).await.unwrap();
    }
    for _ in 0..20 {
        loop {
            let text = tokio::time::timeout(Duration::from_secs(10), pub_ws.next())
                .await
                .expect("publish ack")
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            if text.contains("\"op\":\"ACK\"") && text.contains("APPLIED") {
                break;
            }
        }
    }
    let mut sub = hello(&url).await;
    sub.send(Message::Text(
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"1","subId":"blotter","topic":"orders",
            "orderBy":{"field":"/n","desc":false},"offset":0,"limit":5,
            "conflationScope":"replaceable_state","conflationMs":250
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let mut rows = 0usize;
    loop {
        let text = tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("frame")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        assert!(!text.contains("\"code\":\"ERROR\""), "{text}");
        if text.contains("VIEWPORT_END") {
            break;
        }
        if text.contains("VIEWPORT_ROWS") {
            let v: serde_json::Value = serde_json::from_str(&text).unwrap();
            rows = v["rows"].as_array().map(|a| a.len()).unwrap_or(0);
        }
    }
    assert_eq!(rows, 5);

    sub.send(Message::Text(
        json!({
            "op":"MOVE_VIEWPORT","rid":"2","subId":"blotter","offset":3,"limit":5
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let delta = loop {
        let text = tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("delta")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("VIEWPORT_DELTA") {
            break text;
        }
    };
    let v: serde_json::Value = serde_json::from_str(&delta).unwrap();
    assert!(v["leave"].as_array().is_some());
    assert!(v["enter"].as_array().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn critical_fill_bypasses_replaceable_conflation_window() {
    let (_rt, url) = broker().await;
    let mut sub_ws = hello(&url).await;
    sub_ws
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE","rid":"s","sid":"fills","topic":"orders",
                "conflationScope":"replaceable_state","conflationMs":250
            })
            .to_string(),
        ))
        .await
        .unwrap();
    loop {
        let text = sub_ws.next().await.unwrap().unwrap().into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }
    let mut pub_ws = hello(&url).await;
    for i in 0..50u64 {
        pub_ws
            .send(Message::Text(
                json!({
                    "op":"PUBLISH","rid":format!("t{i}"),"topic":"orders","key":"K-TICK",
                    "data":{"status":"WORKING","n":i}
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let t0 = std::time::Instant::now();
    pub_ws
        .send(Message::Text(
            json!({
                "op":"PUBLISH","rid":"fill","topic":"orders","key":"K-TICK",
                "data":{"status":"FILLED","n":9999}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let fill_at = loop {
        let text = tokio::time::timeout(Duration::from_secs(5), sub_ws.next())
            .await
            .expect("recv")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("FILLED") {
            break t0.elapsed();
        }
    };
    assert!(
        fill_at < Duration::from_millis(200),
        "critical fill took {fill_at:?}; expected immediate bypass"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orders_algo_subscribe_receives_live_upsert_with_crit_seq() {
    let (_rt, url) = broker().await;
    let mut sub_ws = hello(&url).await;
    sub_ws
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE","rid":"s","sid":"crit","topic":"orders.algo",
                "conflationScope":"replaceable_state","conflationMs":250
            })
            .to_string(),
        ))
        .await
        .unwrap();
    loop {
        let text = sub_ws.next().await.unwrap().unwrap().into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }
    let mut pub_ws = hello(&url).await;
    pub_ws
        .send(Message::Text(
            json!({
                "op":"PUBLISH","rid":"f","topic":"orders.algo","key":"K-1",
                "data":{"seq":1,"status":"FILLED","critSeq":42,"_pubNs":123456789}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let mut got_upsert = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let text = tokio::time::timeout(Duration::from_secs(2), sub_ws.next())
            .await
            .expect("frame")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("\"op\":\"UPSERT\"") && text.contains("critSeq") {
            got_upsert = true;
            break;
        }
    }
    assert!(
        got_upsert,
        "expected UPSERT with critSeq on orders.algo subscribe"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn viewport_critical_event_jumps_ahead_of_replaceable_burst() {
    let (_rt, url) = broker().await;
    let mut pub_ws = hello(&url).await;
    for i in 0..50u64 {
        pub_ws
            .send(Message::Text(
                json!({
                    "op":"PUBLISH","rid":format!("seed{i}"),"topic":"burst","key":format!("K-{i:03}"),
                    "data":{"seq":i,"status":"WORKING"}
                })
                .to_string(),
            ))
            .await
            .unwrap();
    }
    let mut sub = hello(&url).await;
    sub.send(Message::Text(
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"1","subId":"burst-vp","topic":"burst",
            "orderBy":{"field":"/seq","desc":true},"offset":0,"limit":5,
            "conflationScope":"replaceable_state","conflationMs":250
        })
        .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let text = tokio::time::timeout(Duration::from_secs(15), sub.next())
            .await
            .expect("snapshot")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("VIEWPORT_END") {
            break;
        }
    }
    let burst = tokio::spawn({
        let url = url.clone();
        async move {
            // A publisher is full duplex. Drain receipts while sending so a
            // small TCP receive window cannot deadlock the burst on Windows.
            let (mut tx, mut rx) = hello(&url).await.split();
            let write = async {
                for i in 0..8000u64 {
                    tx.send(Message::Text(
                        json!({
                            "op":"PUBLISH","rid":format!("w{i}"),"topic":"burst","key":"K-TICK",
                            "data":{"seq":i,"status":"WORKING"}
                        })
                        .to_string(),
                    ))
                    .await
                    .expect("send burst");
                }
            };
            let drain = async {
                let mut received = 0;
                while received < 8000 {
                    let msg = rx.next().await.expect("connected").expect("reply");
                    if let Message::Text(t) = msg {
                        let frame: serde_json::Value = serde_json::from_str(&t).unwrap();
                        if frame["op"] == "HEARTBEAT" {
                            continue;
                        }
                        assert_eq!(frame["op"], "ACK", "{frame}");
                        assert_eq!(frame["rid"], format!("w{received}"));
                        received += 1;
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(30), async {
                tokio::join!(write, drain);
            })
            .await
            .expect("burst did not complete");
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let t0 = std::time::Instant::now();
    pub_ws
        .send(Message::Text(
            json!({
                "op":"PUBLISH","rid":"fill","topic":"burst","key":"K-TICK",
                "data":{"seq":99999,"status":"FILLED","critSeq":77}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let fill_at = loop {
        let text = tokio::time::timeout(Duration::from_secs(10), sub.next())
            .await
            .expect("viewport live")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("FILLED") && text.contains("critSeq") {
            break t0.elapsed();
        }
    };
    burst.await.expect("publisher failed");
    assert!(
        fill_at < Duration::from_millis(100),
        "critical viewport update took {fill_at:?} behind replaceable burst"
    );
}

async fn viewport_keys(ws: &mut Ws, request: serde_json::Value) -> Vec<String> {
    ws.send(Message::Text(request.to_string())).await.unwrap();
    let mut keys = Vec::new();
    loop {
        let text = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("viewport frame")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        if v["op"] == "ERROR" {
            panic!("viewport error: {text}");
        }
        if v["op"] == "VIEWPORT_ROWS" {
            keys = v["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["key"].as_str().unwrap().to_string())
                .collect();
        }
        if v["op"] == "VIEWPORT_END" {
            return keys;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn viewport_sort_alias_matches_order_by() {
    let (_rt, url) = broker().await;
    let mut pub_ws = hello(&url).await;
    for (key, sensor) in [("A", "beta"), ("B", "gamma"), ("C", "alpha")] {
        pub_ws
            .send(Message::Text(
                json!({
                    "op":"PUBLISH","rid":format!("p{key}"),"topic":"sensors","key":key,
                    "data":{"sensor":sensor,"status":"ONLINE"}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        loop {
            let text = tokio::time::timeout(Duration::from_secs(10), pub_ws.next())
                .await
                .expect("publish ack")
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            if text.contains("\"op\":\"ACK\"") && text.contains("APPLIED") {
                break;
            }
        }
    }

    let mut by_order = hello(&url).await;
    let order_keys = viewport_keys(
        &mut by_order,
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"vp-order","subId":"by-order","topic":"sensors",
            "where":"/status = 'ONLINE'",
            "orderBy":{"field":"/sensor","direction":"asc"},
            "offset":0,"limit":50
        }),
    )
    .await;
    assert_eq!(order_keys, ["C", "A", "B"]);

    let mut by_sort = hello(&url).await;
    let sort_keys = viewport_keys(
        &mut by_sort,
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"vp-sort","subId":"by-sort","topic":"sensors",
            "where":"/status = 'ONLINE'",
            "sort":[{"field":"/sensor","dir":"asc"}],
            "offset":0,"limit":50
        }),
    )
    .await;
    assert_eq!(sort_keys, ["C", "A", "B"]);

    let mut desc = hello(&url).await;
    let desc_keys = viewport_keys(
        &mut desc,
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"vp-desc","subId":"by-desc","topic":"sensors",
            "where":"/status = 'ONLINE'",
            "sort":[{"field":"/sensor","dir":"desc"}],
            "offset":0,"limit":50
        }),
    )
    .await;
    assert_eq!(desc_keys, ["B", "A", "C"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn viewport_rejects_unknown_keys_and_multi_key_sort() {
    let (_rt, url) = broker().await;
    let mut ws = hello(&url).await;
    ws.send(Message::Text(
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"bad-sort","subId":"multi","topic":"sensors",
            "sort":[{"field":"/sensor","dir":"asc"},{"field":"/key","dir":"asc"}]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let multi = loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        if v["rid"] == "bad-sort" {
            break v;
        }
    };
    assert_eq!(multi["code"], "BAD_SCHEMA");
    assert!(multi["message"].as_str().unwrap().contains("one key"));

    ws.send(Message::Text(
        json!({
            "op":"SUBSCRIBE_VIEWPORT","rid":"bad-key","subId":"unknown","topic":"sensors",
            "order":"sensor"
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let unknown = loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        if v["rid"] == "bad-key" {
            break v;
        }
    };
    assert_eq!(unknown["code"], "BAD_SCHEMA");
    assert!(unknown["message"].as_str().unwrap().contains("order"));
}
