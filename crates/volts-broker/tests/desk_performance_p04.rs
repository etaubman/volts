//! P04 independent-topic volatile staging with serial dispatch.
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

async fn start() -> (Arc<BrokerRuntime>, String, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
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
        async move { rt.run_ws(state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready, None);
        async move { rt.run_admin(state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"), port + 1)
}

async fn hello(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({
            "op":"HELLO","rid":"h","versions":[1],"client":"p04",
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
            assert_eq!(v["extensions"]["dx_multi_topic_publish_v1"]["version"], 1);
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
async fn aliases_share_one_canonical_owner_lane() {
    let (_rt, url, _) = start().await;
    let mut ws = hello(&url).await;
    send(&mut ws, independent("e1", "events", "k", 1)).await;
    send(&mut ws, independent("o1", "orders", "k", 2)).await;
    send(
        &mut ws,
        json!({"op":"PUBLISH","rid":"d1","topic":"","key":"k","data":{"qty":3},"independentTopics":true}),
    )
    .await;
    let replies = recv_ops(&mut ws, 3).await;
    assert_eq!(replies[0]["rid"], "e1");
    assert_eq!(replies[1]["rid"], "o1");
    assert_eq!(replies[2]["rid"], "d1");
    assert_eq!(replies[0]["offset"], "1");
    assert_eq!(replies[1]["offset"], "2");
    assert_eq!(replies[2]["offset"], "3");
}

#[tokio::test]
async fn arrival_trace_keeps_response_order_and_get_barrier() {
    let (_rt, url, _) = start().await;
    let mut ws = hello(&url).await;
    send(&mut ws, independent("a1", "bookA", "x", 1)).await;
    send(&mut ws, independent("b1", "bookB", "y", 1)).await;
    send(&mut ws, independent("a2", "bookA", "x", 2)).await;
    send(
        &mut ws,
        json!({"op":"PUBLISH","rid":"bad","topic":"bookB","key":"y","independentTopics":true}),
    )
    .await;
    send(
        &mut ws,
        json!({"op":"GET","rid":"g","topic":"bookA","key":"x"}),
    )
    .await;
    let prefix = recv_ops(&mut ws, 5).await;
    let rids: Vec<_> = prefix
        .iter()
        .map(|v| v["rid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(rids, ["a1", "b1", "a2", "bad", "g"]);
    assert_eq!(prefix[0]["offset"], "1");
    assert_eq!(prefix[2]["offset"], "2");
    assert_eq!(prefix[3]["op"], "ERROR");
    assert_eq!(prefix[4]["found"], true, "{:?}", prefix[4]);
    assert_eq!(prefix[4]["row"]["version"], "2");
    send(&mut ws, independent("b2", "bookB", "y", 2)).await;
    let last = recv_ops(&mut ws, 1).await;
    assert_eq!(last[0]["rid"], "b2");
    assert_eq!(last[0]["offset"], "2");
}

async fn diagnostics(admin_port: u16) -> Value {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", admin_port))
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(
            format!(
                "GET /admin/v1/diagnostics HTTP/1.1\r\nHost: 127.0.0.1:{admin_port}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    let json = text.split("\r\n\r\n").nth(1).unwrap();
    serde_json::from_str(json).unwrap()
}

#[tokio::test]
async fn forty_topic_groups_consolidate_only_when_ready_input_repeats() {
    let (_rt, url, admin) = start().await;
    let mut ws = hello(&url).await;
    for i in 0..32 {
        send(
            &mut ws,
            independent(&format!("s{i}"), &format!("t{}", i % 40), "k", i as i64),
        )
        .await;
    }
    let _ = recv_ops(&mut ws, 32).await;
    let after_32 = diagnostics(admin).await;
    let gather_32 = &after_32["deskPerformance"]["publishGather"];
    assert_eq!(gather_32["readyItems"], 32, "{gather_32}");
    assert_eq!(gather_32["ownerRuns"], 32, "{gather_32}");
    assert_eq!(gather_32["sameTopicRepeats"], 0, "{gather_32}");

    let (_rt, url, admin) = start().await;
    let mut ws = hello(&url).await;
    // Buffer adjacent repeats in one write. The 2 ms read budget may
    // expire before 40 unrelated requests are parsed on a loaded host.
    // ready_runs_count_only_the_current_turn checks the full round robin.
    for i in 0..128 {
        let req = independent(
            &format!("b{i}"),
            &format!("t{}", (i / 2) % 40),
            "k",
            i as i64,
        );
        ws.feed(Message::Text(req.to_string())).await.unwrap();
    }
    ws.flush().await.unwrap();
    let _ = recv_ops(&mut ws, 128).await;
    let after_128 = diagnostics(admin).await;
    let gather_128 = &after_128["deskPerformance"]["publishGather"];
    assert_eq!(gather_128["readyItems"], 128, "{gather_128}");
    assert_eq!(
        gather_128["ownerRuns"].as_u64().unwrap()
            + gather_128["sameTopicRepeats"].as_u64().unwrap(),
        128,
        "{gather_128}"
    );
    assert!(
        gather_128["sameTopicRepeats"].as_u64().unwrap() > 0,
        "{gather_128}"
    );
    assert!(
        gather_128["ownerRuns"].as_u64().unwrap() < 128,
        "{gather_128}"
    );
}

#[tokio::test]
async fn one_frame_then_silence_and_topic_cap_stay_bounded() {
    let (_rt, url, _) = start().await;
    let mut ws = hello(&url).await;
    send(&mut ws, independent("one", "solo", "k", 1)).await;
    let first = recv_ops(&mut ws, 1).await;
    assert_eq!(first[0]["op"], "ACK", "{:?}", first[0]);

    for i in 0..65 {
        send(
            &mut ws,
            independent(&format!("c{i}"), &format!("cap{i}"), "k", 1),
        )
        .await;
    }
    let replies = recv_ops(&mut ws, 65).await;
    assert_eq!(replies.len(), 65);
    assert!(replies
        .iter()
        .all(|r| r["op"] == "ACK" || r["op"] == "ERROR"));

    let pad = "x".repeat(8_192);
    send(
        &mut ws,
        json!({
            "op":"PUBLISH","rid":"big","topic":"solo","key":"wide",
            "data":{"qty":1,"pad": pad},"independentTopics": true
        }),
    )
    .await;
    let big = recv_ops(&mut ws, 1).await;
    assert_eq!(big[0]["op"], "ACK", "{:?}", big[0]);
}
