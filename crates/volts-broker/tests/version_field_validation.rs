//! Wire rejects blank or malformed `expectedVersion` / `baseVersion` with `BAD_SCHEMA`.

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[path = "support/node.rs"]
mod node;

use node::{Broker, Ws};

async fn hello(ws: &mut Ws) {
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
    ))
    .await
    .unwrap();
    loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == "h" {
            break;
        }
    }
}

async fn one_reply(ws: &mut Ws, rid: &str) -> Value {
    loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == rid {
            return v;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_without_expected_version_is_allowed() {
    let broker = Broker::start("broker", 38750, 38850, None, &[]);
    let (mut ws, _) = connect_async(&broker.ws_url()).await.unwrap();
    hello(&mut ws).await;
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"ok","topic":"orders","key":"K",
            "data":{"region":"EMEA","status":"WORKING"}
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let ack = one_reply(&mut ws, "ok").await;
    assert_eq!(ack["op"], "ACK");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_expected_version_validation() {
    let broker = Broker::start("broker", 38751, 38851, None, &[]);
    let (mut ws, _) = connect_async(&broker.ws_url()).await.unwrap();
    hello(&mut ws).await;
    for (rid, expected) in [
        ("blank", ""),
        ("spaces", "   "),
        ("bad", "nope"),
        ("neg", "-1"),
    ] {
        ws.send(Message::Text(
            json!({
                "op":"PUBLISH","rid":rid,"topic":"orders","key":"K",
                "expectedVersion": expected,
                "data":{"region":"EMEA","status":"WORKING"}
            })
            .to_string(),
        ))
        .await
        .unwrap();
        let err = one_reply(&mut ws, rid).await;
        assert_eq!(err["op"], "ERROR", "{rid}");
        assert_eq!(err["code"], "BAD_SCHEMA", "{rid}");
    }
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"good","topic":"orders","key":"K2",
            "expectedVersion":"0",
            "data":{"region":"EMEA","status":"WORKING"}
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let ack = one_reply(&mut ws, "good").await;
    assert_eq!(ack["op"], "ACK");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patch_base_and_expected_version_validation() {
    let broker = Broker::start("broker", 38752, 38852, None, &[]);
    let (mut ws, _) = connect_async(&broker.ws_url()).await.unwrap();
    hello(&mut ws).await;
    ws.send(Message::Text(
        json!({
            "op":"PATCH","rid":"base-blank","topic":"orders","key":"K",
            "baseVersion":"","ops":[{"kind":"SET","field":"/filled","value":"1"}]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let err = one_reply(&mut ws, "base-blank").await;
    assert_eq!(err["code"], "BAD_SCHEMA");

    ws.send(Message::Text(
        json!({
            "op":"PATCH","rid":"exp-bad","topic":"orders","key":"K",
            "baseVersion":"1","expectedVersion":"nope",
            "ops":[{"kind":"SET","field":"/filled","value":"1"}]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let err = one_reply(&mut ws, "exp-bad").await;
    assert_eq!(err["code"], "BAD_SCHEMA");

    ws.send(Message::Text(
        json!({
            "op":"PATCH","rid":"ok","topic":"orders","key":"K3",
            "baseVersion":"0",
            "ops":[{"kind":"SET","field":"/filled","value":"1"}]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let reply = one_reply(&mut ws, "ok").await;
    assert!(reply["op"] == "ACK" || reply["op"] == "ERROR");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patch_rejects_undecodable_ops_instead_of_applying_the_rest() {
    let broker = Broker::start("broker", 38753, 38853, None, &[]);
    let (mut ws, _) = connect_async(&broker.ws_url()).await.unwrap();
    hello(&mut ws).await;
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"seed","topic":"orders","key":"P-1048",
            "data":{"filled":54000}
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let seed = one_reply(&mut ws, "seed").await;
    assert_eq!(seed["level"], "APPLIED");

    ws.send(Message::Text(
        json!({
            "op":"PATCH","rid":"mixed","topic":"orders","key":"P-1048",
            "baseVersion":"1",
            "ops":[
                {"kind":"INCREMENT","field":"/filled","delta":6000},
                {"kind":"NOT_A_PATCH","field":"/filled"}
            ]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let err = one_reply(&mut ws, "mixed").await;
    assert_eq!(err["code"], "BAD_SCHEMA");

    ws.send(Message::Text(
        json!({
            "op":"SUBSCRIBE","rid":"s","sid":"check","topic":"orders",
            "mode":"snapshot_live","where":"/key = 'P-1048'"
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let mut filled = None;
    loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["op"] == "ROWS" {
            filled = v["rows"][0]["data"]["filled"].as_str().map(str::to_string);
        }
        if v["op"] == "SNAPSHOT_END" {
            break;
        }
    }
    assert_eq!(filled.as_deref(), Some("54000"));
}
