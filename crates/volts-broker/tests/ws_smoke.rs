use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

#[tokio::test]
async fn v03_ws_delivery() {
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
    let ws_state = rt.app_state(ready.clone());
    let admin_state = rt.app_state(ready);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let url = format!("ws://127.0.0.1:{port}/v1/ws");
    let (sub, _) = connect_async(&url).await.unwrap();
    let (mut sub_write, mut sub_read) = sub.split();
    sub_write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"1","versions":[1],"client":"t"}).to_string(),
        ))
        .await
        .unwrap();
    let _ = sub_read.next().await.unwrap().unwrap();

    sub_write
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE",
                "rid":"2",
                "sid":"s1",
                "topic":"orders",
                "mode":"snapshot_live"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    loop {
        let msg = sub_read.next().await.unwrap().unwrap();
        let text = msg.into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }

    let (pub_ws, _) = connect_async(&url).await.unwrap();
    let (mut pub_write, mut pub_read) = pub_ws.split();
    pub_write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"p1","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    let _ = pub_read.next().await.unwrap().unwrap();
    pub_write
        .send(Message::Text(
            json!({
                "op":"PUBLISH",
                "rid":"p2",
                "topic":"orders",
                "key":"K1",
                "data":{"region":"EMEA","status":"WORKING","filled":"1"}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let _ = pub_read.next().await.unwrap().unwrap();

    let mut upserts = 0usize;
    for i in 0..10 {
        pub_write
            .send(Message::Text(
                json!({
                    "op":"PUBLISH",
                    "rid":format!("p{i}"),
                    "topic":"orders",
                    "key":format!("K{i}"),
                    "data":{"region":"EMEA","status":"WORKING","filled":"1"}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        let _ = pub_read.next().await.unwrap().unwrap();
    }
    while upserts < 10 {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), sub_read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = msg.into_text().unwrap();
        if text.contains("UPSERT") {
            upserts += 1;
        }
    }
    assert_eq!(upserts, 10);
}
