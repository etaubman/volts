//! Integration smoke for D3 ready-prefix batching on the live session writer path.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

async fn broker() -> String {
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
    tokio::time::sleep(Duration::from_millis(150)).await;
    format!("ws://127.0.0.1:{port}/v1/ws")
}

#[tokio::test]
async fn burst_publish_reaches_subscriber_with_ready_prefix_batching_enabled() {
    std::env::set_var("VOLTS_WS_READY_PREFIX_BATCH", "1");
    std::env::set_var("VOLTS_WS_READY_PREFIX_MAX_FRAMES", "32");
    std::env::set_var("VOLTS_WS_READY_PREFIX_MAX_BYTES", "262144");

    let url = broker().await;
    let (sub, _) = connect_async(&url).await.unwrap();
    let (mut sub_write, mut sub_read) = sub.split();
    sub_write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h","versions":[1],"client":"ready-prefix-it"}).to_string(),
        ))
        .await
        .unwrap();
    let _ = sub_read.next().await.unwrap().unwrap();
    sub_write
        .send(Message::Text(
            json!({"op":"SUBSCRIBE","rid":"s","sid":"s1","topic":"orders","mode":"snapshot_live"})
                .to_string(),
        ))
        .await
        .unwrap();
    loop {
        let text = sub_read.next().await.unwrap().unwrap().into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }

    let (pub_ws, _) = connect_async(&url).await.unwrap();
    let (mut pub_write, mut pub_read) = pub_ws.split();
    pub_write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"ph","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    let _ = pub_read.next().await.unwrap().unwrap();

    const N: usize = 24;
    for i in 0..N {
        pub_write
            .send(Message::Text(
                json!({"op":"PUBLISH","rid":format!("p{i}"),"topic":"orders","key":format!("k{i}"),
                    "data":{"seq":i}})
                .to_string(),
            ))
            .await
            .unwrap();
        let _ = pub_read.next().await.unwrap().unwrap();
    }

    let mut upserts = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while upserts < N && tokio::time::Instant::now() < deadline {
        let text = tokio::time::timeout(Duration::from_secs(2), sub_read.next())
            .await
            .expect("subscriber read")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if text.contains("UPSERT") {
            upserts += 1;
        }
    }
    assert_eq!(upserts, N, "expected every UPSERT delivery");

    std::env::remove_var("VOLTS_WS_READY_PREFIX_BATCH");
    std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_FRAMES");
    std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_BYTES");
}
