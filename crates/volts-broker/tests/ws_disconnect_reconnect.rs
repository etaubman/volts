use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

async fn broker_pair() -> (Arc<BrokerRuntime>, u16) {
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
    let admin_state = rt.app_state(ready, None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    (rt, port)
}

async fn hello(
    ws_url: &str,
) -> (
    futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
) {
    let (ws, _) = connect_async(ws_url).await.unwrap();
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"1","versions":[1],"client":"t"}).to_string(),
        ))
        .await
        .unwrap();
    let _ = read.next().await.unwrap().unwrap();
    (write, read)
}

async fn subscribe_until_snapshot_end(
    write: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    read: &mut futures_util::stream::SplitStream<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
    sid: &str,
) {
    write
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE",
                "rid":"2",
                "sid": sid,
                "topic":"orders",
                "mode":"snapshot_live"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    loop {
        let msg = read.next().await.unwrap().unwrap();
        let text = msg.into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
        assert!(
            !text.contains("duplicate sid"),
            "subscribe rejected: {text}"
        );
    }
}

#[tokio::test]
async fn ws_disconnect_frees_console_sid_for_resubscribe() {
    let (_rt, port) = broker_pair().await;
    let url = format!("ws://127.0.0.1:{port}/v1/ws");

    {
        let (mut write, mut read) = hello(&url).await;
        subscribe_until_snapshot_end(&mut write, &mut read, "console").await;
        let _ = write.close().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let (mut write, mut read) = hello(&url).await;
    subscribe_until_snapshot_end(&mut write, &mut read, "console").await;
}

#[tokio::test]
async fn upsert_forwards_full_trade_payload_to_subscriber() {
    let (_rt, port) = broker_pair().await;
    let url = format!("ws://127.0.0.1:{port}/v1/ws");

    let (mut sub_write, mut sub_read) = hello(&url).await;
    subscribe_until_snapshot_end(&mut sub_write, &mut sub_read, "sub-payload").await;

    let (mut pub_write, mut pub_read) = hello(&url).await;
    pub_write
        .send(Message::Text(
            json!({
                "op":"PUBLISH",
                "rid":"p2",
                "topic":"orders",
                "key":"T-1",
                "data":{
                    "region":"EMEA",
                    "status":"WORKING",
                    "symbol":"AAPL",
                    "price":"15025",
                    "qty":"100",
                    "desk":"desk-alpha",
                    "venue":"XNAS",
                    "side":"B"
                }
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let _ = pub_read.next().await.unwrap().unwrap();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut got = false;
    while tokio::time::Instant::now() < deadline {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(2), sub_read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = msg.into_text().unwrap();
        if !text.contains("\"op\":\"UPSERT\"") {
            continue;
        }
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        let data = v.get("data").expect("data");
        assert_eq!(data.get("symbol").and_then(|x| x.as_str()), Some("AAPL"));
        assert_eq!(data.get("price").and_then(|x| x.as_str()), Some("15025"));
        assert_eq!(data.get("qty").and_then(|x| x.as_str()), Some("100"));
        assert_eq!(
            data.get("desk").and_then(|x| x.as_str()),
            Some("desk-alpha")
        );
        got = true;
        break;
    }
    assert!(got, "expected UPSERT with full trade payload on subscriber");
}
