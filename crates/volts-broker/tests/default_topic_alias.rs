//! Default topic name and the one-release `orders` alias.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DEFAULT_TOPIC, DEPRECATED_TOPIC};

async fn start() -> (Arc<BrokerRuntime>, String, std::net::SocketAddr) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    drop(ws_listener);
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    drop(admin_listener);

    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{ws_port}").parse().unwrap(),
        admin_bind: admin_addr,
        ..Default::default()
    };
    assert_eq!(config.topic_name, DEFAULT_TOPIC);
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
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(admin_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    (rt, format!("ws://127.0.0.1:{ws_port}/v1/ws"), admin_addr)
}

async fn hello(
    url: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"alias-test"}).to_string(),
    ))
    .await
    .unwrap();
    let welcome = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert!(welcome.contains("WELCOME"), "{welcome}");
    ws
}

async fn request(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    frame: Value,
) -> Value {
    ws.send(Message::Text(frame.to_string())).await.unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["rid"] == frame["rid"] || value["op"] == "ERROR" {
            return value;
        }
    }
}

async fn admin_json(addr: std::net::SocketAddr, path: &str) -> Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect(path);
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("0");
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    assert_eq!(status, "200", "{text}");
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn default_topic_is_events_and_orders_is_an_alias() {
    let (_rt, url, admin) = start().await;
    let topics = admin_json(admin, "/admin/v1/topics").await;
    assert_eq!(topics["default"], DEFAULT_TOPIC);
    assert!(
        topics["topics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|name| name == DEFAULT_TOPIC),
        "{topics}"
    );

    let mut writer = hello(&url).await;
    let ack = request(
        &mut writer,
        json!({"op":"PUBLISH","rid":"p1","topic": DEFAULT_TOPIC,"key":"A","data":{"state":"READY"}}),
    )
    .await;
    assert_eq!(ack["op"], "ACK", "{ack}");

    let mut reader = hello(&url).await;
    let via_alias = request(
        &mut reader,
        json!({"op":"SUBSCRIBE","rid":"s1","sid":"alias","topic": DEPRECATED_TOPIC,"mode":"snapshot_live"}),
    )
    .await;
    assert_eq!(via_alias["op"], "ACCEPTED", "{via_alias}");

    let sow = admin_json(admin, &format!("/admin/v1/sow?topic={DEPRECATED_TOPIC}")).await;
    assert_eq!(sow["rowCount"], 1, "{sow}");

    let default_sow = admin_json(admin, "/admin/v1/sow").await;
    assert_eq!(default_sow["rowCount"], 1, "{default_sow}");

    let mut alias_writer = hello(&url).await;
    let alias_ack = request(
        &mut alias_writer,
        json!({"op":"PUBLISH","rid":"p2","topic": DEPRECATED_TOPIC,"key":"B","data":{"state":"READY"}}),
    )
    .await;
    assert_eq!(alias_ack["op"], "ACK", "{alias_ack}");

    let after = admin_json(admin, &format!("/admin/v1/sow?topic={DEFAULT_TOPIC}")).await;
    assert_eq!(after["rowCount"], 2, "{after}");
}

#[tokio::test]
async fn omitted_topic_uses_the_events_default() {
    let (_rt, url, admin) = start().await;
    let mut writer = hello(&url).await;
    let ack = request(
        &mut writer,
        json!({"op":"PUBLISH","rid":"p1","topic":"","key":"A","data":{"state":"READY"}}),
    )
    .await;
    assert_eq!(ack["op"], "ACK", "{ack}");
    let sow = admin_json(admin, "/admin/v1/sow").await;
    assert_eq!(sow["topic"], DEFAULT_TOPIC, "{sow}");
    assert_eq!(sow["rowCount"], 1, "{sow}");
}
