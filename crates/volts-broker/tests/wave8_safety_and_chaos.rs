//! Wave 8 integration: adversarial publish rejection, chaos injector bounds, admin safety telemetry.

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_agent::{apply_catch_up_frames, wave6, SowCatchUpState};
use volts_broker::{chaos_inject::ChaosInjector, BrokerConfig, BrokerRuntime};

async fn http_get_admin(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf)
        .split("\r\n\r\n")
        .nth(1)
        .unwrap_or("")
        .to_string()
}

async fn broker_with_admin() -> (Arc<BrokerRuntime>, u16, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(true));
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
    let admin_addr: std::net::SocketAddr = format!("127.0.0.1:{}", port + 1).parse().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(admin_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    (rt, port, port + 1)
}

#[tokio::test]
async fn adversarial_agent_publish_rejected_on_ws() {
    let (_rt, ws_port, _) = broker_with_admin().await;
    let (ws, _) = connect_async(format!("ws://127.0.0.1:{ws_port}/v1/ws"))
        .await
        .unwrap();
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h1","versions":[1],"client":"wave8"}).to_string(),
        ))
        .await
        .unwrap();
    let _ = read.next().await.unwrap().unwrap();
    write
        .send(Message::Text(
            json!({
                "op":"PUBLISH",
                "rid":"p1",
                "topic":"td.control",
                "key":"agent:evil:1",
                "data":{"agentId":"bad","correlationId":"c1","payload":{}}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut err = None;
    while std::time::Instant::now() < deadline {
        let Some(Ok(Message::Text(t))) = read.next().await else {
            break;
        };
        let v: serde_json::Value = serde_json::from_str(&t).unwrap();
        if v.get("rid") == Some(&json!("p1")) {
            err = Some(v);
            break;
        }
    }
    let err = err.expect("response for rid p1");
    assert_eq!(err["op"], "ERROR");
    assert_eq!(err["code"], "ADVERSARIAL_BLOCKED");
}

#[tokio::test]
async fn admin_safety_endpoint_exposes_telemetry() {
    let (rt, _, admin_port) = broker_with_admin().await;
    let _ = rt
        .safety
        .check_agent_publish(
            wave6::COPILOT_QUERY,
            "k",
            r#"{"query":"admin/v1/generation/bump","agentId":"a","correlationId":"c"}"#,
            Some("a"),
            Some("c"),
        )
        .unwrap();
    let body = http_get_admin(admin_port, "/admin/v1/safety").await;
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["wave"], "wave8");
    assert!(v["counters"]["adversarialBlocked"].as_u64().unwrap() >= 1);
}

#[test]
fn chaos_injector_suite_zero_panic() {
    let inj = ChaosInjector::new(128);
    for evt in ChaosInjector::plan_suite("agent.safety.telemetry") {
        let _ = inj.perturb_frame_sequence(&[1, 2, 3], evt.kind);
    }
    let mut st = SowCatchUpState::default();
    let rows = vec![volts_agent::SowRow {
        key: "k".into(),
        version: 1,
        payload: json!({}),
    }];
    let frames = volts_agent::build_snapshot_stream(wave6::COPILOT_RESPONSE, &rows, 1, 0);
    apply_catch_up_frames(&mut st, &frames).unwrap();
}
