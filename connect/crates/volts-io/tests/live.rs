use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use connect_volts_io::{StrictSession, WriteIdentity};
use serde_json::json;

fn broker_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../target/release/volts-broker")
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[tokio::test]
async fn live_strict_publish_requires_durable_floor() {
    let broker = broker_bin();
    if !broker.exists() {
        eprintln!("skip: release broker missing");
        return;
    }
    let ws_port = free_port();
    let admin_port = free_port();
    let data = std::env::temp_dir().join(format!("connect-f03-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&data);
    let mut child = Command::new(&broker)
        .args([
            "--ws-bind",
            &format!("127.0.0.1:{ws_port}"),
            "--admin-bind",
            &format!("127.0.0.1:{admin_port}"),
            "--data-dir",
            data.to_str().unwrap(),
        ])
        .env("VOLTS_WAL_SYNC_MODE", "inline")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("ws://127.0.0.1:{ws_port}/v1/ws");
    let mut session = None;
    for _ in 0..50 {
        match StrictSession::connect(&url).await {
            Ok(connected) => {
                session = Some(connected);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let mut session = session.expect("strict session");
    let offset = session
        .publish_durable(&WriteIdentity {
            producer_id: "connect-f03".into(),
            producer_seq: 1,
            topic: "connect.f03".into(),
            key: "order-1".into(),
            body: json!({"qty": 10}),
        })
        .await
        .expect("durable write");
    assert_eq!(offset, 1);
    let _ = child.kill();
    let _ = child.wait();
}
