use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use connect_volts_io::{Reader, ReaderSession, StrictSession, WriteIdentity};
use serde_json::json;

fn broker_bin() -> PathBuf {
    if let Some(path) = std::env::var_os("CONNECT_BROKER_BIN") {
        return PathBuf::from(path);
    }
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
    assert!(
        broker.is_file(),
        "required broker missing: {}",
        broker.display()
    );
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
    eprintln!("strict handshake, durable publish offset={offset}");
    let _ = child.kill();
    let _ = child.wait();
}

#[tokio::test]
async fn live_snapshot_cut_and_live_upsert() {
    let broker = broker_bin();
    assert!(
        broker.is_file(),
        "required broker missing: {}",
        broker.display()
    );
    let ws_port = free_port();
    let admin_port = free_port();
    let data = std::env::temp_dir().join(format!("connect-f04-{}", std::process::id()));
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
    let mut writer = None;
    for _ in 0..50 {
        match StrictSession::connect(&url).await {
            Ok(connected) => {
                writer = Some(connected);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    let mut writer = writer.expect("strict session");
    writer
        .publish_durable(&WriteIdentity {
            producer_id: "connect-f04".into(),
            producer_seq: 1,
            topic: "connect.f04".into(),
            key: "order-1".into(),
            body: json!({"status": "WORKING", "qty": 10}),
        })
        .await
        .expect("seed row");

    let mut reader_session = ReaderSession::connect(&url).await.expect("reader session");
    reader_session
        .subscribe_snapshot("sub-1", "f04-book", "connect.f04")
        .await
        .expect("subscribe");
    let mut reader = Reader::new("f04-book");
    reader.grant_credits(32);
    if let Some(generation) = reader_session.generation() {
        reader.expect_generation(generation);
    }
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), reader_session.next_frame())
            .await
            .expect("broker frame timeout")
            .expect("frame");
        let op = frame
            .get("op")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if op == "WELCOME" {
            continue;
        }
        reader.apply(&frame).expect("apply snapshot frame");
        if op == "SNAPSHOT_END" {
            break;
        }
    }
    assert_eq!(reader.visible().len(), 1);
    assert!(reader.visible().contains_key("order-1"));
    let cut = reader.progress().applied_offset.expect("cut");
    reader.confirm_sink(cut).unwrap();

    writer
        .publish_durable(&WriteIdentity {
            producer_id: "connect-f04".into(),
            producer_seq: 2,
            topic: "connect.f04".into(),
            key: "order-1".into(),
            body: json!({"status": "FILLED", "qty": 10}),
        })
        .await
        .expect("update row");
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), reader_session.next_frame())
            .await
            .expect("broker frame timeout")
            .expect("live frame");
        if frame.get("op").and_then(|value| value.as_str()) == Some("UPSERT") {
            reader.apply(&frame).expect("apply upsert");
            break;
        }
    }
    assert_eq!(reader.visible()["order-1"].data["status"], "FILLED");
    eprintln!("writer and reader handshakes, snapshot cut={cut}, live order-1 FILLED");
    let _ = child.kill();
    let _ = child.wait();
}
