//! Receipt levels on publish ACKs and effective WAL diagnostics (V03).

use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

static WAL_SYNC_ENV: Mutex<()> = Mutex::new(());

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{wal_lane::WalSyncMode, BrokerConfig, BrokerRuntime};

async fn start(data_dir: &Path, env: &[(&str, &str)]) -> String {
    {
        let _env = WAL_SYNC_ENV.lock().unwrap();
        std::env::remove_var("VOLTS_WAL_SYNC_MODE");
        for (k, v) in env {
            std::env::set_var(k, v);
        }
        let diag = volts_broker::startup_diag::collect_startup_diagnostics(true);
        assert_eq!(
            diag.wal_sync_mode,
            WalSyncMode::BackgroundDeferred.as_diag_str()
        );
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: "127.0.0.1:0".parse().unwrap(),
        data_dir: Some(data_dir.to_path_buf()),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    tokio::spawn(async move { rt.run_ws(state).await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    format!("ws://127.0.0.1:{port}/v1/ws")
}

async fn hello_publish(url: &str) -> serde_json::Value {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"receipt-test"}).to_string(),
    ))
    .await
    .unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        if v["rid"] == "h" {
            break;
        }
    }
    ws.send(Message::Text(
        json!({"op":"PUBLISH","rid":"p","topic":"orders","key":"K",
            "data":{"region":"EMEA","status":"WORKING"}})
        .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        if v["rid"] == "p" {
            return v;
        }
    }
}

#[tokio::test]
async fn durable_publish_ack_carries_achieved_at_least_written() {
    let dir = tempfile::tempdir().unwrap();
    let url = start(dir.path(), &[("VOLTS_WAL_SYNC_MODE", "background")]).await;
    let ack = hello_publish(&url).await;
    assert_eq!(ack["op"], "ACK");
    let achieved = ack["achieved"].as_str().unwrap_or("");
    assert!(
        matches!(achieved, "WRITTEN" | "DURABLE" | "APPLIED"),
        "unexpected achieved {achieved}"
    );
}

#[tokio::test]
async fn inline_wal_mode_requires_data_dir_at_startup() {
    let _env = WAL_SYNC_ENV.lock().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "inline");
    let err = volts_broker::wal_lane::effective_for_data_dir(false).unwrap_err();
    assert!(err.contains("data-dir"));
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
}
