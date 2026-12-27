//! Pipelined strict durable receipts and demand-driven WAL sync (F17).

use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

#[path = "support/node.rs"]
mod node;

use node::Broker;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_strict_runs_emit_durable_acks_in_fifo_order() {
    let dir = TempDir::new().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "background");
    std::env::set_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH", "8");
    std::env::set_var("VOLTS_WAL_STRICT_SYNC_BATCH", "8");
    std::env::set_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US", "200");
    let broker = Broker::start("pipe", 38900, 38901, Some(dir.path()), &[]);
    let (mut ws, _) = connect_async(broker.ws_url()).await.unwrap();
    hello_strict(&mut ws).await;
    for i in 0..3 {
        publish_durable(&mut ws, &format!("r{i}"), &format!("k{i}"), i).await;
    }
    let mut acks = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while acks.len() < 3 && Instant::now() < deadline {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["op"] == "ACK" {
            acks.push(v);
        }
    }
    assert_eq!(acks.len(), 3);
    for (i, ack) in acks.iter().enumerate() {
        assert_eq!(ack["rid"], format!("r{i}"));
        assert_eq!(ack["achieved"].as_str(), Some("DURABLE"), "{ack}");
    }
    broker.stop();
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
    std::env::remove_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH");
    std::env::remove_var("VOLTS_WAL_STRICT_SYNC_BATCH");
    std::env::remove_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_drain_flushes_final_pipelined_strict_ack() {
    let dir = TempDir::new().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "background");
    std::env::set_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH", "8");
    let broker = Broker::start("idle", 38910, 38911, Some(dir.path()), &[]);
    let (mut ws, _) = connect_async(broker.ws_url()).await.unwrap();
    hello_strict(&mut ws).await;
    publish_durable(&mut ws, "last", "k0", 0).await;
    let ack: Value = loop {
        let t = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("timeout")
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == "last" {
            break v;
        }
    };
    assert_eq!(ack["achieved"].as_str(), Some("DURABLE"));
    broker.stop();
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
    std::env::remove_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topic_switch_barrier_drains_pending_before_next_ack() {
    let dir = TempDir::new().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "background");
    std::env::set_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH", "8");
    let broker = Broker::start("barrier", 38920, 38921, Some(dir.path()), &[]);
    let (mut ws, _) = connect_async(broker.ws_url()).await.unwrap();
    hello_strict(&mut ws).await;
    publish_durable(&mut ws, "a", "k0", 0).await;
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"b","topic":"other","key":"z",
            "data":{"region":"EMEA","status":"WORKING"},"receipt":"DURABLE"
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let mut seen = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while seen.len() < 2 && Instant::now() < deadline {
        let t = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["op"] == "ACK" {
            seen.push(v["rid"].as_str().unwrap().to_string());
        }
    }
    assert_eq!(seen, vec!["a", "b"]);
    broker.stop();
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
    std::env::remove_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH");
}

async fn hello_strict(ws: &mut node::Ws) {
    ws.send(Message::Text(
        json!({
            "op":"HELLO","rid":"h","versions":[1],
            "capabilities":["snapshot","progress","strict_receipt"]
        })
        .to_string(),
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

async fn publish_durable(ws: &mut node::Ws, rid: &str, key: &str, i: u64) {
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":rid,"topic":"orders","key":key,
            "data":{"region":"EMEA","status":"WORKING","i":i},"receipt":"DURABLE"
        })
        .to_string(),
    ))
    .await
    .unwrap();
}
