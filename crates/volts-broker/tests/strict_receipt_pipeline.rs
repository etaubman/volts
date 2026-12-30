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
    // Start just after a heartbeat. A later heartbeat must not be necessary
    // to make a completed receipt visible on an otherwise idle socket.
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&t).unwrap();
            if v["op"] == "HEARTBEAT" {
                break;
            }
        }
    })
    .await
    .expect("initial heartbeat");
    publish_durable(&mut ws, "last", "k0", 0).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let ack: Value = loop {
        let t = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("the final strict ACK must not wait for another heartbeat")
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
async fn four_publishers_pipelined_strict_durable_depth_8_and_32() {
    for (depth, base_port) in [(8usize, 38930u16), (32, 38940)] {
        run_four_publisher_pipelined_strict(depth, base_port).await;
    }
}

async fn run_four_publisher_pipelined_strict(pipeline_depth: usize, base_port: u16) {
    const PUBLISHERS: usize = 4;
    const PER_PUBLISHER: usize = 256;
    let total = PUBLISHERS * PER_PUBLISHER;

    let dir = tempfile::TempDir::new().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "background");
    std::env::set_var(
        "VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH",
        pipeline_depth.to_string(),
    );
    std::env::set_var("VOLTS_WAL_STRICT_SYNC_BATCH", "8");
    std::env::set_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US", "200");

    let broker = Broker::start(
        &format!("mp{pipeline_depth}"),
        base_port,
        base_port + 1,
        Some(dir.path()),
        &[],
    );

    let ws_url = broker.ws_url();
    let mut tasks = tokio::task::JoinSet::new();
    for p in 0..PUBLISHERS {
        let url = ws_url.clone();
        tasks.spawn(async move {
            pipelined_publisher_strict(url, p, pipeline_depth, PER_PUBLISHER).await
        });
    }
    let mut acks_by_pub: Vec<Vec<String>> = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        acks_by_pub.push(joined.expect("publisher task panicked"));
    }
    acks_by_pub.sort_by_key(|acks| acks.first().cloned().unwrap_or_default());

    let durable: usize = acks_by_pub.iter().map(|v| v.len()).sum();
    assert_eq!(
        durable, total,
        "missing ACKs at pipeline depth {pipeline_depth}"
    );
    for (p, acks) in acks_by_pub.iter().enumerate() {
        assert_eq!(acks.len(), PER_PUBLISHER, "publisher {p}");
        for (seq, rid) in acks.iter().enumerate() {
            assert_eq!(rid, &format!("p{p}_{seq:04}"));
        }
    }

    broker.stop();
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
    std::env::remove_var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH");
    std::env::remove_var("VOLTS_WAL_STRICT_SYNC_BATCH");
    std::env::remove_var("VOLTS_WAL_STRICT_SYNC_MAX_WAIT_US");
}

async fn pipelined_publisher_strict(
    ws_url: String,
    publisher: usize,
    pipeline_depth: usize,
    count: usize,
) -> Vec<String> {
    let (mut ws, _) = connect_async(ws_url).await.unwrap();
    hello_strict_publisher(&mut ws, publisher).await;
    let mut acks = Vec::with_capacity(count);
    let mut in_flight = 0usize;
    for seq in 0..count {
        while in_flight >= pipeline_depth {
            recv_durable_ack(&mut ws, publisher, pipeline_depth, &mut acks).await;
            in_flight -= 1;
        }
        let rid = format!("p{publisher}_{seq:04}");
        publish_durable_rid(&mut ws, &rid, &format!("k{publisher}_{seq:04}"), seq as u64).await;
        in_flight += 1;
    }
    while in_flight > 0 {
        recv_durable_ack(&mut ws, publisher, pipeline_depth, &mut acks).await;
        in_flight -= 1;
    }
    acks
}

async fn recv_durable_ack(
    ws: &mut node::Ws,
    publisher: usize,
    pipeline_depth: usize,
    acks: &mut Vec<String>,
) {
    let v: Value = loop {
        let msg = tokio::time::timeout(Duration::from_secs(60), ws.next())
            .await
            .unwrap_or_else(|_| {
                panic!("timeout on publisher {publisher} at depth {pipeline_depth}")
            })
            .unwrap_or_else(|| {
                panic!("connection dropped on publisher {publisher} at depth {pipeline_depth}")
            })
            .unwrap();
        let v: Value = serde_json::from_str(&msg.into_text().unwrap()).unwrap();
        if v["op"] == "HEARTBEAT" {
            continue;
        }
        break v;
    };
    assert_eq!(v["op"], "ACK", "expected ACK, got {v}");
    assert_eq!(
        v["achieved"].as_str(),
        Some("DURABLE"),
        "ACK {} at depth {pipeline_depth}",
        v["rid"]
    );
    let rid = v["rid"].as_str().unwrap().to_string();
    assert!(
        rid.starts_with(&format!("p{publisher}_")),
        "publisher {publisher} got foreign rid {rid}"
    );
    acks.push(rid);
}

async fn hello_strict_publisher(ws: &mut node::Ws, publisher: usize) {
    ws.send(Message::Text(
        json!({
            "op":"HELLO","rid":format!("h{publisher}"),
            "versions":[1],
            "capabilities":["snapshot","progress","strict_receipt"]
        })
        .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == format!("h{publisher}") {
            break;
        }
    }
}

async fn publish_durable_rid(ws: &mut node::Ws, rid: &str, key: &str, i: u64) {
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
    publish_durable_rid(ws, rid, key, i).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_batch_schema_error_cannot_overtake_durable_acks() {
    let dir = TempDir::new().unwrap();
    let broker = Broker::start("strict-fifo", 38950, 38951, Some(dir.path()), &[]);
    let (mut ws, _) = connect_async(broker.ws_url()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), hello_strict(&mut ws))
        .await
        .expect("strict handshake");

    // One WebSocket frame forces both barriers in the same inbound turn.
    // The middle entry omits the mandatory receipt. It must consume no offset.
    let batch = json!({
        "op":"BATCH", "rid":"batch",
        "entries":[
            {"op":"PUBLISH","rid":"first","topic":"orders","key":"a",
             "data":{"i":1},"receipt":"DURABLE"},
            {"op":"PUBLISH","rid":"bad","topic":"orders","key":"b","data":{"i":2}},
            {"op":"PUBLISH","rid":"last","topic":"orders","key":"c",
             "data":{"i":3},"receipt":"DURABLE"}
        ]
    });
    node::send(&mut ws, &batch).await;
    // Read in wire order. Filtering by rid would hide an overtaking reply.
    let durable = |ack: Value, rid: &str, offset: &str| {
        assert_eq!(ack["rid"], rid, "{ack}");
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["achieved"], "DURABLE", "{ack}");
        assert_eq!(ack["offset"], offset, "{ack}");
    };
    durable(node::next(&mut ws).await.unwrap(), "first", "1");
    let error = node::next(&mut ws).await.unwrap();
    assert_eq!(error["rid"], "bad", "{error}");
    assert_eq!(error["op"], "ERROR", "{error}");
    assert_eq!(error["code"], "BAD_SCHEMA", "{error}");
    assert_eq!(error["retryable"], false, "{error}");
    durable(node::next(&mut ws).await.unwrap(), "last", "2");
    let fence = node::next(&mut ws).await.unwrap();
    assert_eq!(fence["rid"], "batch", "{fence}");
    assert_eq!(fence["op"], "ACK", "{fence}");
    assert_eq!(fence["level"], "RECEIVED", "{fence}");
    assert_eq!(broker.committed("orders"), 2);
    drop(ws);
    broker.stop();
}
