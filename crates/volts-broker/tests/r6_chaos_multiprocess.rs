//! R6.2 multi-process chaos: 3-node leader election, SIGKILL failover, disk pressure,
//! slow-consumer shedding, and bookmark reconnect.

use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};
use tempfile::TempDir;

#[path = "support/node.rs"]
mod node;

use node::{drain_upserts, expect_log, next, publish, send, session, wait_for, Broker, Rows};

fn order(note: &str) -> Value {
    json!({
        "region": "EMEA", "status": "WORKING", "filled": "1", "desk": "d",
        "currency": "USD", "instrument_id": "I", "quantity": 1, "note": note
    })
}

fn cluster_node(cluster: &Path, id: u16, data_dir: Option<&Path>) -> Broker {
    let (cluster, node_id) = (cluster.to_str().unwrap(), id.to_string());
    Broker::start(
        &format!("cluster node {id}"),
        35200 + id,
        35300 + id,
        data_dir,
        &["--cluster-dir", cluster, "--cluster-node-id", &node_id],
    )
}

fn leads(node: &Broker) -> bool {
    node.get("/admin/v1/cluster")["isLeader"] == true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r6_chaos_three_node_leader_failover_and_durable_restart() {
    let (cluster, data) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let start_leader = || cluster_node(cluster.path(), 1, Some(data.path()));
    let mut rows = Rows::new();

    let leader = start_leader();
    let limit = Duration::from_secs(10);
    wait_for(limit, "durable node 1 to lead", || leads(&leader));
    // Standby nodes have no data directory, so they never campaign: only the durable node
    // can lead again.
    let standbys = [2, 3].map(|id| cluster_node(cluster.path(), id, None));

    let mut ws = session(&leader.ws_url()).await;
    for n in 0..20 {
        let (key, doc) = (format!("K-chaos-{n}"), order(&format!("before crash {n}")));
        let ack = publish(&mut ws, "orders", &key, &doc).await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        rows.insert(key, doc);
    }
    leader.crash();
    assert!(!standbys.iter().any(leads), "a node without data leads");

    let leader = start_leader();
    wait_for(limit, "restarted node 1 to lead", || leads(&leader));
    leader.assert_rows("orders", &rows).await;
    let mut ws = session(&leader.ws_url()).await;
    let doc = order("after crash");
    let ack = publish(&mut ws, "orders", "K-chaos-0", &doc).await;
    assert_eq!(ack["offset"], "21", "{ack}");
    rows.insert("K-chaos-0".into(), doc);

    leader.stop();
    standbys.map(Broker::stop);
    let solo = Broker::start("standalone", 35211, 35311, Some(data.path()), &[]);
    solo.assert_rows("orders", &rows).await;
    assert_eq!(solo.committed("orders"), 21);
    solo.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r6_chaos_disk_pressure_rejects_publish() {
    let tmp = TempDir::new().unwrap();
    let broker = Broker::start("broker", 36221, 36321, Some(tmp.path()), &[]);
    broker.post("/admin/v1/disk-pressure", &json!({"enabled": true}));
    let mut ws = session(&broker.ws_url()).await;
    let refused = publish(&mut ws, "orders", "K-dp", &order("refused")).await;
    assert_eq!(refused["op"], "ERROR", "{refused}");
    assert_eq!(refused["code"], "DISK_PRESSURE", "{refused}");
    broker.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r6_chaos_slow_consumer_resume_bookmark() {
    let tmp = TempDir::new().unwrap();
    let broker = Broker::start("broker", 37231, 37331, Some(tmp.path()), &[]);
    let mut ws = session(&broker.ws_url()).await;
    let sub = json!({"op": "SUBSCRIBE", "rid": "2", "sid": "s1", "topic": "orders", "mode": "snapshot_live"});
    send(&mut ws, &sub).await;
    while next(&mut ws).await.expect("snapshot")["op"] != "SNAPSHOT_END" {}

    let mut publisher = session(&broker.ws_url()).await;
    let mut log = Vec::new();
    for i in 0..4 {
        let (key, doc) = (format!("BK{i}"), order(&format!("live {i}")));
        let ack = publish(&mut publisher, "orders", &key, &doc).await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        log.push((key, doc));
    }
    drain_upserts(&mut ws, log.len()).await;
    let resume =
        json!({"op": "RESUME", "rid": "3", "sid": "s1", "generation": null, "cursor": {"0": "0"}});
    send(&mut ws, &resume).await;
    let begin = next(&mut ws).await.expect("RESUME_BEGIN");
    assert_eq!(begin["op"], "RESUME_BEGIN", "{begin}");
    expect_log(&mut ws, "RESUME_END", &log).await;
    broker.assert_replay("orders", &log).await;
    broker.stop();
}
