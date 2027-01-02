//! Rolling restart of a primary and its replica as real processes: every role is stopped
//! and started from its own disk, the replaced primary stays fenced, and every published
//! value is read back after each step.

use std::net::TcpListener;
use std::time::Duration;

use serde_json::{json, Value};

#[path = "support/node.rs"]
mod node;

use node::{hello, next, publish, session, wait_for, Broker, Rows};

const TOPIC: &str = "orders";

/// Everything published so far: as a log by offset and as the resulting rows.
#[derive(Default)]
struct Published {
    log: Vec<(String, Value)>,
    rows: Rows,
}

impl Published {
    /// Publish `count` documents to `to`; later calls overwrite some earlier keys.
    async fn add(&mut self, to: &Broker, count: usize) {
        let mut ws = session(&to.ws_url()).await;
        for _ in 0..count {
            let n = self.log.len();
            let key = format!("RK{}", n % 230);
            let doc = json!({"n": n, "note": format!("value {n}")});
            let ack = publish(&mut ws, TOPIC, &key, &doc).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
            assert_eq!(ack["level"], "APPLIED", "{ack}");
            assert_eq!(ack["offset"], (n + 1).to_string(), "offsets continue");
            self.log.push((key.clone(), doc.clone()));
            self.rows.insert(key, doc);
        }
    }

    async fn assert_on(&self, broker: &Broker) {
        broker.assert_rows(TOPIC, &self.rows).await;
        assert_eq!(broker.committed(TOPIC), self.log.len() as u64);
    }
}

// The first port leases the next four for this whole test, including
// intervals when the broker is down. Concurrent CI checkouts share loopback.
fn lease_ports() -> (TcpListener, u16) {
    let bind = |id| TcpListener::bind(("127.0.0.1", node::ports::port(id)));
    for base in (37000..37200).step_by(5) {
        if let Ok(lease) = bind(base) {
            if (1..=4).all(|i| bind(base + i).is_ok()) {
                return (lease, base);
            }
        }
    }
    panic!("no free rolling restart port block");
}

async fn assert_refuses_writers(stale: &Broker, leader: &Broker) {
    let (_, refused) = hello(&stale.ws_url()).await;
    assert_eq!(refused["code"], "NOT_LEADER", "{refused}");
    assert_eq!(refused["leaderWs"], leader.ws_url(), "{refused}");
    let status = stale.replication();
    assert_eq!(status["role"], "fenced", "{status}");
    assert_eq!(status["fencedBy"]["epoch"], leader.epoch(), "{status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolling_restart_preserves_monotonic_epochs_without_gaps_or_duplicates() {
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (_lease, base) = lease_ports();
    let start_a =
        |extra: &[&str]| Broker::start("node A", base + 1, base + 2, Some(dir_a.path()), extra);
    let start_b =
        |extra: &[&str]| Broker::start("node B", base + 3, base + 4, Some(dir_b.path()), extra);
    let mut published = Published::default();

    let a = start_a(&[]);
    let follow_a = a.admin_ws();
    let b = start_b(&["--replicate-from", &follow_a]);
    published.add(&a, 200).await;
    b.wait_caught_up(&a, TOPIC);
    published.assert_on(&a).await;
    published.assert_on(&b).await;
    let first_epoch = a.epoch();

    // The replica restarts from its disk and catches up with what it missed.
    b.stop();
    published.add(&a, 25).await;
    let b = start_b(&["--replicate-from", &follow_a]);
    assert_eq!(b.replication()["role"], "replica");
    b.wait_caught_up(&a, TOPIC);
    published.assert_on(&b).await;

    // The primary restarts from its disk in the same epoch; the replica follows it again.
    a.stop();
    let a = start_a(&[]);
    assert_eq!(a.replication()["role"], "primary");
    assert_eq!(a.epoch(), first_epoch);
    published.assert_on(&a).await;
    published.add(&a, 25).await;
    b.wait_caught_up(&a, TOPIC);
    published.assert_on(&b).await;

    // Promotion bumps the epoch and cuts off a writer still connected to the old primary.
    let mut stale_writer = session(&a.ws_url()).await;
    let promoted = b.post("/admin/v1/replication/promote", &json!({}));
    assert_eq!(promoted["promoted"], true, "{promoted}");
    let second_epoch = b.epoch();
    assert!(second_epoch > first_epoch);
    let notice = next(&mut stale_writer).await.expect("NOT_LEADER notice");
    assert_eq!(notice["code"], "NOT_LEADER", "{notice}");
    assert!(next(&mut stale_writer).await.is_none(), "session closed");
    assert_refuses_writers(&a, &b).await;
    published.assert_on(&b).await;

    // The fence is on disk: the old primary still refuses writers after a restart.
    a.stop();
    let a = start_a(&[]);
    assert_refuses_writers(&a, &b).await;
    assert_eq!(a.committed(TOPIC), published.log.len() as u64);
    published.add(&b, 25).await;

    // It rejoins as a replica of the new primary.
    a.stop();
    let follow_b = b.admin_ws();
    let a = start_a(&["--replicate-from", &follow_b]);
    a.wait_caught_up(&b, TOPIC);
    assert_eq!(a.replication()["role"], "replica");
    published.assert_on(&a).await;

    // The new primary restarts from its disk, once cleanly and once after a crash, and
    // keeps its epoch both times.
    b.stop();
    let b = start_b(&[]);
    assert_eq!(b.replication()["role"], "primary");
    assert_eq!(b.epoch(), second_epoch);
    published.assert_on(&b).await;
    published.add(&b, 25).await;

    b.crash();
    let b = start_b(&[]);
    assert_eq!(b.replication()["role"], "primary");
    assert_eq!(b.epoch(), second_epoch);
    published.add(&b, 25).await;
    a.wait_caught_up(&b, TOPIC);
    wait_for(Duration::from_secs(10), "node A to learn the epoch", || {
        a.epoch() == second_epoch
    });

    for node in [&a, &b] {
        published.assert_on(node).await;
        node.assert_replay(TOPIC, &published.log).await;
    }
    a.stop();
    b.stop();
}
