//! Live, replica-specific replication lag (W14-08, V04).
//!
//! Two scripted replicas follow `orders` on one primary. One is paused while the primary
//! writes more than the 50,000-entry catch-up page, then resumes and acknowledges each
//! batch. The primary's view of each `(replica, topic, stream)` must follow head minus
//! acknowledged offset exactly, size batches from that same stream, keep the healthy
//! replica at zero, report the paused one as stalled through readiness, and leave a
//! reader of another topic within the declared latency bound.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;
use volts_broker::replica_lag::{LagState, ReplicaLagRow};

#[path = "support/scripted_replica.rs"]
mod scripted_replica;
use scripted_replica::{client, next, open, primary_with, send, Primary, Ws};

const STALL_AFTER: Duration = Duration::from_millis(400);
/// Larger than the 50,000-entry catch-up page.
const GAP: u64 = 60_000;
const SEED: u64 = 10;
/// Entries in one full `REPL_ENTRIES` and the byte budgets of far and near-head reads.
const FULL_BATCH: u64 = 2_048;
const FAR_BYTES: u64 = 8 << 20;
const NEAR_BYTES: u64 = 256 << 10;
/// Declared bound: while one replica is paused and then catches up, the p99 publish to
/// delivery latency of a reader on a topic no replica follows may rise by at most this.
const READER_P99_SLACK: Duration = Duration::from_millis(100);
const READER_SAMPLES: usize = 100;

async fn write(p: &Primary, topic: &str, from: u64, through: u64) {
    let engine = p.rt.topics.engine_for(Some(topic)).await.unwrap();
    let mut i = from;
    while i <= through {
        let mut eng = engine.write().await;
        for _ in 0..500 {
            if i > through {
                break;
            }
            let data = json!({"i": i, "px": "1.10"});
            eng.publish(format!("k{}", i % 64), Some(data), false, None, "w")
                .unwrap();
            i += 1;
        }
    }
}

async fn follow(p: &Primary, node: &str) -> Ws {
    let mut ws = open(&p.stream_url).await;
    next(&mut ws, "REPL_HELLO").await;
    send(
        &mut ws,
        json!({"op": "REPL_FROM", "topic": "orders", "after": 0, "durable": true,
            "node": node}),
    )
    .await;
    ws
}

async fn ack(ws: &mut Ws, offset: u64) {
    send(
        ws,
        json!({"op": "REPL_ACK", "topic": "orders", "offset": offset, "level": "WRITTEN",
            "written": offset}),
    )
    .await;
}

/// Next `REPL_ENTRIES` for `orders`: how many entries and the last offset.
async fn next_batch(ws: &mut Ws) -> (u64, u64) {
    loop {
        let msg = next(ws, "REPL_ENTRIES").await;
        if msg["topic"] != "orders" {
            continue;
        }
        let entries = msg["entries"].as_array().unwrap();
        let last = entries.last().unwrap()["offset"].as_u64().unwrap();
        return (entries.len() as u64, last);
    }
}

fn row(p: &Primary, node: &str) -> ReplicaLagRow {
    p.rt.replication
        .replica_lag()
        .rows
        .into_iter()
        .find(|r| r.node.as_deref() == Some(node) && r.topic == "orders")
        .unwrap_or_else(|| panic!("no lag row for {node}"))
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A replica that reads and acknowledges every batch as it arrives.
fn spawn_healthy(mut ws: Ws) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(Ok(msg)) = ws.next().await {
            let Message::Text(t) = msg else { continue };
            let v: Value = serde_json::from_str(&t).unwrap();
            if v["op"] == "REPL_ENTRIES" && v["topic"] == "orders" {
                let last = v["entries"].as_array().unwrap().last().unwrap()["offset"]
                    .as_u64()
                    .unwrap();
                ack(&mut ws, last).await;
            }
        }
    })
}

async fn session(url: &str) -> Ws {
    let mut ws = open(url).await;
    send(&mut ws, json!({"op": "HELLO", "rid": "h", "versions": [1]})).await;
    next(&mut ws, "WELCOME").await;
    ws
}

/// p99 publish-to-delivery latency of quotes on a topic no replica follows, sampled until
/// `stop` and at least `min` times.
async fn reader_p99(url: String, run: &'static str, min: usize, stop: Arc<AtomicBool>) -> Duration {
    let mut reader = session(&url).await;
    send(
        &mut reader,
        json!({"op": "SUBSCRIBE", "rid": "s", "sid": run, "topic": "quotes"}),
    )
    .await;
    next(&mut reader, "SNAPSHOT_END").await;
    let mut feed = session(&url).await;
    let mut took = Vec::new();
    while took.len() < min || !stop.load(Ordering::Relaxed) {
        let key = format!("{run}-{}", took.len());
        let at = Instant::now();
        send(
            &mut feed,
            json!({"op": "PUBLISH", "rid": key, "topic": "quotes", "key": key,
                "data": {"bid": "1.0"}}),
        )
        .await;
        loop {
            let upsert = next(&mut reader, "UPSERT").await;
            if upsert["key"] == key.as_str() {
                break;
            }
        }
        took.push(at.elapsed());
        next(&mut feed, "ACK").await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    took.sort();
    took[took.len() * 99 / 100]
}

async fn readyz(p: &Primary) -> Value {
    let admin = p
        .stream_url
        .trim_start_matches("ws://")
        .split('/')
        .next()
        .unwrap()
        .to_string();
    let mut s = tokio::net::TcpStream::connect(&admin).await.unwrap();
    s.write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(text.starts_with("HTTP/1.1 200"), "{text}");
    serde_json::from_str(text.split("\r\n\r\n").nth(1).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_replica_shows_its_own_backlog_through_catch_up() {
    let p = primary_with(|c| c.replica_stall_after = STALL_AFTER).await;
    write(&p, "orders", 1, SEED).await;
    let healthy = spawn_healthy(follow(&p, "healthy").await);
    let mut paused = follow(&p, "paused").await;

    // Live: both replicas acknowledged the head; batches are near-head reads.
    let (entries, last) = next_batch(&mut paused).await;
    assert_eq!((entries, last), (SEED, SEED));
    ack(&mut paused, SEED).await;
    wait_for("both replicas live", || {
        ["healthy", "paused"].iter().all(|n| {
            let r = row(&p, n);
            r.replica_lag_entries == 0 && r.state == LagState::Live
        })
    })
    .await;
    let live = row(&p, "paused");
    assert_eq!(
        (live.batch_entries, live.batch_bytes_limit),
        (SEED, NEAR_BYTES)
    );
    assert_eq!(live.replica_lag_bytes, 0);
    let healthy_id = row(&p, "healthy").replica;
    assert_ne!(live.replica, healthy_id, "one row per replica connection");
    assert!(live.epoch >= 1);
    let done = Arc::new(AtomicBool::new(true));
    let baseline = reader_p99(p.client_url.clone(), "baseline", READER_SAMPLES, done).await;

    // Pause: the paused replica reads and acknowledges nothing while the gap is written.
    let head = SEED + GAP;
    write(&p, "orders", SEED + 1, head).await;
    wait_for("the healthy replica to catch up", || {
        row(&p, "healthy").replica_lag_entries == 0
    })
    .await;
    let stop = Arc::new(AtomicBool::new(false));
    let reader = tokio::spawn(reader_p99(
        p.client_url.clone(),
        "paused",
        READER_SAMPLES,
        stop.clone(),
    ));
    wait_for("the paused replica to stall", || {
        row(&p, "paused").state == LagState::Stalled
    })
    .await;
    let stuck = row(&p, "paused");
    assert_eq!(stuck.head, head);
    assert_eq!(stuck.acked, SEED);
    assert_eq!(
        stuck.replica_lag_entries, GAP,
        "head minus acknowledged offset"
    );
    assert!(stuck.replica_lag_bytes > 0);
    assert!(stuck.replica_last_ack_age_ms >= STALL_AFTER.as_millis() as u64);
    assert_eq!(stuck.replica_ack_level, "WRITTEN");
    let well = row(&p, "healthy");
    assert_eq!((well.replica_lag_entries, well.replica_lag_bytes), (0, 0));
    assert_eq!(well.state, LagState::Live);

    let lag = p.rt.replication.replica_lag();
    assert_eq!(lag.replica_lag_entries_max, GAP, "the maximum, not a sum");
    assert_eq!(lag.replicas_stalled, 1);
    assert_eq!(p.rt.replication.lag_entries_max(), GAP);
    let ready = readyz(&p).await;
    assert_eq!(ready["status"], "ready");
    assert_eq!(ready["replication"]["replicasStalled"], 1);
    assert_eq!(ready["replication"]["stalled"][0]["node"], "paused");
    assert_eq!(ready["replication"]["stalled"][0]["replicaLagEntries"], GAP);
    let metrics = p.rt.replication.status();
    assert_eq!(metrics["replicaLag"]["entriesMax"], GAP);
    assert_eq!(metrics["replicaLag"]["stalled"], 1);

    // Resume: acknowledge each batch as it is read. Whatever acknowledgement the primary
    // has taken in, the backlog is exactly head minus it and never zero before the head.
    let mut acks = vec![SEED];
    let mut visible = std::collections::BTreeSet::new();
    let mut largest = (0, 0);
    while *acks.last().unwrap() < head {
        let (entries, last) = next_batch(&mut paused).await;
        assert_eq!(
            last,
            acks.last().unwrap() + entries,
            "entries arrive in order"
        );
        ack(&mut paused, last).await;
        acks.push(last);
        let r = row(&p, "paused");
        assert_eq!(r.head, head);
        assert!(acks.contains(&r.acked), "acked {} was never sent", r.acked);
        assert_eq!(r.replica_lag_entries, head - r.acked);
        assert_eq!(r.replica_lag_entries == 0, r.acked == head);
        if r.replica_lag_entries > 0 && r.acked > SEED {
            visible.insert(r.acked);
        }
        if r.batch_entries > largest.0 {
            largest = (r.batch_entries, r.batch_bytes_limit);
        }
        assert_eq!(row(&p, "healthy").replica_lag_entries, 0);
    }
    let pages = acks.len() - 1;
    assert!(pages >= 25, "{pages} pages");
    assert!(
        visible.len() >= 3,
        "backlog seen at only {} acknowledged offsets",
        visible.len()
    );
    assert_eq!(largest, (FULL_BATCH, FAR_BYTES), "the batch size rose");
    wait_for("the final acknowledgement", || {
        row(&p, "paused").acked == head
    })
    .await;
    let caught_up = row(&p, "paused");
    assert_eq!(
        (caught_up.replica_lag_entries, caught_up.replica_lag_bytes),
        (0, 0)
    );
    assert_eq!(caught_up.state, LagState::Live);
    assert_eq!(p.rt.replication.replica_lag().replicas_stalled, 0);

    // After catch-up a new entry is a near-head read again.
    let mut c = client(&p).await;
    scripted_replica::publish(&mut c, "after").await;
    let (entries, last) = next_batch(&mut paused).await;
    assert_eq!((entries, last), (1, head + 1));
    ack(&mut paused, last).await;
    wait_for("the last acknowledgement", || {
        row(&p, "paused").replica_lag_entries == 0
    })
    .await;
    let after = row(&p, "paused");
    assert_eq!(
        (after.batch_entries, after.batch_bytes_limit),
        (1, NEAR_BYTES),
        "the batch size shrank"
    );

    stop.store(true, Ordering::Relaxed);
    let during = reader.await.unwrap();
    assert!(
        during <= baseline + READER_P99_SLACK,
        "reader p99 {during:?} vs baseline {baseline:?}"
    );
    healthy.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_replica_that_never_acknowledges_is_stalled_not_live() {
    let p = primary_with(|c| c.replica_stall_after = STALL_AFTER).await;
    write(&p, "orders", 1, 100).await;
    let mut silent = follow(&p, "silent").await;
    let (_, last) = next_batch(&mut silent).await;
    assert_eq!(last, 100);
    let r = row(&p, "silent");
    assert_eq!(r.sent, 100, "everything was sent");
    assert_eq!(r.replica_lag_entries, 100, "and nothing acknowledged");
    assert_ne!(r.state, LagState::Live);
    wait_for("the silent replica to stall", || {
        row(&p, "silent").state == LagState::Stalled
    })
    .await;
    ack(&mut silent, 99).await;
    wait_for("the acknowledgement", || row(&p, "silent").acked == 99).await;
    let r = row(&p, "silent");
    assert_eq!(
        r.replica_lag_entries, 1,
        "one entry short of the head is not zero"
    );
    assert_eq!(r.state, LagState::CatchingUp);
    ack(&mut silent, 100).await;
    wait_for("the replica to go live", || {
        row(&p, "silent").state == LagState::Live
    })
    .await;
}
