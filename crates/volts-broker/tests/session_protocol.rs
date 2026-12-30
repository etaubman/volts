//! What one WebSocket session observes of the broker: counters, replies and ordering.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_policy::{PrincipalSpec, Revocation, Role};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn start(config: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind = listener.local_addr().unwrap();
    drop(listener);
    let rt = Arc::new(
        BrokerRuntime::new(BrokerConfig {
            ws_bind: bind,
            ..config
        })
        .unwrap(),
    );
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(state).await }
    });
    (rt, format!("ws://{bind}/v1/ws"))
}

async fn open(url: &str) -> Ws {
    loop {
        match connect_async(url).await {
            Ok((ws, _)) => return ws,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
}

async fn connect(url: &str) -> Ws {
    let mut ws = open(url).await;
    send(
        &mut ws,
        json!({"op": "HELLO", "rid": "h", "versions": [1], "client": "t", "capabilities": []}),
    )
    .await;
    assert_eq!(next(&mut ws).await["op"], "WELCOME");
    ws
}

async fn send(ws: &mut Ws, msg: Value) {
    ws.send(Message::Text(msg.to_string())).await.unwrap();
}

async fn next(ws: &mut Ws) -> Value {
    loop {
        match ws.next().await.expect("open").expect("frame") {
            Message::Text(t) if !t.contains("HEARTBEAT") => {
                return serde_json::from_str(&t).unwrap()
            }
            _ => continue,
        }
    }
}

fn publish(rid: &str, key: &str) -> Value {
    json!({"op": "PUBLISH", "rid": rid, "topic": "orders", "key": key,
        "data": {"qty": 7}, "delete": false})
}

/// Sent together, so the broker journals several with one write and answers them after it.
#[tokio::test]
async fn acks_say_how_durable_each_write_is_by_the_time_they_are_sent() {
    let dir = tempfile::TempDir::new().unwrap();
    for data_dir in [Some(dir.path().to_path_buf()), None] {
        let durable = data_dir.is_some();
        let (_rt, url) = start(BrokerConfig {
            data_dir,
            ..BrokerConfig::default()
        })
        .await;
        let mut ws = connect(&url).await;
        for seq in [1, 2, 3, 2] {
            let mut msg = publish(&seq.to_string(), "K");
            msg["producerId"] = json!("p");
            msg["producerSeq"] = json!(seq);
            ws.feed(Message::Text(msg.to_string())).await.unwrap();
        }
        ws.flush().await.unwrap();
        for retry in [false, false, false, true] {
            let ack = next(&mut ws).await;
            assert_eq!(ack["level"], "APPLIED");
            assert_eq!(ack["duplicate"] == true, retry, "{ack}");
            let achieved = ack["achieved"].as_str().unwrap();
            if durable {
                assert!(["WRITTEN", "DURABLE"].contains(&achieved), "{ack}");
            } else {
                assert_eq!(achieved, "APPLIED", "{ack}");
            }
        }
    }
}

#[tokio::test]
async fn a_publish_is_one_received_frame() {
    let (rt, url) = start(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    for rid in ["1", "2", "3"] {
        send(&mut ws, publish(rid, rid)).await;
        assert_eq!(next(&mut ws).await["op"], "ACK");
    }
    let received = rt.counters.received.load(Ordering::Relaxed);
    assert_eq!(received, 4, "HELLO and three publishes");
    assert_eq!(rt.counters.committed.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn batch_entries_pass_the_checks_a_single_publish_does() {
    let (rt, url) = start(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    let with = |mut entry: Value, field: &str, value: Value| {
        entry[field] = value;
        entry
    };
    let entries = [
        publish("ok-1", "a"),
        with(publish("agent", "b"), "topic", json!("td.control")),
        with(publish("half-id", "c"), "producerId", json!("p1")),
        json!({"op": "SUBSCRIBE", "rid": "not-a-write", "sid": "s", "topic": "orders"}),
        json!({"rid": "garbage"}),
        with(publish("no-data", "d"), "data", Value::Null),
        publish("ok-2", "e"),
    ];
    let mut entries = entries.to_vec();
    entries[1]["data"]["agentId"] = json!("agent-a");
    let mut singly = Vec::new();
    for i in [1, 2, 5] {
        send(&mut ws, entries[i].clone()).await;
        singly.push(next(&mut ws).await);
    }
    send(
        &mut ws,
        json!({"op": "BATCH", "rid": "b", "entries": entries}),
    )
    .await;
    let seen = read_until(&mut ws, |v| v["rid"] == "b").await;
    let seen: Vec<Value> = seen
        .into_iter()
        .filter(|v| v["op"] != "HEARTBEAT")
        .collect();
    let got: Vec<(&str, &str)> = seen
        .iter()
        .map(|v| {
            let outcome = v["code"].as_str().or(v["level"].as_str());
            (v["rid"].as_str().unwrap(), outcome.unwrap())
        })
        .collect();
    let want = [
        ("ok-1", "APPLIED"),
        ("agent", "ADVERSARIAL_BLOCKED"),
        ("half-id", "BAD_SCHEMA"),
        ("not-a-write", "BAD_SCHEMA"),
        ("garbage", "BAD_SCHEMA"),
        ("no-data", "BAD_SCHEMA"),
        ("ok-2", "APPLIED"),
        ("b", "RECEIVED"),
    ];
    assert_eq!(got, want);
    assert_eq!(
        [&seen[1], &seen[2], &seen[5]],
        [&singly[0], &singly[1], &singly[2]]
    );
    assert_eq!(rt.counters.committed.load(Ordering::Relaxed), 2);
}

const BOOK_ROWS: usize = 24_000;

/// `orders` holds enough bytes that a client which stops reading blocks the snapshot
/// long before it ends.
async fn start_with_book(config: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let (rt, url) = start(BrokerConfig {
        sow_max_keys: BOOK_ROWS * 2,
        ..config
    })
    .await;
    let mut eng = rt.engine.write().await;
    let pad = "p".repeat(2_000);
    for i in 0..BOOK_ROWS {
        let data = json!({"qty": i, "pad": pad});
        eng.publish(format!("K{i:06}"), Some(data), false, None, "seed")
            .unwrap();
    }
    drop(eng);
    (rt, url)
}

fn subscribe(rid: &str, sid: &str, topic: &str) -> Value {
    json!({"op": "SUBSCRIBE", "rid": rid, "sid": sid, "topic": topic})
}

/// Read `op` frames of any kind, heartbeats included, until one satisfies `stop`.
async fn read_until(ws: &mut Ws, stop: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut seen = Vec::new();
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .expect("frame within 30 s")
            .expect("open")
            .expect("frame");
        let Message::Text(t) = msg else { continue };
        let v: Value = serde_json::from_str(&t).unwrap();
        let stopped = stop(&v);
        seen.push(v);
        if stopped {
            return seen;
        }
    }
}

fn op_of(op: &'static str) -> impl Fn(&Value) -> bool {
    move |v| v["op"] == op
}

/// Start a snapshot of the book and stop reading once its first rows arrived.
async fn park_in_snapshot(ws: &mut Ws, sub: Value) {
    send(ws, sub).await;
    read_until(ws, op_of("ROWS")).await;
}

#[tokio::test]
async fn a_snapshot_shares_its_connection_with_heartbeats_replies_and_executions() {
    let (rt, url) = start_with_book(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    send(&mut ws, subscribe("e", "fills", "td.executions")).await;
    read_until(&mut ws, op_of("SNAPSHOT_END")).await;
    park_in_snapshot(&mut ws, subscribe("b", "book", "orders")).await;

    send(&mut ws, json!({"op": "PING", "rid": "p"})).await;
    let mut feed = connect(&url).await;
    for (topic, key) in [
        ("td.executions", "E1"),
        ("orders", "K000001"),
        ("orders", "new"),
    ] {
        let mut msg = publish(key, key);
        msg["topic"] = json!(topic);
        send(&mut feed, msg).await;
        assert_eq!(next(&mut feed).await["level"], "APPLIED");
    }
    // One heartbeat falls due while the snapshot is stuck behind this client.
    tokio::time::sleep(Duration::from_millis(2_100)).await;

    let seen = read_until(&mut ws, op_of("SNAPSHOT_END")).await;
    assert_eq!(seen.last().unwrap()["count"], BOOK_ROWS.to_string());
    let at = |what: &str, f: &dyn Fn(&Value) -> bool| {
        seen.iter()
            .position(f)
            .unwrap_or_else(|| panic!("{what} waited for the whole snapshot"))
    };
    at("PONG", &op_of("PONG"));
    at("HEARTBEAT", &op_of("HEARTBEAT"));
    at("the execution", &|v| {
        v["sid"] == "fills" && v["key"] == "E1"
    });
    assert!(
        !seen
            .iter()
            .any(|v| v["sid"] == "book" && v["op"] == "UPSERT"),
        "changes after the cut wait for SNAPSHOT_END"
    );
    let live = read_until(&mut ws, |v| v["key"] == "new").await;
    let mut dseqs = seen.iter().chain(&live).filter(|v| v["sid"] == "book");
    let mut last: u64 = dseqs.next().unwrap()["dseq"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    for v in dseqs {
        let dseq = v["dseq"].as_str().unwrap().parse().unwrap();
        assert_eq!(dseq, last + 1);
        last = dseq;
    }
    assert!(live.iter().any(|v| v["key"] == "K000001"));
    assert_eq!(rt.counters.snapshot_overruns.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn unsubscribing_ends_a_snapshot_in_progress() {
    let (_rt, url) = start_with_book(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    park_in_snapshot(&mut ws, subscribe("b", "book", "orders")).await;
    send(
        &mut ws,
        json!({"op": "UNSUBSCRIBE", "rid": "u", "sid": "book", "epoch": 1}),
    )
    .await;
    let seen = read_until(&mut ws, |v| v["op"] == "ACK" && v["rid"] == "u").await;
    assert!(seen.iter().any(op_of("END")));
    assert!(!seen.iter().any(op_of("SNAPSHOT_END")));
    // The sid is free again and nothing of the old snapshot follows.
    send(&mut ws, json!({"op": "PING", "rid": "p"})).await;
    assert_eq!(next(&mut ws).await["op"], "PONG");
    send(&mut ws, subscribe("e", "book", "td.executions")).await;
    assert_eq!(next(&mut ws).await["op"], "ACCEPTED");
}

#[tokio::test]
async fn revoking_a_topic_stops_its_snapshot_in_progress() {
    let reader = |topics: &[&str]| PrincipalSpec {
        id: "viewer".into(),
        tenant: "desk".into(),
        roles: vec![Role::Reader],
        topics: topics.iter().map(|t| t.to_string()).collect(),
        tokens: vec!["t-viewer".into()],
        token_sha256: vec![],
    };
    let (rt, url) = start_with_book(BrokerConfig {
        auth_principals: Some(vec![reader(&["orders", "td.executions"])]),
        ..BrokerConfig::default()
    })
    .await;
    let mut ws = open(&url).await;
    send(
        &mut ws,
        json!({"op": "HELLO", "rid": "h", "versions": [1], "token": "t-viewer"}),
    )
    .await;
    read_until(&mut ws, op_of("WELCOME")).await;
    park_in_snapshot(&mut ws, subscribe("b", "book", "orders")).await;
    let revoked = rt.auth.change("auth.revoked", json!({}), |live| {
        live.revoke(&Revocation::Topic {
            principal: "viewer".into(),
            topic: "orders".into(),
        })
    });
    let reading = read_until(&mut ws, |v| v["code"] == "AUTH_REVOKED");
    let (report, seen) = tokio::join!(revoked, reading);
    assert_eq!(report.unwrap()["enforced"], true);
    assert!(!seen.iter().any(op_of("SNAPSHOT_END")));
    assert_eq!(seen.last().unwrap()["sid"], "book");
    send(&mut ws, json!({"op": "PING", "rid": "p"})).await;
    assert_eq!(next(&mut ws).await["op"], "PONG");
}

#[tokio::test]
async fn a_request_about_a_subscription_still_replaying_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let (_rt, url) = start(BrokerConfig {
        data_dir: Some(dir.path().into()),
        volatile_retention_entries: 10,
        ..BrokerConfig::default()
    })
    .await;
    let mut ws = connect(&url).await;
    for i in 0..500 {
        send(&mut ws, publish(&format!("r{i}"), &format!("K{i:03}"))).await;
    }
    read_until(&mut ws, |v| v["rid"] == "r499").await;
    let mut from_start = subscribe("s", "all", "orders");
    from_start["bookmark"] = json!("EPOCH");
    send(&mut ws, from_start).await;
    send(
        &mut ws,
        json!({"op": "UNSUBSCRIBE", "rid": "u", "sid": "all", "epoch": 1}),
    )
    .await;
    let mut seen = read_until(&mut ws, |v| v["rid"] == "u").await;
    // Session heartbeats can precede the response after the journal writes.
    // Keep every other frame so a reply out of order still fails this test.
    seen.retain(|v| v["op"] != "HEARTBEAT");
    assert_eq!(seen.first().unwrap()["op"], "ACCEPTED", "{seen:?}");
    assert_eq!(seen[0]["rid"], "s", "{seen:?}");
    assert_eq!(seen.last().unwrap()["op"], "ACK", "{seen:?}");
}

#[tokio::test]
async fn a_busy_topic_does_not_delay_expirations_on_another() {
    let (rt, url) = start(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    send(&mut ws, subscribe("s", "fills", "td.executions")).await;
    read_until(&mut ws, op_of("SNAPSHOT_END")).await;
    let busy = rt.engine.write().await;
    for i in 0..600 {
        let mut msg = publish(&format!("p{i}"), &format!("K{i}"));
        msg["topic"] = json!("td.executions");
        msg["expiration"] = json!(0.05);
        send(&mut ws, msg).await;
    }
    let mut left = 600;
    while left > 0 {
        read_until(&mut ws, op_of("REMOVE")).await;
        left -= 1;
    }
    drop(busy);
    assert_eq!(rt.counters.expired.load(Ordering::Relaxed), 600);
}

/// A replay several pages long, most of it only on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_from_disk_answers_requests_between_pages_and_can_be_ended() {
    const ENTRIES: u64 = 6_000;
    let dir = tempfile::TempDir::new().unwrap();
    let (rt, url) = start(BrokerConfig {
        data_dir: Some(dir.path().to_path_buf()),
        volatile_retention_entries: 500,
        sow_max_keys: 10_000,
        ..BrokerConfig::default()
    })
    .await;
    {
        let mut eng = rt.engine.write().await;
        eng.set_replay_page_bytes(1 << 20);
        let pad = "p".repeat(2_000);
        for i in 1..=ENTRIES {
            let data = json!({"qty": i, "pad": pad});
            eng.publish(format!("K{:03}", i % 400), Some(data), false, None, "seed")
                .unwrap();
        }
    }
    let mut ws = connect(&url).await;
    let replay = |rid: &str, sid: &str| {
        let mut msg = subscribe(rid, sid, "orders");
        msg["bookmark"] = json!("EPOCH");
        msg
    };
    send(&mut ws, replay("1", "gone")).await;
    read_until(&mut ws, op_of("REPLAY_BEGIN")).await;
    send(
        &mut ws,
        json!({"op": "UNSUBSCRIBE", "rid": "u", "sid": "gone", "epoch": 1}),
    )
    .await;
    let seen = read_until(&mut ws, |v| v["rid"] == "u").await;
    assert!(
        !seen.iter().any(|v| v["op"] == "REPLAY_END"),
        "ended with pages left to read"
    );

    send(&mut ws, replay("2", "s")).await;
    send(&mut ws, json!({"op": "PING", "rid": "p"})).await;
    let mut live = publish("live", "new");
    live["topic"] = json!("orders");
    send(&mut ws, live).await;
    let mut seen = read_until(&mut ws, op_of("REPLAY_END")).await;
    if !seen.iter().any(|v| v["key"] == "new") {
        seen.extend(read_until(&mut ws, |v| v["key"] == "new").await);
    }
    let position = |f: &dyn Fn(&Value) -> bool| seen.iter().position(f).unwrap();
    assert!(position(&|v| v["op"] == "PONG") < position(&|v| v["op"] == "REPLAY_END"));
    let offsets: Vec<u64> = seen
        .iter()
        .filter(|v| v["op"] == "UPSERT")
        .map(|v| {
            assert_eq!(v["sid"], "s");
            v["offset"].as_str().unwrap().parse().unwrap()
        })
        .collect();
    assert_eq!(offsets, (1..=ENTRIES + 1).collect::<Vec<_>>());
}

// A single BATCH routes every entry through queue_publish before the final
// barrier, independent of how the socket segments separate PUBLISH frames.
async fn check_publish_run_boundary(orders: usize, switch_topic: bool) {
    let (rt, url) = start(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    let mut entries: Vec<_> = (1..=orders)
        .map(|n| publish(&format!("a{n}"), &format!("ka{n}")))
        .collect();
    if switch_topic {
        let mut other = publish("b1", "kb1");
        other["topic"] = json!("fills");
        entries.push(other);
    }
    let expected = entries.len();
    send(
        &mut ws,
        json!({"op": "BATCH", "rid": "batch", "entries": entries}),
    )
    .await;
    // No subsequent request may rescue a stranded tail. RECEIVED is a fence.
    let mut replies = tokio::time::timeout(
        Duration::from_secs(5),
        read_until(&mut ws, |v| v["rid"] == "batch"),
    )
    .await
    .expect("batch receipt without a follow-up request");
    replies.retain(|v| v["op"] != "HEARTBEAT");
    let receipt = replies.pop().expect("batch receipt");
    assert_eq!(receipt["op"], "ACK", "{receipt}");
    assert_eq!(receipt["level"], "RECEIVED", "{receipt}");
    assert_eq!(replies.len(), expected, "entry replies before RECEIVED");
    for (i, ack) in replies.iter().enumerate() {
        let (rid, offset) = if i < orders {
            (format!("a{}", i + 1), i + 1)
        } else {
            ("b1".to_string(), 1)
        };
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], rid, "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["offset"], offset.to_string(), "{ack}");
    }
    assert_eq!(
        rt.counters.committed.load(Ordering::Relaxed),
        expected as u64
    );
    for (topic, count) in [("orders", orders), ("fills", usize::from(switch_topic))] {
        if count > 0 {
            let engine = rt.topics.existing(Some(topic)).expect("published topic");
            let guard = engine.read().await;
            assert_eq!(guard.committed_offset(), count as u64, "{topic}");
            assert_eq!(guard.sow_len(), count, "{topic}");
        }
    }
}

#[tokio::test]
async fn publish_run_boundary_65_commits_the_idle_tail() {
    check_publish_run_boundary(65, false).await;
}

#[tokio::test]
async fn publish_run_boundary_65_keeps_the_tail_on_its_original_topic() {
    check_publish_run_boundary(65, true).await;
}

#[tokio::test]
async fn publish_run_boundary_129_commits_after_two_full_runs() {
    check_publish_run_boundary(129, false).await;
}

#[tokio::test]
async fn publish_run_boundary_controls() {
    for n in [63, 64, 66] {
        check_publish_run_boundary(n, false).await;
    }
}

#[tokio::test]
async fn publish_run_ready_acks_reach_the_socket_before_a_blocked_topic() {
    let (rt, url) = start(BrokerConfig::default()).await;
    let mut ws = connect(&url).await;
    let fills = rt.topics.engine_for(Some("fills")).await.unwrap();
    let blocked = fills.write().await;
    // One frame keeps all entries in the same inbound turn. Entry 65 forces
    // the first full orders run to commit before the fills run can start.
    let mut entries: Vec<_> = (1..=65)
        .map(|n| publish(&format!("a{n}"), &format!("ka{n}")))
        .collect();
    let mut other = publish("b1", "kb1");
    other["topic"] = json!("fills");
    entries.push(other);
    send(
        &mut ws,
        json!({"op": "BATCH", "rid": "batch", "entries": entries}),
    )
    .await;

    let check_applied = |ack: Value, rid: &str, offset: usize| {
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], rid, "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["offset"], offset.to_string(), "{ack}");
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        for n in 1..=64 {
            check_applied(next(&mut ws).await, &format!("a{n}"), n);
        }
    })
    .await
    .expect("the 64 committed orders must be acknowledged while fills is blocked");

    // The partial orders run may also have flushed on topic change. Neither
    // the blocked entry nor the batch receipt may precede its commit.
    let mut tail_seen = false;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(50);
    while let Ok(ack) = tokio::time::timeout_at(deadline, next(&mut ws)).await {
        assert!(!tail_seen, "unexpected reply while fills is blocked {ack}");
        check_applied(ack, "a65", 65);
        tail_seen = true;
    }
    assert_eq!(blocked.committed_offset(), 0);
    drop(blocked);

    tokio::time::timeout(Duration::from_secs(3), async {
        if !tail_seen {
            check_applied(next(&mut ws).await, "a65", 65);
        }
        check_applied(next(&mut ws).await, "b1", 1);
        let receipt = next(&mut ws).await;
        assert_eq!(receipt["op"], "ACK", "{receipt}");
        assert_eq!(receipt["rid"], "batch", "{receipt}");
        assert_eq!(receipt["level"], "RECEIVED", "{receipt}");
    })
    .await
    .expect("the remaining replies must follow the release of fills");
    assert_eq!(rt.engine.read().await.committed_offset(), 65);
    assert_eq!(fills.read().await.committed_offset(), 1);
}

#[tokio::test]
async fn strict_mixed_topic_flushes_the_previous_run_before_durable_preflight() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, url) = start(BrokerConfig {
        data_dir: Some(dir.path().to_path_buf()),
        ..BrokerConfig::default()
    })
    .await;
    let mut ws = open(&url).await;
    send(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"capabilities":["strict_receipt"]}),
    )
    .await;
    assert_eq!(next(&mut ws).await["op"], "WELCOME");
    let fills = rt.topics.engine_for(Some("fills")).await.unwrap();
    let blocked = fills.write().await;
    // A single frame forces the topic switch before the inbound turn ends.
    let mut a = publish("a", "ka");
    let mut b = publish("b", "kb");
    a["receipt"] = json!("DURABLE");
    b["receipt"] = json!("DURABLE");
    b["topic"] = json!("fills");
    send(&mut ws, json!({"op":"BATCH","rid":"batch","entries":[a,b]})).await;
    let check_ack = |ack: Value, rid: &str| {
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], rid, "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["achieved"], "DURABLE", "{ack}");
        assert_eq!(ack["offset"], "1", "{ack}");
    };
    let first = tokio::time::timeout(Duration::from_secs(5), next(&mut ws))
        .await
        .expect("orders ACK while the fills preflight is blocked");
    check_ack(first, "a");
    assert_eq!(blocked.committed_offset(), 0);
    drop(blocked);
    tokio::time::timeout(Duration::from_secs(5), async {
        check_ack(next(&mut ws).await, "b");
        let fence = next(&mut ws).await;
        assert_eq!(fence["rid"], "batch", "{fence}");
        assert_eq!(fence["level"], "RECEIVED", "{fence}");
    })
    .await
    .expect("fills ACK and batch receipt after releasing fills");
    assert_eq!(rt.engine.read().await.committed_offset(), 1);
    assert_eq!(fills.read().await.committed_offset(), 1);
}
