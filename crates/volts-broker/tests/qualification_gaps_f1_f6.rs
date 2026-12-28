//! Mandatory regressions for release qualification gaps F1–F6 (issue #4).

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_model::{OrderRow, StateMutation};
use volts_storage::partition::generation_from_str;
use volts_storage::queue::QueueItem;
use volts_storage::work_queue::{WorkQueue, WorkQueueConfig};
use volts_storage::DurablePartition;

#[path = "support/node.rs"]
mod node;

use node::{next, session, Broker};

// --- F1: checkpoint body tamper must not be served ---------------------------------

#[test]
fn f1_tampered_checkpoint_body_is_refused_not_served() {
    let dir = TempDir::new().unwrap();
    let gen = generation_from_str("f1-gap");
    let mut part = DurablePartition::open(dir.path(), gen).unwrap();
    for i in 0..15u64 {
        let row = OrderRow {
            key: format!("k{i}"),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(i as i64),
        };
        part.durable_write(StateMutation::Replace(row), "w", 1, i + 1, i, i)
            .unwrap();
    }
    let good_digest = part.state_digest();
    let cut = part.checkpoint(2).unwrap();
    let cp = dir.path().join(format!("checkpoint-{cut}.snap"));
    let mut bytes = std::fs::read(&cp).unwrap();
    // Flip one payload byte inside the JSON body (footer CRC alone does not cover it).
    let magic = b"VSNP";
    let body_start = magic.len() + 4 + 8;
    bytes[body_start + 40] ^= 0x01;
    std::fs::write(&cp, &bytes).unwrap();
    drop(part);

    let reopened = DurablePartition::open(dir.path(), gen).unwrap();
    assert_eq!(
        reopened.state_digest(),
        good_digest,
        "prefix must be rebuilt from the WAL, not the tampered snapshot"
    );
    assert_ne!(
        reopened.recovery_status,
        format!("restored_checkpoint_{cut}"),
        "tampered checkpoint at {cut} must not be trusted"
    );
}

// --- F2: strict DURABLE receipt must not answer WRITTEN only -----------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f2_strict_durable_publish_waits_for_durable_achieved() {
    let dir = TempDir::new().unwrap();
    std::env::set_var("VOLTS_WAL_SYNC_MODE", "background");
    let broker = Broker::start("broker", 38720, 38820, Some(dir.path()), &[]);
    let url = broker.ws_url();
    let (mut ws, _) = connect_async(&url).await.unwrap();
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
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"p","topic":"orders","key":"K",
            "data":{"region":"EMEA","status":"WORKING"},"receipt":"DURABLE"
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let ack: Value = loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == "p" {
            break v;
        }
    };
    assert_eq!(ack["op"], "ACK");
    assert_eq!(
        ack["achieved"].as_str(),
        Some("DURABLE"),
        "strict client must not get WRITTEN-only acknowledgement: {ack}"
    );
    broker.stop();
    std::env::remove_var("VOLTS_WAL_SYNC_MODE");
}

// --- F3: retry identity binds payload, not only key --------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f3_conflicting_producer_retry_is_rejected() {
    let dir = TempDir::new().unwrap();
    let broker = Broker::start("broker", 38730, 38830, Some(dir.path()), &[]);
    let mut ws = session(&broker.ws_url()).await;
    let first = json!({"op":"PUBLISH","rid":"a","topic":"orders","key":"K",
        "producerId":"P","producerSeq":1,
        "data":{"region":"EMEA","status":"WORKING","filled":"1"}});
    let second = json!({"op":"PUBLISH","rid":"b","topic":"orders","key":"K",
        "producerId":"P","producerSeq":1,
        "data":{"region":"EMEA","status":"WORKING","filled":"99"}});
    for frame in [first, second.clone()] {
        ws.send(Message::Text(frame.to_string())).await.unwrap();
    }
    let first_ack = next(&mut ws).await.expect("first publish reply");
    assert_eq!(first_ack["op"], "ACK", "{first_ack}");
    assert_eq!(first_ack["rid"], "a");
    let conflict = next(&mut ws).await.expect("conflicting retry reply");
    assert_eq!(
        conflict["code"], "SEQUENCE_CONFLICT",
        "changed payload with same producer identity must conflict: {conflict}"
    );
    broker.stop();

    let broker = Broker::start("broker", 38731, 38831, Some(dir.path()), &[]);
    let mut ws = session(&broker.ws_url()).await;
    ws.send(Message::Text(second.to_string())).await.unwrap();
    let v = next(&mut ws).await.expect("post-restart conflict reply");
    assert_eq!(
        v["code"], "SEQUENCE_CONFLICT",
        "conflict must survive restart: {v}"
    );
    broker.stop();
}

// --- F4: invalid expectedVersion is rejected on fast path --------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn f4_invalid_expected_version_on_fast_publish_is_rejected() {
    let broker = Broker::start("broker", 38740, 38840, None, &[]);
    let (mut ws, _) = connect_async(&broker.ws_url()).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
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
    ws.send(Message::Text(
        json!({
            "op":"PUBLISH","rid":"p","topic":"orders","key":"K",
            "expectedVersion":"not-a-number",
            "data":{"region":"EMEA","status":"WORKING"}
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let err: Value = loop {
        let t = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&t).unwrap();
        if v["rid"] == "p" {
            break v;
        }
    };
    assert_eq!(err["op"], "ERROR");
    assert_eq!(err["code"], "BAD_SCHEMA");
    broker.stop();
}

// --- F5: queue recovery delivers eligible backlog ----------------------------------

#[test]
fn f5_queue_recovery_restores_pending_items() {
    let cfg = WorkQueueConfig::default();
    let mut q = WorkQueue::new(cfg.clone());
    let now = 1_000_000_000u64;
    for i in 0..3u64 {
        q.enqueue(QueueItem {
            id: format!("item-{i}"),
            queue: "work".into(),
            priority: 0,
            enqueue_offset: i,
            eligible_at_ns: now,
            payload_digest: format!("d{i}"),
            attempts: 0,
        });
    }
    let snap = q.snapshot();
    let mut restored = WorkQueue::restore(snap, cfg);
    let delivered = restored.receive("c", 1, now, 10);
    assert_eq!(delivered.len(), 3, "eligible backlog must survive restore");
    assert!(restored.reconcile(3));
}

// --- B2: lease renewal must dirty durable service snapshot skip --------------

#[test]
fn b2_renewed_lease_deadline_survives_snapshot_round_trip() {
    let cfg = WorkQueueConfig {
        visibility_timeout_ns: 10,
        max_attempts: 2,
        dlq_name: "dlq".into(),
    };
    let mut q = WorkQueue::new(cfg.clone());
    let item = QueueItem {
        id: "job".into(),
        queue: "q".into(),
        priority: 0,
        enqueue_offset: 1,
        eligible_at_ns: 0,
        payload_digest: "job".into(),
        attempts: 0,
    };
    q.enqueue(item);
    let lease = q.receive("worker", 1, 0, 1).remove(0);
    let snap_claimed = q.snapshot();
    assert!(q.renew_lease("worker", "job", lease.nonce, 5));
    let snap_renewed = q.snapshot();
    assert!(
        snap_renewed.mutation_epoch > snap_claimed.mutation_epoch,
        "renew must advance mutation_epoch for snapshot skip"
    );
    let mut stale = WorkQueue::restore(snap_claimed, cfg.clone());
    stale.expire_leases(12);
    assert_eq!(
        stale.receive("worker", 2, 12, 1).len(),
        1,
        "persisting without renewal must allow early redelivery"
    );
    let mut fresh = WorkQueue::restore(snap_renewed, cfg);
    fresh.expire_leases(12);
    assert!(
        fresh.receive("worker", 2, 12, 1).is_empty(),
        "persisted renewal must extend the visibility deadline"
    );
}
