//! What a sync-ack confirmation means, driven by a scripted replica: only a replica that
//! journals the topic can confirm, only its `written` offset does, and losing it before that
//! point is reported instead of acknowledged.

use std::time::Duration;

use serde_json::{json, Value};

#[path = "support/scripted_replica.rs"]
mod scripted_replica;
use scripted_replica::{client, next, open, primary, publish, replica, send, Ws};

async fn entries_through(ws: &mut Ws) -> u64 {
    let batch = next(ws, "REPL_ENTRIES").await;
    batch["entries"].as_array().unwrap().last().unwrap()["offset"]
        .as_u64()
        .unwrap()
}

#[tokio::test]
async fn a_replica_that_does_not_journal_the_topic_is_refused_and_confirms_nothing() {
    let p = primary(Some(Duration::from_secs(30))).await;
    let mut c = client(&p).await;
    for durable in [Some(false), None] {
        let mut r = replica(&p, durable).await;
        let refusal = next(&mut r, "REPL_ERROR").await;
        assert_eq!(refusal["code"], "REPLICA_NOT_DURABLE", "{refusal}");
        // It still claims to have everything.
        send(
            &mut r,
            json!({"op": "REPL_ACK", "topic": "orders", "offset": 99, "written": 99}),
        )
        .await;
        // Refused replicas do not count as connected, so the writer hears at once.
        publish(&mut c, "K1").await;
        let reply = next(&mut c, "ERROR").await;
        assert_eq!(reply["code"], "REPLICATION_TIMEOUT", "{reply}");
        assert_eq!(p.rt.replication.status()["replicasConnected"], 0);
    }
}

#[tokio::test]
async fn only_the_written_offset_confirms_and_status_keeps_the_levels_apart() {
    let p = primary(Some(Duration::from_secs(30))).await;
    let mut c = client(&p).await;
    let mut r = replica(&p, Some(true)).await;
    while p.rt.replication.status()["replicasConnected"] != 1 {
        tokio::task::yield_now().await;
    }
    publish(&mut c, "K1").await;
    let offset = entries_through(&mut r).await;

    // Applied in the replica's memory only: not a confirmation.
    let report = |written: u64, synced: u64| {
        json!({"op": "REPL_ACK", "topic": "orders", "offset": offset,
            "written": written, "synced": synced})
    };
    send(&mut r, report(offset - 1, 0)).await;
    loop {
        let status = p.rt.replication.status();
        let seen = &status["replicas"][0]["topics"]["orders"];
        if seen["applied"] == offset {
            assert_eq!(seen["written"], offset - 1);
            assert_eq!(status["syncAck"]["level"], "written");
            assert_eq!(status["syncAck"]["requiredReplicas"], 1);
            assert_eq!(status["syncAck"]["confirmedBatches"], 0);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), next(&mut c, "ACK"))
            .await
            .is_err(),
        "no reply while the entry is only applied"
    );

    // Written, not synced: confirmed.
    send(&mut r, report(offset, 0)).await;
    let ack = next(&mut c, "ACK").await;
    assert_eq!(ack["level"], "APPLIED");
    assert_eq!(ack["offset"], offset.to_string());
}

#[tokio::test]
async fn losing_the_replica_before_it_confirms_is_reported_not_acknowledged() {
    let p = primary(Some(Duration::from_millis(300))).await;
    let mut c = client(&p).await;
    let mut r = replica(&p, Some(true)).await;
    while p.rt.replication.status()["replicasConnected"] != 1 {
        tokio::task::yield_now().await;
    }
    publish(&mut c, "K1").await;
    let offset = entries_through(&mut r).await;
    drop(r);
    let reply = next(&mut c, "ERROR").await;
    assert_eq!(reply["code"], "REPLICATION_TIMEOUT");
    assert_eq!(reply["offset"], offset.to_string(), "committed locally");

    // A replica that comes back holding the entry confirms it by where it resumes.
    let mut back = open(&p.stream_url).await;
    next(&mut back, "REPL_HELLO").await;
    send(
        &mut back,
        json!({"op": "REPL_FROM", "topic": "orders", "after": offset, "durable": true}),
    )
    .await;
    while p.rt.replication.status()["replicas"][0]["topics"]["orders"]["written"] != offset {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_session_waiting_for_a_replica_still_receives_live_frames() {
    let p = primary(Some(Duration::from_secs(30))).await;
    let mut r = replica(&p, Some(true)).await;
    let mut trader = client(&p).await;
    send(
        &mut trader,
        json!({"op": "SUBSCRIBE", "rid": "s", "sid": "fills", "topic": "td.executions"}),
    )
    .await;
    next(&mut trader, "SNAPSHOT_END").await;

    publish(&mut trader, "K1").await;
    let offset = entries_through(&mut r).await;
    let mut venue = client(&p).await;
    send(
        &mut venue,
        json!({"op": "PUBLISH", "rid": "e", "topic": "td.executions", "key": "E1",
            "data": {"qty": "1"}}),
    )
    .await;
    assert_eq!(next(&mut trader, "UPSERT").await["key"], "E1");

    send(
        &mut r,
        json!({"op": "REPL_ACK", "topic": "orders", "offset": offset, "written": offset}),
    )
    .await;
    assert_eq!(next(&mut trader, "ACK").await["rid"], "K1");
}

#[tokio::test]
async fn bookmark_changes_go_only_to_replicas_that_take_them() {
    for takes_changes in [true, false] {
        let p = primary(Some(Duration::from_secs(30))).await;
        let mut r = replica(&p, Some(true)).await;
        next(&mut r, "REPL_BOOKMARKS").await;
        let mut c = client(&p).await;
        let ack = |version: &Value| {
            let mut ack = json!({"op": "REPL_BOOKMARKS_ACK", "version": version});
            if takes_changes {
                ack["changes"] = json!(true);
            }
            ack
        };
        send(&mut r, ack(&json!(0))).await;
        let mut held = 0;
        for name in ["risk", "pnl"] {
            send(
                &mut c,
                json!({"op": "BOOKMARK_ACK", "rid": name, "topic": "orders", "name": name,
                    "bookmark": "0"}),
            )
            .await;
            let expected = if takes_changes {
                "REPL_BOOKMARK_CHANGES"
            } else {
                "REPL_BOOKMARKS"
            };
            let update = next(&mut r, expected).await;
            let names: Vec<_> = update["topics"]["orders"]
                .as_object()
                .unwrap()
                .keys()
                .collect();
            if takes_changes {
                assert_eq!(update["since"], held);
                assert_eq!(names, [name]);
            } else {
                assert!(update.get("since").is_none());
                assert!(names.contains(&&name.to_string()));
                assert_eq!(names.len() as u64, held + 1);
            }
            held = update["version"].as_u64().unwrap();
            send(&mut r, ack(&update["version"])).await;
            assert_eq!(next(&mut c, "ACK").await["level"], "PERSISTED");
        }
    }
}
