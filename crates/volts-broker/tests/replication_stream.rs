//! What a primary sends its replicas: batch sizes, turns between topics, independence between
//! replicas and the order of entries and bookmarks. The replicas never acknowledge anything.

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;
use volts_storage::format::JournalEntry;

#[path = "support/scripted_replica.rs"]
mod scripted_replica;
use scripted_replica::{client, next, open, primary, send, Primary, Ws};

async fn write(p: &Primary, topic: &str, entries: u64, pad: usize) {
    let engine = p.rt.topics.engine_for(Some(topic)).await.unwrap();
    let pad = "p".repeat(pad);
    for chunk in 0..entries.div_ceil(500) {
        let mut eng = engine.write().await;
        for i in (chunk * 500 + 1)..=entries.min(chunk * 500 + 500) {
            let data = json!({"i": i, "price": 1.10, "pad": pad});
            let key = format!("k{}", i % 50);
            eng.publish(key, Some(data), false, None, "w").unwrap();
        }
    }
}

async fn follow(p: &Primary, topics: &[&str]) -> Ws {
    let mut ws = open(&p.stream_url).await;
    next(&mut ws, "REPL_HELLO").await;
    for topic in topics {
        send(
            &mut ws,
            json!({"op": "REPL_FROM", "topic": topic, "after": 0, "durable": true}),
        )
        .await;
    }
    ws
}

/// Entry offsets per message until every topic was sent through `until`.
async fn batches(ws: &mut Ws, until: &[(&str, u64)]) -> Vec<(String, Vec<u64>)> {
    let mut left: BTreeMap<_, _> = until.iter().copied().collect();
    let mut out = Vec::new();
    while !left.is_empty() {
        let msg = next(ws, "REPL_ENTRIES").await;
        let topic = msg["topic"].as_str().unwrap().to_string();
        let entries: Vec<JournalEntry> = serde_json::from_value(msg["entries"].clone()).unwrap();
        let offsets: Vec<u64> = entries.iter().map(|e| e.offset).collect();
        if left.get(topic.as_str()) == offsets.last() {
            left.remove(topic.as_str());
        }
        out.push((topic, offsets));
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_acknowledges_nothing_is_sent_everything_in_full_batches() {
    for entries in [1_000, 5_000, 60_000] {
        let p = primary(None).await;
        write(&p, "orders", entries, 0).await;
        let mut r = follow(&p, &["orders"]).await;
        let sent = batches(&mut r, &[("orders", entries)]).await;
        let (_, full) = sent.split_last().unwrap();
        assert!(full.iter().all(|(_, o)| o.len() == 2_048), "{entries}");
        let offsets: Vec<u64> = sent.into_iter().flat_map(|(_, o)| o).collect();
        assert_eq!(offsets, (1..=entries).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entries_are_sent_as_they_were_journaled() {
    let p = primary(None).await;
    write(&p, "orders", 300, 10).await;
    let dir = p.rt.engine.read().await.wal_dir().unwrap();
    let mut journaled = Vec::new();
    volts_storage::journal::scan_entries_after(&dir, 0, 300, |e| {
        journaled.push(e);
        true
    })
    .unwrap();
    let mut r = follow(&p, &["orders"]).await;
    let mut received: Vec<JournalEntry> = Vec::new();
    while received.len() < 300 {
        let mut msg = next(&mut r, "REPL_ENTRIES").await;
        assert!(msg["epoch"].is_u64());
        let entries: Vec<JournalEntry> = serde_json::from_value(msg["entries"].take()).unwrap();
        received.extend(entries);
    }
    assert_eq!(received, journaled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_with_large_documents_shares_the_connection() {
    let p = primary(None).await;
    write(&p, "documents", 3_000, 20_000).await;
    write(&p, "orders", 6_000, 0).await;
    let mut r = follow(&p, &["documents", "orders"]).await;
    let sent = batches(&mut r, &[("documents", 3_000), ("orders", 6_000)]).await;
    for (topic, offsets) in &sent {
        // 8 MiB of 20 kB documents.
        assert!(
            topic != "documents" || offsets.len() < 420,
            "{}",
            offsets.len()
        );
    }
    let last = |topic: &str| sent.iter().rposition(|(t, _)| t == topic).unwrap();
    assert!(
        last("orders") < last("documents"),
        "the small topic waited for the large one"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_stops_reading_does_not_hold_up_another() {
    let p = primary(Some(Duration::from_secs(1))).await;
    write(&p, "orders", 4_000, 20_000).await;
    let _stuck = follow(&p, &["orders"]).await;
    while p.rt.replication.status()["replicasConnected"] != 1 {
        tokio::task::yield_now().await;
    }
    let mut fast = follow(&p, &["orders"]).await;
    batches(&mut fast, &[("orders", 4_000)]).await;
    let mut c = client(&p).await;
    scripted_replica::publish(&mut c, "live").await;
    batches(&mut fast, &[("orders", 4_001)]).await;

    let progress = || {
        let status = p.rt.replication.status();
        let of = |i: usize, field: &str| {
            status["replicas"][i]["topics"]["orders"][field]
                .as_u64()
                .unwrap()
        };
        [0, 1].map(|i| {
            (
                of(i, "unsentEntries"),
                of(i, "sent"),
                of(i, "unconfirmedEntries"),
            )
        })
    };
    // The status follows the send that `batches` already saw.
    while progress()[1].0 != 0 {
        tokio::task::yield_now().await;
    }
    let [stuck, fast] = progress();
    assert!(stuck.0 > 1_000, "{stuck:?}");
    assert_eq!(stuck.0 + stuck.1, 4_001);
    assert_eq!(fast, (0, 4_001, 4_001), "sent, and never confirmed");
    assert_eq!(
        p.rt.replication.lag_entries_max(),
        4_001,
        "lag is head minus acknowledged offset, not what is left to send"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bookmark_follows_the_entries_it_covers() {
    let p = primary(None).await;
    write(&p, "orders", 20_000, 200).await;
    let mut c = client(&p).await;
    send(
        &mut c,
        json!({"op": "BOOKMARK_ACK", "rid": "b", "topic": "orders", "name": "risk",
            "bookmark": "20000"}),
    )
    .await;
    assert_eq!(next(&mut c, "ACK").await["bookmark"], "20000");
    let mut r = follow(&p, &["orders"]).await;
    let mut sent = 0;
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), r.next()).await;
        let Message::Text(t) = msg.expect("a message within 10 s").unwrap().unwrap() else {
            continue;
        };
        let v: Value = serde_json::from_str(&t).unwrap();
        match v["op"].as_str().unwrap() {
            "REPL_ENTRIES" => {
                let entries = v["entries"].as_array().unwrap();
                sent = entries.last().unwrap()["offset"].as_u64().unwrap();
            }
            "REPL_BOOKMARKS" => {
                assert_eq!(v["topics"]["orders"]["risk"]["offset"], 20_000);
                assert_eq!(sent, 20_000);
                return;
            }
            _ => {}
        }
    }
}
