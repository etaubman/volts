//! A promoted session must drain a partial handoff while its peer stays idle.

use std::time::Duration;

use futures_util::SinkExt;
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, timeout_at, Instant};
use tokio_tungstenite::tungstenite::Message;

#[path = "support/node.rs"]
mod node;

use node::{next, send, session, Broker, Ws};

const TOPIC: &str = "bench.ring";
const SID: &str = "only-reader";

fn slot(broker: &Broker) -> Value {
    let stats = broker.get("/admin/v1/stats?topic=bench.ring");
    let topic = &stats["topics"][0];
    assert_eq!(topic["topic"], TOPIC, "{stats}");
    assert_eq!(topic["subscriptionCount"], 1, "{topic}");
    let sub = &topic["subscriptions"][0];
    assert_eq!(sub["sid"], SID);
    assert_eq!(sub["slowClient"]["policy"], "disconnect");
    assert_eq!(sub["slowClient"]["backlogLimit"], 64);
    assert_eq!(sub["slowClient"]["disconnected"], false);
    assert_eq!(sub["dropped"], 0);
    sub.clone()
}

async fn publish_range(writer: &mut Ws, first: u64, last: u64) {
    for n in first..=last {
        let command = json!({
            "op":"PUBLISH", "topic":TOPIC, "rid":format!("p{n}"), "key":format!("k{n}"),
            "data":{"region":"EMEA","status":"WORKING","filled":"0","ordinal":n}
        });
        writer
            .feed(Message::Text(command.to_string()))
            .await
            .unwrap();
    }
    writer.flush().await.unwrap();
    for n in first..=last {
        let ack = next(writer).await.expect("publisher closed before ACK");
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], format!("p{n}"), "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["offset"], n.to_string(), "{ack}");
    }
}

async fn expect_range(reader: &mut Ws, epoch: &Value, dseq: &mut u64, first: u64, last: u64) {
    // One deadline for the entire range. No ping, follow-up publish or admin polling
    // is sent by the client while waiting for the subscriber.
    let deadline = Instant::now() + Duration::from_secs(1);
    for n in first..=last {
        let change = timeout_at(deadline, next(reader))
            .await
            .unwrap_or_else(|_| panic!("promoted session ring stalled at offset {n} of {last}"))
            .expect("subscriber closed before delivery");
        *dseq += 1;
        assert_eq!(change["op"], "UPSERT", "{change}");
        assert_eq!(change["sid"], SID, "{change}");
        assert_eq!(&change["epoch"], epoch, "{change}");
        assert_eq!(change["dseq"], dseq.to_string(), "{change}");
        assert_eq!(change["offset"], n.to_string(), "{change}");
        assert_eq!(change["version"], n.to_string(), "{change}");
        assert_eq!(change["key"], format!("k{n}"), "{change}");
        assert_eq!(change["data"]["ordinal"], n, "{change}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn promoted_ring_delivers_idle_single_and_burst_tail_without_followup() {
    // This integration test binary contains just this one test. The broker reads
    // these switches on startup in its own process.
    std::env::set_var("VOLTS_SESSION_BATCH_HANDOFF", "1");
    std::env::set_var("VOLTS_SESSION_RING_HANDOFF", "1");
    std::env::set_var("VOLTS_SHARED_ORDERED_FANOUT", "0");
    std::env::set_var("VOLTS_SHARED_FANOUT_RANGE_LEASE", "0");
    let broker = Broker::start("session-ring-progress", 38977, 38978, None, &[]);
    let mut writer = session(&broker.ws_url()).await;
    let mut reader = session(&broker.ws_url()).await;

    // Seed one real snapshot row to exercise promotion after the snapshot fence.
    publish_range(&mut writer, 1, 1).await;
    send(
        &mut reader,
        &json!({
            "op":"SUBSCRIBE","rid":"s","sid":SID,"topic":TOPIC,
            "mode":"snapshot_live","delta":false,
            "slowClient":{"policy":"disconnect","backlog":64}
        }),
    )
    .await;
    let accepted = next(&mut reader).await.expect("ACCEPTED");
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    assert_eq!(accepted["rid"], "s");
    let epoch = &accepted["epoch"];
    let mut dseq = 0u64;
    for op in ["SNAPSHOT_BEGIN", "ROWS", "SNAPSHOT_END"] {
        let frame = next(&mut reader).await.expect("complete snapshot");
        dseq += 1;
        assert_eq!(frame["op"], op, "{frame}");
        assert_eq!(frame["sid"], SID);
        assert_eq!(&frame["epoch"], epoch);
        assert_eq!(frame["dseq"], dseq.to_string());
        if op == "ROWS" {
            assert_eq!(frame["rows"][0]["key"], "k1");
            assert_eq!(frame["rows"][0]["version"], "1");
        } else {
            assert_eq!(frame["cut"]["0"], "1");
        }
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let sub = slot(&broker);
        if sub["sessionRingActive"] == true {
            assert_eq!(sub["slowClient"]["catchup"], 0);
            assert_eq!(sub["slowClient"]["backlog"], 0);
            break;
        }
        assert!(Instant::now() < deadline, "ring never promoted: {sub}");
        sleep(Duration::from_millis(10)).await;
    }

    // Exercise a parked reader, a burst crossing the eight-frame target, then
    // another partial batch after the reader has gone idle again.
    for (first, last) in [(2, 2), (3, 13), (14, 16)] {
        sleep(Duration::from_millis(40)).await;
        publish_range(&mut writer, first, last).await;
        expect_range(&mut reader, epoch, &mut dseq, first, last).await;
    }
    assert!(
        timeout(Duration::from_millis(60), next(&mut reader))
            .await
            .is_err(),
        "unexpected delivery or disconnect after the tail"
    );
    let sub = slot(&broker);
    assert_eq!(sub["sessionRingActive"], true, "{sub}");
    assert_eq!(sub["queueDepth"], 0, "{sub}");
    assert_eq!(sub["slowClient"]["backlog"], 0, "{sub}");
    drop((writer, reader));
    broker.stop();
}
