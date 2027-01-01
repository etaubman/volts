//! P08 event-driven exact DX drain. Default brokers keep the 20 ms poll.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: "127.0.0.1:0".parse().unwrap(),
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws_on(listener, ws_state).await }
    });

    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn wake_broker() -> (Arc<BrokerRuntime>, String) {
    with_settings(BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_matching(ws, |v| v["rid"] == req["rid"]).await
}

async fn next_matching(ws: &mut Ws, mut pred: impl FnMut(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" && pred(&v) {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

async fn connect(url: &str, caps: Vec<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p08","capabilities":caps}),
    )
    .await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

async fn drain_snapshot(ws: &mut Ws) {
    loop {
        let frame = next_matching(ws, |_| true).await;
        if frame["op"] == "SNAPSHOT_END" {
            return;
        }
        if frame["op"] == "ACCEPTED" {
            continue;
        }
    }
}

#[tokio::test]
async fn default_broker_keeps_polling_and_wake_switch_stays_off() {
    let config = BrokerConfig::default();
    assert!(!config.desk_performance.dx_commit_wake);
}

#[tokio::test]
async fn p08_ac1_backlog_drains_without_another_commit_or_timer() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let accepted = call(
        &mut feed,
        json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    tokio::time::pause();
    for n in 1..=129 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("w{n}"),"topic":"orders","key":format!("k{n}"),"data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(5);
    while seen.len() < 129 {
        let frame =
            tokio::time::timeout_at(deadline, next_matching(&mut feed, |v| v["op"] == "CHANGE"))
                .await
                .expect("drain stalled without a timer or later commit");
        seen.push(frame["key"].as_str().unwrap().to_string());
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 129);
}

#[tokio::test]
async fn p08_ac2_final_update_arrives_with_virtual_time_frozen() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    assert_eq!(
        call(
            &mut feed,
            json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
        )
        .await["op"],
        "ACCEPTED"
    );
    tokio::time::pause();
    let ack = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"w","topic":"orders","key":"last","data":{"qty":1}}),
    )
    .await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    let change = tokio::time::timeout(
        Duration::from_millis(5),
        next_matching(&mut feed, |v| v["op"] == "CHANGE"),
    )
    .await
    .expect("last event waited on the 20 ms clock");
    assert_eq!(change["key"], "last");
    let extra =
        tokio::time::timeout(Duration::from_millis(5), next_matching(&mut feed, |_| true)).await;
    assert!(extra.is_err(), "duplicate or unexpected frame {extra:?}");
}

#[tokio::test]
async fn p08_ac3_retention_gap_does_not_skip_a_missing_before_image() {
    let (_rt, url) = with_settings(BrokerConfig {
        volatile_retention_entries: 8,
        sow_max_keys: 8,
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await;
    let mut writer = connect(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    let first = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"w1","topic":"orders","key":"k","data":{"qty":1}}),
    )
    .await;
    assert_eq!(first["level"], "APPLIED", "{first}");
    let at = call(
        &mut writer,
        json!({"op":"GET","rid":"g","topic":"orders","key":"k"}),
    )
    .await;
    for n in 2..=24 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("w{n}"),"topic":"orders","key":"k","data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let reply = call(
        &mut feed,
        json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","after":at["cut"],"includeBefore":true,"includeAfter":true}),
    )
    .await;
    let code = reply["code"]
        .as_str()
        .or(reply["reason"].as_str())
        .unwrap_or("");
    assert!(
        reply["op"] == "ERROR" || reply["op"] == "END",
        "expected history failure, got {reply}"
    );
    assert!(
        matches!(
            code,
            "HISTORY_UNAVAILABLE" | "CURSOR_EXPIRED" | "CLOSED" | ""
        ),
        "{reply}"
    );
    assert_ne!(reply["op"], "ACCEPTED", "{reply}");
}

#[tokio::test]
async fn wake_query_edit_still_completes() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    for (k, n) in [("A", 1), ("B", 2)] {
        call(
            &mut writer,
            json!({"op":"PUBLISH","rid":k,"topic":"orders","key":k,"data":{"qty":n}}),
        )
        .await;
    }
    let mut app = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_viewport_v1"],
    )
    .await;
    let accepted = call(
        &mut app,
        json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":{"limit":2}}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    drain_snapshot(&mut app).await;
    let edit = call(
        &mut app,
        json!({"op":"MODIFY_VIEWPORT","rid":"w","subId":"desk","expectedRevision":1,"offset":1,"limit":1}),
    )
    .await;
    assert_eq!(edit["op"], "ACK", "{edit}");
}

async fn audit(url: &str) -> Ws {
    let mut ws = connect(url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let reply = call(
        &mut ws,
        json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
    ).await;
    assert_eq!(reply["op"], "ACCEPTED", "{reply}");
    ws
}

async fn exact(ws: &mut Ws, n: usize) {
    exact_offset(ws, n, n).await;
}

async fn exact_offset(ws: &mut Ws, n: usize, offset: usize) {
    let msg = next_matching(ws, |_| true).await;
    assert_eq!(msg["op"], "CHANGE", "{msg}");
    assert_eq!(msg["offset"], offset.to_string());
    assert_eq!(msg["key"], format!("k{n}"));
    assert_eq!(msg["after"]["data"]["qty"], n);
}

#[tokio::test]
async fn q06_02_change_between_head_check_and_first_poll_is_retained() {
    let (rt, url) = wake_broker().await;
    let mut feed = audit(&url).await;
    let mut owner = rt.engine.write().await;
    let (mut wake, initial) = owner.register_commit_wake();
    assert_eq!(wake.mark_seen(), initial);
    assert_eq!(owner.committed_offset(), initial.head);
    let pending = wake.changed();
    owner
        .publish("k1".into(), Some(json!({"qty":1})), false, None, "p")
        .unwrap();
    // No poll of the changed future occurred until after publication.
    assert_eq!(pending.now_or_never().unwrap().unwrap().head, 1);
    assert!(!wake.has_changed());
    drop(owner);
    tokio::time::pause();
    tokio::time::timeout(Duration::from_millis(5), exact(&mut feed, 1))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(5), next_matching(&mut feed, |_| true))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn q06_03_silent_tail_drains_in_order_across_slice_boundaries() {
    for count in [63, 64, 65, 127, 128, 129] {
        let (rt, url) = wake_broker().await;
        let mut feed = audit(&url).await;
        // The worker cannot drain any prefix while the write guard is held.
        let mut owner = rt.engine.write().await;
        for n in 1..=count {
            owner
                .publish(format!("k{n}"), Some(json!({"qty":n})), false, None, "p")
                .unwrap();
        }
        assert_eq!(owner.committed_offset(), count as u64);
        drop(owner);
        tokio::time::pause();
        tokio::time::timeout(Duration::from_millis(5), async {
            for n in 1..=count {
                exact(&mut feed, n).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("stalled with {count} events"));
        assert!(
            tokio::time::timeout(Duration::from_millis(5), next_matching(&mut feed, |_| true))
                .await
                .is_err()
        );
        tokio::time::resume();
    }
}

#[tokio::test]
async fn q06_04_transaction_crossing_the_slice_is_one_complete_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (_rt, url) = with_settings(BrokerConfig {
        transactions: true,
        data_dir: Some(dir.path().to_owned()),
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let mut writer = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "strict_receipt",
            "dx_read_v1",
            "dx_txn_v1",
        ],
    )
    .await;
    let mut start = Value::Null;
    for n in 0..=63 {
        let ack=call(&mut writer,json!({"op":"PUBLISH","rid":"p","topic":"orders","receipt":"DURABLE","key":format!("k{n}"),"data":{"qty":n}})).await;
        assert_eq!(ack["achieved"], "DURABLE", "{ack}");
        if n == 0 {
            start = call(
                &mut writer,
                json!({"op":"GET","rid":"g","topic":"orders","key":"k0"}),
            )
            .await["cut"]
                .clone();
            assert_eq!(start["offset"], "1");
        }
    }
    let entries = (64..=66)
        .map(|n| json!({"kind":"put","key":format!("k{n}"),"data":{"qty":n}}))
        .collect::<Vec<_>>();
    let committed=call(&mut writer,json!({"op":"TRANSACT","rid":"t","topic":"orders","producerId":"p","producerSeq":"1","txnId":"three","receipt":"local-durable","entries":entries})).await;
    assert_eq!(committed["cut"]["offset"], "67", "{committed}");
    let mut feed = connect(
        &url,
        vec!["dx_extensions_v1", "dx_changefeed_v1", "dx_txn_v1"],
    )
    .await;
    let sub=call(&mut feed,json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","after":start,"includeAfter":true})).await;
    assert_eq!(sub["op"], "ACCEPTED", "{sub}");
    for n in 1..=63 {
        exact_offset(&mut feed, n, n + 1).await;
    }
    let begin = next_matching(&mut feed, |_| true).await;
    assert_eq!(begin["op"], "TXN_BEGIN", "{begin}");
    assert_eq!(begin["txnId"], "three");
    for n in 64..=66 {
        exact_offset(&mut feed, n, n + 1).await;
    }
    let end = next_matching(&mut feed, |_| true).await;
    assert_eq!(end["op"], "TXN_END", "{end}");
    assert_eq!(end["cut"], committed["cut"]);
}

#[tokio::test]
async fn q06_05_generation_change_before_edit_forces_recovery() {
    let (rt, url) = wake_broker().await;
    let mut app = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_viewport_v1"],
    )
    .await;
    let accepted = call(
        &mut app,
        json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":{"limit":2}}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED");
    drain_snapshot(&mut app).await;
    let mut owner = rt.engine.write().await;
    owner.bump_generation("replacement".into());
    app.send(Message::Text(json!({"op":"MODIFY_VIEWPORT","rid":"w","subId":"desk","expectedRevision":1,"offset":1,"limit":1}).to_string())).await.unwrap();
    drop(owner);
    let first = next_matching(&mut app, |_| true).await;
    assert_eq!(first["op"], "END", "{first}");
    assert_eq!(first["reason"], "HISTORY_UNAVAILABLE", "{first}");
    assert_eq!(first["epoch"], accepted["epoch"]);
}

#[tokio::test]
async fn q06_06_idle_receiver_terminates_and_same_topic_reopens() {
    let (rt, url) = wake_broker().await;
    let mut feed = audit(&url).await;
    let mut owner = rt.engine.write().await;
    let (mut old, initial) = owner.register_commit_wake();
    let mut idle = Box::pin(old.changed());
    assert!(idle.as_mut().now_or_never().is_none());
    owner.bump_generation("replacement".into());
    let (mut new, head) = owner.register_commit_wake();
    assert_eq!(head.generation, "replacement");
    assert_eq!(head.incarnation, initial.incarnation + 1);
    assert!(idle.now_or_never().unwrap().unwrap().invalidated);
    assert!(old.changed().now_or_never().unwrap().is_err());
    drop(owner);
    let end = next_matching(&mut feed, |_| true).await;
    // An idle feed has sent no sequenced rows. Its terminal fault is
    // correlated to the opening request instead of a delivery epoch.
    assert_eq!(end["op"], "ERROR", "{end}");
    assert_eq!(end["rid"], "c");
    assert_eq!(end["code"], "HISTORY_UNAVAILABLE");
    let mut reopened = audit(&url).await;
    rt.engine
        .write()
        .await
        .publish("k1".into(), Some(json!({"qty":1})), false, None, "p")
        .unwrap();
    let next = new.changed().now_or_never().unwrap().unwrap();
    assert_eq!((next.incarnation, next.head), (head.incarnation, 1));
    exact(&mut reopened, 1).await;
}
