//! P09 fairness, cancellation and protected delivery for commit-wake DX streams.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig};
use volts_policy::{PrincipalSpec, Revocation, Role};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..DeskPerformanceConfig::default()
        },
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_matching(ws, |v| v.get("rid") == req.get("rid")).await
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

async fn connect(url: &str, caps: Vec<&str>, token: Option<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let mut hello =
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p09","capabilities":caps});
    if let Some(token) = token {
        hello["token"] = json!(token);
    }
    let welcome = call(&mut ws, hello).await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

#[tokio::test]
async fn p09_ac1_fills_stay_ordered_and_edits_complete_under_quote_flood() {
    let (_rt, url) = with_settings(BrokerConfig::default()).await;
    let mut writer = connect(&url, vec![], None).await;
    let mut app = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_live_query_v1",
            "dx_viewport_v1",
            "dx_changefeed_v1",
        ],
        None,
    )
    .await;
    assert_eq!(
        call(
            &mut app,
            json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":{"limit":2}}),
        )
        .await["op"],
        "ACCEPTED"
    );
    loop {
        let frame = next_matching(&mut app, |_| true).await;
        if frame["op"] == "SNAPSHOT_END" {
            break;
        }
    }
    assert_eq!(
        call(
            &mut app,
            json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"fills","topic":"orders","includeAfter":true}),
        )
        .await["op"],
        "ACCEPTED"
    );
    for n in 1..=40 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("q{n}"),"topic":"orders","key":format!("k{n}"),"data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    app.send(Message::Text(
        json!({"op":"MODIFY_VIEWPORT","rid":"edit","subId":"desk","expectedRevision":1,"offset":0,"limit":2}).to_string(),
    ))
    .await
    .unwrap();
    let started = Instant::now();
    let mut offsets = Vec::new();
    let mut edited = false;
    while offsets.len() < 20 || !edited {
        let frame = next_matching(&mut app, |_| true).await;
        if frame["op"] == "ACK" && frame["rid"] == "edit" {
            edited = true;
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "edit missed its deadline"
            );
        }
        if frame["op"] == "CHANGE" {
            offsets.push(frame["offset"].as_str().unwrap().parse::<u64>().unwrap());
        }
        if started.elapsed() > Duration::from_secs(4) {
            panic!("timed out waiting for fills and edit; offsets={offsets:?} edited={edited}");
        }
    }
    for pair in offsets.windows(2) {
        assert!(pair[1] > pair[0], "fill offsets {offsets:?}");
    }
}

#[tokio::test]
async fn p09_ac2_revocation_stops_newly_forbidden_delivery() {
    let (rt, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![PrincipalSpec {
            id: "trader".into(),
            tenant: "D".into(),
            roles: vec![Role::Reader],
            topics: vec!["orders".into()],
            tokens: vec!["desk-user".into()],
            token_sha256: vec![],
        }]),
        ..BrokerConfig::default()
    })
    .await;
    let mut view = connect(
        &url,
        vec!["dx_extensions_v1", "dx_changefeed_v1"],
        Some("desk-user"),
    )
    .await;
    assert_eq!(
        call(
            &mut view,
            json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"fills","topic":"orders","includeAfter":true}),
        )
        .await["op"],
        "ACCEPTED"
    );
    let revoke = rt.auth.change("auth.revoked", json!({}), |auth| {
        auth.revoke(&Revocation::Topic {
            principal: "trader".into(),
            topic: "orders".into(),
        })
    });
    let report = tokio::time::timeout(Duration::from_secs(5), revoke)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report["enforced"], true);
    {
        let mut engine = rt.engine.write().await;
        engine
            .publish("secret".into(), Some(json!({"qty": 9})), false, None, "w")
            .unwrap();
    }
    let mut saw_forbidden = false;
    let mut released = false;
    for _ in 0..12 {
        match tokio::time::timeout(
            Duration::from_millis(400),
            next_matching(&mut view, |_| true),
        )
        .await
        {
            Ok(frame) => {
                if frame["op"] == "CHANGE" && frame["key"] == "secret" {
                    saw_forbidden = true;
                }
                if frame["op"] == "END" || frame["code"] == "POLICY_CHANGED" {
                    released = true;
                    break;
                }
            }
            Err(_) => break,
        }
    }
    assert!(
        !saw_forbidden,
        "forbidden fill crossed the revocation barrier"
    );
    assert!(released, "held work did not release after revocation");
}

#[tokio::test]
async fn p09_ac3_paused_socket_does_not_stall_other_sessions() {
    let (_rt, url) = with_settings(BrokerConfig::default()).await;
    let mut writer = connect(&url, vec![], None).await;
    let mut live = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"], None).await;
    let mut paused = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"], None).await;
    for feed in [&mut live, &mut paused] {
        assert_eq!(
            call(
                feed,
                json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
            )
            .await["op"],
            "ACCEPTED"
        );
    }
    for n in 1..=8 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("w{n}"),"topic":"orders","key":format!("k{n}"),"data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        let change = next_matching(&mut live, |v| v["op"] == "CHANGE").await;
        assert_eq!(change["key"], format!("k{n}"));
    }
    let resumed = next_matching(&mut paused, |v| v["op"] == "CHANGE" || v["op"] == "END").await;
    assert!(
        resumed["op"] == "CHANGE" || resumed["op"] == "END",
        "{resumed}"
    );
}
