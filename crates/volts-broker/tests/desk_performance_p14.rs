//! P14 shared-plan identity and shadow registry. Private query output stays authoritative.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig, ReadFields};
use volts_policy::{PrincipalSpec, Role};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn shadow_config() -> DeskPerformanceConfig {
    DeskPerformanceConfig {
        dx_commit_wake: true,
        dx_share_plans: true,
        dx_plan_shadow: true,
        ..DeskPerformanceConfig::default()
    }
}

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready.clone(), None);
        async move { rt.run_ws(state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready, None);
        async move { rt.run_admin(state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"), port + 1)
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_matching(ws, req["rid"].as_str()).await
}

async fn next_matching(ws: &mut Ws, rid: Option<&str>) -> Value {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] == "HEARTBEAT" {
                continue;
            }
            if rid.is_none() || v["rid"] == rid.unwrap() || v.get("rid").is_none() {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

async fn drain_snapshot(ws: &mut Ws) {
    loop {
        let frame = next_matching(ws, None).await;
        if frame["op"] == "SNAPSHOT_END" {
            return;
        }
    }
}

async fn connect(url: &str, token: Option<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let mut hello = json!({
        "op":"HELLO","rid":"h","versions":[1],"client":"p14",
        "capabilities":["dx_extensions_v1","dx_live_query_v1"]
    });
    if let Some(token) = token {
        hello["token"] = json!(token);
    }
    let welcome = call(&mut ws, hello).await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

async fn diagnostics(admin_port: u16) -> Value {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", admin_port))
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(
            format!(
                "GET /admin/v1/diagnostics HTTP/1.1\r\nHost: 127.0.0.1:{admin_port}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    let json = text.split("\r\n\r\n").nth(1).unwrap();
    serde_json::from_str(json).unwrap()
}

fn reader(id: &str, token: &str, topics: Vec<&str>) -> PrincipalSpec {
    PrincipalSpec {
        id: id.into(),
        tenant: "desk".into(),
        roles: vec![Role::Reader],
        topics: topics.into_iter().map(String::from).collect(),
        tokens: vec![token.into()],
        token_sha256: vec![],
    }
}

fn query(sid: &str, topic: &str) -> Value {
    json!({
        "op":"SUBSCRIBE_QUERY","rid":sid,"sid":sid,"topic":topic,
        "plan":{"limit":10,"sort":[{"field":"/qty","dir":"asc"}]}
    })
}

#[tokio::test]
async fn default_sessions_do_not_touch_the_shadow_registry() {
    let (_rt, url, admin) = with_settings(BrokerConfig::default()).await;
    let mut ws = connect(&url, None).await;
    let ack = call(
        &mut ws,
        json!({"op":"PUBLISH","rid":"w","topic":"events","key":"A","data":{"qty":1}}),
    )
    .await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    let accepted = call(&mut ws, query("s1", "events")).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    drain_snapshot(&mut ws).await;
    let body = diagnostics(admin).await;
    assert_eq!(body["deskPerformance"]["planRegistry"]["attaches"], 0);
}

#[tokio::test]
async fn alias_attach_keeps_public_topic_and_respects_field_scopes() {
    let (rt, url, admin) = with_settings(BrokerConfig {
        desk_performance: shadow_config(),
        auth_principals: Some(vec![
            reader("narrow", "narrow-token", vec!["events", "orders"]),
            reader("wide", "wide-token", vec!["events", "orders"]),
        ]),
        read_fields: vec![
            ReadFields {
                principal: "narrow".into(),
                topic: "events".into(),
                fields: vec!["qty".into()],
                predicate: None,
            },
            ReadFields {
                principal: "wide".into(),
                topic: "events".into(),
                fields: vec!["qty".into(), "status".into()],
                predicate: None,
            },
        ],
        ..BrokerConfig::default()
    })
    .await;
    rt.engine
        .write()
        .await
        .publish(
            "A".into(),
            Some(json!({"qty":2,"status":"WORKING","secret":"nope"})),
            false,
            None,
            "seed",
        )
        .unwrap();
    let mut narrow = connect(&url, Some("narrow-token")).await;
    let mut wide = connect(&url, Some("wide-token")).await;
    let narrow_ok = call(&mut narrow, query("n1", "events")).await;
    assert_eq!(narrow_ok["op"], "ACCEPTED", "{narrow_ok}");
    assert_eq!(narrow_ok["sourceCut"][0]["topic"], "events");
    let narrow_begin = next_matching(&mut narrow, None).await;
    assert_eq!(narrow_begin["op"], "SNAPSHOT_BEGIN");
    let narrow_row = next_matching(&mut narrow, None).await;
    assert_eq!(narrow_row["rows"][0]["data"], json!({"qty":2}));
    assert!(narrow_row["rows"][0]["data"].get("status").is_none());
    assert!(narrow_row["rows"][0]["data"].get("secret").is_none());
    drain_snapshot_from_row(&mut narrow).await;

    let wide_ok = call(&mut wide, query("w1", "orders")).await;
    assert_eq!(wide_ok["op"], "ACCEPTED", "{wide_ok}");
    assert_eq!(wide_ok["sourceCut"][0]["topic"], "orders");
    let wide_begin = next_matching(&mut wide, None).await;
    assert_eq!(wide_begin["op"], "SNAPSHOT_BEGIN");
    let wide_row = next_matching(&mut wide, None).await;
    assert_eq!(
        wide_row["rows"][0]["data"],
        json!({"qty":2,"status":"WORKING"})
    );
    assert!(wide_row["rows"][0]["data"].get("secret").is_none());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let body = diagnostics(admin).await;
    let registry = &body["deskPerformance"]["planRegistry"];
    assert!(registry["attaches"].as_u64().unwrap() >= 2, "{registry}");
    assert_eq!(registry["joins"], 0, "{registry}");
}

async fn drain_snapshot_from_row(ws: &mut Ws) {
    loop {
        let frame = next_matching(ws, None).await;
        if frame["op"] == "SNAPSHOT_END" {
            return;
        }
    }
}

#[tokio::test]
async fn fifty_equivalent_shadow_attaches_share_one_builder() {
    let (_rt, url, admin) = with_settings(BrokerConfig {
        desk_performance: shadow_config(),
        ..BrokerConfig::default()
    })
    .await;
    let mut sockets = Vec::new();
    for i in 0..50 {
        let mut ws = connect(&url, None).await;
        let accepted = call(&mut ws, query(&format!("s{i}"), "events")).await;
        assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
        drain_snapshot(&mut ws).await;
        sockets.push(ws);
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let body = diagnostics(admin).await;
    let registry = &body["deskPerformance"]["planRegistry"];
    assert_eq!(registry["builds"], 1, "{registry}");
    assert!(registry["joins"].as_u64().unwrap() + registry["waits"].as_u64().unwrap() >= 49);
    let first = sockets.remove(0);
    drop(first);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let body = diagnostics(admin).await;
    let registry = &body["deskPerformance"]["planRegistry"];
    assert_eq!(registry["builds"], 1, "{registry}");
    assert!(registry["ready"].as_u64().unwrap() >= 1, "{registry}");
    assert!(registry["users"].as_u64().unwrap() >= 1, "{registry}");
}

#[tokio::test]
async fn equal_plan_text_with_different_scopes_does_not_join() {
    let (_rt, url, admin) = with_settings(BrokerConfig {
        desk_performance: shadow_config(),
        auth_principals: Some(vec![
            reader("alpha", "alpha-token", vec!["events"]),
            reader("beta", "beta-token", vec!["events"]),
        ]),
        read_fields: vec![
            ReadFields {
                principal: "alpha".into(),
                topic: "events".into(),
                fields: vec!["qty".into()],
                predicate: None,
            },
            ReadFields {
                principal: "beta".into(),
                topic: "events".into(),
                fields: vec!["qty".into()],
                predicate: Some(json!({"v":1,"op":"eq","field":"/desk","value":{"type":"string","value":"north"}})),
            },
        ],
        ..BrokerConfig::default()
    })
    .await;
    _rt.engine
        .write()
        .await
        .publish(
            "A".into(),
            Some(json!({"qty":1,"desk":"north"})),
            false,
            None,
            "seed",
        )
        .unwrap();
    let mut alpha = connect(&url, Some("alpha-token")).await;
    let mut beta = connect(&url, Some("beta-token")).await;
    assert_eq!(
        call(&mut alpha, query("a", "events")).await["op"],
        "ACCEPTED"
    );
    drain_snapshot(&mut alpha).await;
    assert_eq!(
        call(&mut beta, query("b", "events")).await["op"],
        "ACCEPTED"
    );
    drain_snapshot(&mut beta).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let registry = diagnostics(admin).await["deskPerformance"]["planRegistry"].clone();
    assert_eq!(registry["joins"], 0, "{registry}");
    assert!(registry["builds"].as_u64().unwrap() >= 2, "{registry}");
}
