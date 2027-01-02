//! P01 switch-off, negotiation and rejection checks. Default JSON stays unchanged.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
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
    let ws_state = rt.app_state(ready.clone(), None);
    let admin_state = rt.app_state(ready, None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

async fn connect(url: &str, caps: Vec<&str>) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p01","capabilities":caps}),
    )
    .await;
    (ws, welcome)
}

#[test]
fn default_config_keeps_every_desk_switch_off() {
    let config = BrokerConfig::default();
    assert_eq!(config.desk_performance, DeskPerformanceConfig::default());
    assert!(config.desk_performance.validate().is_ok());
}

#[test]
fn unsupported_switch_combinations_fail_before_listen() {
    let config = BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_view_batches: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let err = match BrokerRuntime::new(config) {
        Ok(_) => panic!("invalid Desk Performance switches started a broker"),
        Err(err) => err,
    };
    assert!(err
        .to_string()
        .contains("dx-view-batches requires dx-commit-wake"));
}

#[tokio::test]
async fn default_and_enabled_idle_sessions_keep_legacy_publish() {
    let (_rt, url) = with_settings(BrokerConfig::default()).await;
    let (mut legacy, welcome) = connect(&url, vec![]).await;
    assert!(welcome.get("extensions").is_none());
    let ack = call(
        &mut legacy,
        json!({"op":"PUBLISH","rid":"p","topic":"events","key":"A","data":{"qty":1}}),
    )
    .await;
    assert_eq!(ack["op"], "ACK", "{ack}");
    assert_eq!(ack["level"], "APPLIED");

    let enabled = BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            dx_commit_wake: true,
            dx_view_batches: true,
            dx_share_plans: true,
            dx_plan_shadow: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let (_rt, url) = with_settings(enabled).await;
    let (mut idle, welcome) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_live_query_v1",
            "dx_multi_topic_publish_v1",
            "dx_view_batch_v1",
        ],
    )
    .await;
    assert_eq!(
        welcome["extensions"]["dx_multi_topic_publish_v1"]["version"],
        1
    );
    assert_eq!(welcome["extensions"]["dx_view_batch_v1"]["version"], 1);
    let ack = call(
        &mut idle,
        json!({"op":"PUBLISH","rid":"p2","topic":"events","key":"B","data":{"qty":2}}),
    )
    .await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
}

#[tokio::test]
async fn new_mode_without_negotiation_is_rejected_before_apply() {
    let (_rt, url) = with_settings(BrokerConfig::default()).await;
    let (mut ws, _) = connect(&url, vec!["dx_extensions_v1"]).await;
    let denied = call(
        &mut ws,
        json!({"op":"PUBLISH","rid":"p","topic":"events","key":"A","data":{"qty":1},"independentTopics":true}),
    )
    .await;
    assert_eq!(denied["code"], "UNSUPPORTED_CAPABILITY", "{denied}");
    let (mut reader, _) = connect(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    let get = call(
        &mut reader,
        json!({"op":"GET","rid":"g","topic":"events","key":"A"}),
    )
    .await;
    assert_eq!(get["found"], false, "{get}");

    let enabled = BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let (_rt, url) = with_settings(enabled).await;
    let (mut offered, welcome) =
        connect(&url, vec!["dx_extensions_v1", "dx_multi_topic_publish_v1"]).await;
    assert_eq!(
        welcome["extensions"]["dx_multi_topic_publish_v1"]["version"],
        1
    );
    let accepted = call(
        &mut offered,
        json!({"op":"PUBLISH","rid":"p","topic":"events","key":"A","data":{"qty":1},"independentTopics":true}),
    )
    .await;
    assert_eq!(accepted["op"], "ACK", "{accepted}");
}

#[tokio::test]
async fn enabled_switches_advertise_no_new_desk_capability() {
    let enabled = BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            dx_commit_wake: true,
            dx_view_batches: true,
            dx_share_plans: true,
            dx_plan_shadow: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let (_rt, url) = with_settings(enabled).await;
    let (_ws, welcome) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_live_query_v1",
            "dx_multi_topic_publish_v1",
            "dx_view_batch_v1",
            "dx_commit_wake",
            "dx_share_plans",
            "dx_plan_shadow",
        ],
    )
    .await;
    let extensions = welcome["extensions"].as_object().expect("extensions");
    assert_eq!(extensions["dx_multi_topic_publish_v1"]["version"], 1);
    for name in ["dx_commit_wake", "dx_share_plans", "dx_plan_shadow"] {
        assert!(
            !extensions.contains_key(name),
            "unimplemented capability {name} was advertised: {welcome}"
        );
    }
    assert_eq!(
        welcome["extensions"]["dx_view_batch_v1"]["version"], 1,
        "{welcome}"
    );
}

#[tokio::test]
async fn negotiation_matrix_keeps_echo_from_authorizing_new_modes() {
    let enabled = BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            multi_topic_publish: true,
            dx_commit_wake: true,
            dx_view_batches: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let (_rt, url) = with_settings(enabled).await;

    let (_ws, none) = connect(&url, vec![]).await;
    assert!(none.get("extensions").is_none());

    let (_ws, root_missing) = connect(&url, vec!["dx_multi_topic_publish_v1"]).await;
    assert!(root_missing.get("extensions").is_none());

    let (_ws, echo_only) = connect(&url, vec!["dx_multi_topic_publish_v1"]).await;
    assert!(echo_only["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "dx_multi_topic_publish_v1"));
    assert!(echo_only.get("extensions").is_none());

    let (_ws, accepted) =
        connect(&url, vec!["dx_extensions_v1", "dx_multi_topic_publish_v1"]).await;
    assert_eq!(
        accepted["extensions"]["dx_multi_topic_publish_v1"]["version"],
        1
    );

    let (_ws, unknown) = connect(&url, vec!["dx_extensions_v1", "dx_multi_topic_publish_v9"]).await;
    assert!(unknown["extensions"]
        .get("dx_multi_topic_publish_v9")
        .is_none());

    let (_ws, declined) = connect(&url, vec!["dx_extensions_v1"]).await;
    assert!(declined["extensions"]
        .get("dx_multi_topic_publish_v1")
        .is_none());
}

#[tokio::test]
async fn diagnostics_report_requested_and_effective_switches() {
    let (_rt, url) = with_settings(BrokerConfig::default()).await;
    let port: u16 = url
        .trim_start_matches("ws://127.0.0.1:")
        .trim_end_matches("/v1/ws")
        .parse()
        .unwrap();
    let body = reqwest_like(port + 1).await;
    assert_eq!(
        body["deskPerformance"]["requested"]["multiTopicPublish"],
        false
    );
    assert_eq!(body["deskPerformance"]["effective"]["dxViewBatches"], false);
    assert_eq!(body["deskPerformance"]["bounds"]["maxTopicBuckets"], 64);
}

async fn reqwest_like(admin_port: u16) -> Value {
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
