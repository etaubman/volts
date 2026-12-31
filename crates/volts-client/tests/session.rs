//! Exercise the public client against a scripted WebSocket peer. Joining both futures
//! makes failures in the peer visible and bounds each test even if a reply is lost.

use std::future::Future;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};
use volts_client::failover::{ClientError, Event, FailoverClient, FailoverConfig, Start};
use volts_client::{
    decode_binary_frame, decode_golden_payload, golden_welcome_frame, DecodeOutcome,
};

const WAIT: Duration = Duration::from_secs(2);
type Peer = WebSocketStream<TcpStream>;

async fn setup() -> (TcpListener, FailoverConfig) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    let mut config = FailoverConfig::new([url]);
    config.failover_timeout = WAIT;
    config.retry_every = Duration::from_millis(5);
    (listener, config)
}

async fn run(peer: impl Future<Output = ()>, client: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(peer, client);
    })
    .await
    .expect("scripted session stalled");
}

async fn receive(ws: &mut Peer) -> Value {
    let msg = ws.next().await.unwrap().unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}

async fn send(ws: &mut Peer, frame: Value) {
    ws.send(Message::Text(frame.to_string())).await.unwrap();
}

async fn accept(listener: &TcpListener) -> (Peer, Value) {
    let (stream, _) = listener.accept().await.unwrap();
    stream.set_nodelay(true).unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    let hello = receive(&mut socket).await;
    assert_eq!(hello["op"], "HELLO");
    assert_eq!(hello["versions"], json!([1]));
    (socket, hello)
}

async fn primary(listener: &TcpListener) -> Peer {
    let (mut ws, _) = accept(listener).await;
    send(
        &mut ws,
        json!({"op":"WELCOME", "role":"primary", "epoch":1}),
    )
    .await;
    ws
}

#[test]
fn binary_fixture_matches_the_checked_in_bytes_and_preserves_ingest_time() {
    let bytes = include_bytes!("../../../fixtures/binary/golden-welcome.bin");
    assert_eq!(golden_welcome_frame(), bytes);
    for end in 0..bytes.len() {
        assert!(matches!(
            decode_binary_frame(&bytes[..end]),
            DecodeOutcome::Need(_)
        ));
    }
    let DecodeOutcome::Complete(frame) = decode_binary_frame(bytes) else {
        panic!("golden frame did not decode");
    };
    assert_eq!(frame.header.ingest_ns, 9_007_199_254_740_993);
    let body = decode_golden_payload().unwrap();
    assert_eq!(body["sessionId"], "bin-fixture");
    assert_eq!(body["op"], "WELCOME");
    assert_eq!(
        serde_json::from_slice::<Value>(&frame.payload).unwrap(),
        body
    );
}

#[tokio::test]
async fn subscription_errors_do_not_discard_an_active_bookmark() {
    let (listener, cfg) = setup().await;
    let server = async {
        let mut ws = primary(&listener).await;
        let sub = receive(&mut ws).await;
        assert_eq!(sub["bookmark"], "NOW");
        assert_eq!(sub["where"], "/qty > 0");
        ws.send(Message::Ping(vec![1])).await.unwrap();
        ws.send(Message::Text("not json".into())).await.unwrap();
        for msg in [
            json!({"op":"HEARTBEAT"}),
            json!({"op":"REPLAY_BEGIN"}),
            json!({"op":"REPLAY_BEGIN","sid":"s","from":{"0":"invalid"}}),
            json!({"op":"REPLAY_BEGIN","sid":"unknown","from":{"0":"1"}}),
            json!({"op":"REPLAY_BEGIN","sid":"s","from":{"0":"10"}}),
            json!({"op":"ACCEPTED","rid":sub["rid"]}),
        ] {
            send(&mut ws, msg).await;
        }
        assert!(matches!(ws.next().await, Some(Ok(Message::Pong(_)))));
        for code in ["BAD_FILTER", "NOT_ENTITLED"] {
            let request = receive(&mut ws).await;
            assert_eq!(request["sid"], "other");
            send(
                &mut ws,
                json!({"op":"ERROR","rid":request["rid"],"code":code}),
            )
            .await;
        }
        let publish = receive(&mut ws).await;
        for frame in [
            json!({"op":"UPSERT","offset":"99"}),
            json!({"op":"UPSERT","sid":"s","offset":"bad"}),
            json!({"op":"UPSERT","sid":"s","offset":"11","key":"k","data":{"qty":4}}),
            json!({"op":"ACK","rid":publish["rid"],"offset":"11"}),
        ] {
            send(&mut ws, frame).await;
        }
        let delete = receive(&mut ws).await;
        assert_eq!(delete["delete"], true);
        assert!(delete.get("data").is_none());
        send(
            &mut ws,
            json!({"op":"REMOVE","sid":"s","key":"k","offset":"12","reason":"DELETE"}),
        )
        .await;
        send(
            &mut ws,
            json!({"op":"ACK","rid":delete["rid"],"offset":"12","achieved":"DURABLE"}),
        )
        .await;
    };
    let client = async {
        let mut c = FailoverClient::connect(cfg).await.unwrap();
        c.subscribe("s", "orders", Some("/qty > 0"), Start::Now)
            .await
            .unwrap();
        assert_eq!(c.delivered("s"), Some(10));
        let duplicate = c
            .subscribe("s", "orders", None, Start::After(1))
            .await
            .unwrap_err();
        assert!(matches!(duplicate, ClientError::Rejected(_)));
        assert_eq!(c.delivered("s"), Some(10));
        let invalid = c
            .subscribe("other", "t", Some("?"), Start::After(1))
            .await
            .unwrap_err();
        assert!(invalid.to_string().contains("BAD_FILTER"));
        let forbidden = c
            .subscribe("other", "t", None, Start::After(2))
            .await
            .unwrap_err();
        assert!(matches!(forbidden, ClientError::AuthRevoked(_)));
        assert_eq!(c.delivered("other"), None);
        assert_eq!(
            c.publish("orders", "k", json!({"qty":4}))
                .await
                .unwrap()
                .offset,
            11
        );
        let ack = c.delete("orders", "k").await.unwrap();
        assert_eq!((ack.offset, ack.achieved.as_str()), (12, "DURABLE"));
        assert!(matches!(
            c.next_event(Duration::ZERO).await.unwrap(),
            Some(Event::Upsert { offset: 11, .. })
        ));
        assert_eq!(
            c.next_event(Duration::ZERO).await.unwrap(),
            Some(Event::Remove {
                sid: "s".into(),
                key: "k".into(),
                offset: 12,
                reason: "DELETE".into()
            })
        );
        assert_eq!(c.delivered("s"), Some(12));
    };
    run(server, client).await;
}

#[tokio::test]
async fn writes_require_an_exact_request_id_and_a_valid_offset() {
    let (listener, cfg) = setup().await;
    let server = async {
        let mut ws = primary(&listener).await;
        let first = receive(&mut ws).await;
        let second = receive(&mut ws).await;
        let third = receive(&mut ws).await;
        for rid in ["p01", "p+1", "p99", "other"] {
            send(&mut ws, json!({"op":"ACK","rid":rid,"offset":"999"})).await;
        }
        send(
            &mut ws,
            json!({"op":"ACK","rid":second["rid"],"offset":"broken"}),
        )
        .await;
        send(
            &mut ws,
            json!({"op":"ERROR","rid":third["rid"],"code":"NOT_ENTITLED"}),
        )
        .await;
        send(
            &mut ws,
            json!({"op":"ACK","rid":first["rid"],"offset":"10"}),
        )
        .await;
    };
    let client = async {
        let mut c = FailoverClient::connect(cfg).await.unwrap();
        let first = c.submit_delete("orders", "a").await.unwrap();
        assert!(c.next_outcome(Duration::ZERO).await.unwrap().is_none());
        let second = c.submit_delete("orders", "b").await.unwrap();
        let third = c.submit_delete("orders", "c").await.unwrap();
        let bad = c.next_outcome(WAIT).await.unwrap().unwrap();
        assert_eq!(bad.seq, second);
        assert!(matches!(bad.result, Err(ClientError::Rejected(_))));
        let revoked = c.next_outcome(WAIT).await.unwrap().unwrap();
        assert_eq!(revoked.seq, third);
        assert!(matches!(revoked.result, Err(ClientError::AuthRevoked(_))));
        let good = c.next_outcome(WAIT).await.unwrap().unwrap();
        assert_eq!(good.seq, first);
        assert_eq!(good.result.unwrap().offset, 10);
        assert_eq!(c.outstanding(), 0);
    };
    run(server, client).await;
}

#[tokio::test]
async fn hello_denials_are_terminal_even_when_another_endpoint_exists() {
    for code in ["AUTH_FAILED", "AUTH_REVOKED", "NOT_ENTITLED"] {
        let (listener, mut cfg) = setup().await;
        cfg.endpoints.push("ws://127.0.0.1:1".into());
        let server = async {
            let (mut ws, hello) = accept(&listener).await;
            assert_eq!(hello["token"], "test-token");
            send(&mut ws, json!({"op":"ERROR","code":code})).await;
        };
        let client = async {
            let error = FailoverClient::connect(cfg.with_token("test-token"))
                .await
                .err()
                .unwrap();
            assert!(matches!(error, ClientError::AuthRevoked(_)));
            assert!(error.to_string().contains(code));
        };
        run(server, client).await;
    }
}

#[tokio::test]
async fn failover_budget_bounds_a_stalled_handshake() {
    let (_listener, mut cfg) = setup().await;
    cfg.failover_timeout = Duration::from_millis(50);
    cfg.request_timeout = Duration::from_secs(10);
    let error = tokio::time::timeout(WAIT, FailoverClient::connect(cfg))
        .await
        .expect("connection exceeded failover budget")
        .err()
        .unwrap();
    assert!(matches!(error, ClientError::NoLeader(_)));
    assert!(error.to_string().contains("timed out"));
}

#[tokio::test]
async fn discovery_skips_stalled_and_early_closing_brokers() {
    let (_stalled, mut cfg) = setup().await;
    let (closing, second) = setup().await;
    let (leader, last) = setup().await;
    let target = last.endpoints[0].clone();
    cfg.endpoints.extend(second.endpoints);
    cfg.endpoints.extend(last.endpoints);
    cfg.request_timeout = Duration::from_millis(300);
    let server = async {
        let (mut ws, _) = accept(&closing).await;
        ws.send(Message::Pong(Vec::new())).await.unwrap();
        ws.close(None).await.unwrap();
        let _ws = primary(&leader).await;
    };
    let client = async {
        let c = FailoverClient::connect(cfg).await.unwrap();
        assert_eq!(c.leader(), target);
    };
    run(server, client).await;
}

#[tokio::test]
async fn unanswered_subscribe_survives_an_unsolicited_redirect_during_resume() {
    let (listener, mut cfg) = setup().await;
    cfg.request_timeout = Duration::from_millis(300);
    let server = async {
        let mut first = primary(&listener).await;
        assert_eq!(receive(&mut first).await["sid"], "book");
        // Do not answer the initial request. Redirect the following attempt.
        let mut second = primary(&listener).await;
        assert_eq!(receive(&mut second).await["sid"], "book");
        send(
            &mut second,
            json!({"op":"ERROR","code":"NOT_LEADER","epoch":9}),
        )
        .await;
        let (mut ws, hello) = accept(&listener).await;
        assert_eq!(hello["epoch"], 9);
        send(&mut ws, json!({"op":"WELCOME","role":"primary","epoch":10})).await;
        let resumed = receive(&mut ws).await;
        assert_eq!(resumed["bookmark"], "10");
        send(&mut ws, json!({"op":"ACCEPTED","rid":resumed["rid"]})).await;
    };
    let client = async {
        let mut c = FailoverClient::connect(cfg).await.unwrap();
        c.subscribe("book", "orders", None, Start::After(10))
            .await
            .unwrap();
        assert_eq!(c.delivered("book"), Some(10));
        assert!(matches!(
            c.next_event(Duration::ZERO).await.unwrap(),
            Some(Event::FailedOver { epoch: 10, .. })
        ));
    };
    run(server, client).await;
}

#[tokio::test]
async fn redirects_keep_the_highest_epoch_and_resume_after_the_last_delivery() {
    let (replica, config) = setup().await;
    let (leader, leader_cfg) = setup().await;
    let target = leader_cfg.endpoints[0].clone();
    let server = async {
        let (mut ws, hello) = accept(&replica).await;
        assert_eq!(hello["epoch"], 0);
        send(&mut ws, json!({"op":"HEARTBEAT"})).await;
        send(
            &mut ws,
            json!({"op":"WELCOME","role":"replica","epoch":5,"leaderWs":target}),
        )
        .await;

        let (mut ws, hello) = accept(&leader).await;
        assert_eq!(hello["epoch"], 5);
        send(&mut ws, json!({"op":"WELCOME","role":"primary","epoch":7})).await;
        let sub = receive(&mut ws).await;
        assert_eq!(sub["bookmark"], "4");
        send(&mut ws, json!({"op":"ACCEPTED","rid":sub["rid"]})).await;
        send(
            &mut ws,
            json!({"op":"UPSERT","sid":"s","key":"k","offset":"5","data":{"qty":2}}),
        )
        .await;
        let active = receive(&mut ws).await;
        assert_eq!(active["sid"], "y");
        send(&mut ws, json!({"op":"ACCEPTED","rid":active["rid"]})).await;
        let second = receive(&mut ws).await;
        // This response redirects an in-flight SUBSCRIBE. Restore active IDs first.
        send(&mut ws, json!({"op":"ERROR","rid":second["rid"],"code":"NOT_LEADER","leaderWs":target,"epoch":8})).await;

        let (mut ws, hello) = accept(&leader).await;
        assert_eq!(hello["epoch"], 8);
        send(&mut ws, json!({"op":"WELCOME","role":"primary","epoch":9})).await;
        let resumed = receive(&mut ws).await;
        assert_eq!(resumed["bookmark"], "5");
        assert_eq!(resumed["where"], "/qty > 0");
        send(
            &mut ws,
            json!({"op":"REPLAY_BEGIN","sid":"s","from":{"0":"5"}}),
        )
        .await;
        send(&mut ws, json!({"op":"ACCEPTED","rid":resumed["rid"]})).await;
        for sid in ["y", "z"] {
            let denied = receive(&mut ws).await;
            assert_eq!(denied["sid"], sid);
            send(
                &mut ws,
                json!({"op":"ERROR","rid":denied["rid"],"code":"AUTH_REVOKED","reason":"policy"}),
            )
            .await;
        }
    };
    let client = async {
        let mut c = FailoverClient::connect(config).await.unwrap();
        assert_eq!(c.leader(), target);
        c.subscribe("s", "orders", Some("/qty > 0"), Start::After(4))
            .await
            .unwrap();
        assert!(matches!(
            c.next_event(WAIT).await.unwrap(),
            Some(Event::Upsert { offset: 5, .. })
        ));
        c.subscribe("y", "active", None, Start::After(0))
            .await
            .unwrap();
        let refused = c
            .subscribe("z", "private", None, Start::After(0))
            .await
            .unwrap_err();
        assert!(matches!(refused, ClientError::AuthRevoked(frame) if frame["reason"] == "policy"));
        assert_eq!(
            c.next_event(WAIT).await.unwrap(),
            Some(Event::Revoked {
                sid: "y".into(),
                reason: "policy".into()
            })
        );
        assert_eq!(
            c.next_event(WAIT).await.unwrap(),
            Some(Event::FailedOver {
                leader: target.clone(),
                epoch: 9
            })
        );
        assert_eq!(c.delivered("s"), Some(5));
        assert_eq!(c.delivered("z"), None);
    };
    run(server, client).await;
}

#[tokio::test]
async fn a_silent_peer_retries_the_original_write_and_restores_subscriptions() {
    let (listener, mut config) = setup().await;
    config.request_timeout = Duration::from_millis(300);
    let server = async {
        let mut ws = primary(&listener).await;
        let sub = receive(&mut ws).await;
        send(&mut ws, json!({"op":"ACCEPTED","rid":sub["rid"]})).await;
        let first = receive(&mut ws).await;
        // Leave the write unanswered. Drop the following connection during resume.
        let mut interrupted = primary(&listener).await;
        assert_eq!(receive(&mut interrupted).await["sid"], "s");
        drop(interrupted);
        let mut ws = primary(&listener).await;
        let sub = receive(&mut ws).await;
        send(&mut ws, json!({"op":"ACCEPTED","rid":sub["rid"]})).await;
        let retry = receive(&mut ws).await;
        assert_eq!(first, retry);
        send(
            &mut ws,
            json!({"op":"ACK","rid":retry["rid"],"offset":"51","duplicate":true}),
        )
        .await;
    };
    let client = async {
        let mut c = FailoverClient::connect(config).await.unwrap();
        c.subscribe("s", "orders", None, Start::After(50))
            .await
            .unwrap();
        let seq = c.submit("orders", "k", json!({"qty":5})).await.unwrap();
        let outcome = c.next_outcome(WAIT).await.unwrap().unwrap();
        assert_eq!(
            (outcome.seq, outcome.attempts, outcome.duplicate),
            (seq, 2, true)
        );
        assert_eq!(outcome.result.unwrap().offset, 51);
        assert!(matches!(
            c.next_event(Duration::ZERO).await.unwrap(),
            Some(Event::FailedOver { .. })
        ));
    };
    run(server, client).await;
}

#[tokio::test]
async fn unreachable_brokers_explain_the_last_failure() {
    let error = FailoverClient::connect(FailoverConfig::new(Vec::<String>::new()))
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("no endpoints"));
    let (listener, mut cfg) = setup().await;
    cfg.failover_timeout = Duration::from_millis(300);
    cfg.retry_every = Duration::from_secs(10);
    let server = async {
        let (mut ws, _) = accept(&listener).await;
        send(&mut ws, json!({"op":"ERROR","code":"MAINTENANCE"})).await;
    };
    let client = async {
        let error = FailoverClient::connect(cfg).await.err().unwrap();
        assert!(error.to_string().contains("MAINTENANCE"));
    };
    run(server, client).await;
}

#[tokio::test]
async fn redirected_filter_refusal_reaches_caller_and_releases_subscription_id() {
    let (listener, config) = setup().await;
    let server = async {
        let mut first = primary(&listener).await;
        let original = receive(&mut first).await;
        send(
            &mut first,
            json!({"op":"ERROR","rid":original["rid"],"code":"NOT_LEADER"}),
        )
        .await;
        let mut next = primary(&listener).await;
        let retry = receive(&mut next).await;
        assert_eq!(retry["where"], "?");
        send(
            &mut next,
            json!({"op":"ERROR","rid":retry["rid"],"code":"BAD_FILTER"}),
        )
        .await;
        let valid = receive(&mut next).await;
        assert_eq!(valid["sid"], "book");
        assert!(valid.get("where").is_none());
        send(&mut next, json!({"op":"ACCEPTED","rid":valid["rid"]})).await;
    };
    let client = async {
        let mut c = FailoverClient::connect(config).await.unwrap();
        let err = c
            .subscribe("book", "orders", Some("?"), Start::After(7))
            .await
            .unwrap_err();
        assert!(matches!(err, ClientError::Rejected(frame) if frame["code"] == "BAD_FILTER"));
        assert_eq!(c.delivered("book"), None);
        c.subscribe("book", "orders", None, Start::After(8))
            .await
            .unwrap();
        assert_eq!(c.delivered("book"), Some(8));
    };
    run(server, client).await;
}

#[tokio::test]
async fn paged_sink_blocks_the_cursor_and_recovers_a_lost_receipt_at_the_next_epoch() {
    let (listener, config) = setup().await;
    let top = u64::MAX.to_string();
    let cut = json!({"topic":"orders","partition":"0","generation":"same","offset":top});
    let server = async {
        let mut ws = primary(&listener).await;
        let write = receive(&mut ws).await;
        drop(ws);
        let (mut ws, hello) = accept(&listener).await;
        assert_eq!(hello["epoch"], 1);
        send(
            &mut ws,
            json!({"op":"WELCOME","role":"primary","epoch":2,
            "extensions":{"dx_query_v1":{"version":1},"dx_read_v1":{"version":1}}}),
        )
        .await;
        let retry = receive(&mut ws).await;
        assert_eq!(retry, write);
        send(&mut ws, json!({"op":"ACK","rid":retry["rid"],"offset":top,"duplicate":true,"achieved":"DURABLE"})).await;
        for (op, key) in [("QUERY", "A"), ("QUERY_NEXT", "B")] {
            let req = receive(&mut ws).await;
            assert_eq!(req["op"], op);
            let row = json!({"key":key,"version":top,"data":{"qty":10}});
            send(&mut ws,json!({"op":"QUERY_PAGE","rid":req["rid"],"queryId":"q1","cut":cut,"cursor":key,"done":false,"rows":[row]})).await;
        }
        let cancel = receive(&mut ws).await;
        assert_eq!(cancel["op"], "QUERY_CANCEL");
        assert_eq!(cancel["queryId"], "q1");
        send(&mut ws, json!({"op":"ACK","rid":cancel["rid"]})).await;
        let get = receive(&mut ws).await;
        assert_eq!(get["minPosition"], cut);
        send(
            &mut ws,
            json!({"op":"GET_RESULT","rid":get["rid"],"cut":cut,"key":"A","found":true,
            "row":{"key":"A","version":top,"data":{"qty":10}}}),
        )
        .await;
        let publish = receive(&mut ws).await;
        send(
            &mut ws,
            json!({"op":"ACK","rid":publish["rid"],"offset":"01"}),
        )
        .await;
    };
    let client = async {
        let mut session = FailoverClient::connect_dx(config).await.unwrap();
        let seq = session
            .submit("orders", "A", json!({"qty":10}))
            .await
            .unwrap();
        let result = session.next_outcome(WAIT).await.unwrap().unwrap();
        assert_eq!(session.epoch(), 2);
        assert_eq!(
            (result.seq, result.attempts, result.duplicate),
            (seq, 2, true)
        );
        let receipt = result.result.unwrap();
        assert_eq!(
            (receipt.offset, receipt.achieved.as_str()),
            (u64::MAX, "DURABLE")
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        {
            let mut topic = session.topic("orders");
            let pump = topic.query_into(json!({}), json!({}), 1, tx);
            tokio::pin!(pump);
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut pump)
                .await
                .is_err());
            assert_eq!(rx.len(), 1);
            rx.close();
            assert!(matches!(pump.await,Err(ClientError::Rejected(e)) if e["code"]=="SINK_CLOSED"));
        }
        let page = rx.recv().await.unwrap();
        assert_eq!(page.value[0].key, "A");
        assert_eq!(page.cut.offset, receipt.offset);
        let read = session
            .topic("orders")
            .get_after("A", Some(&page.cut))
            .await
            .unwrap();
        assert_eq!(read.cut, page.cut);
        assert_eq!(read.value.unwrap().version, u64::MAX);
        assert!(session.publish("orders", "B", json!({})).await.is_err());
    };
    run(server, client).await;
}
