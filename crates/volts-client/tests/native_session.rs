use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use volts_client::native::{Error, FixedLayout, Floor, Profile, Session, Start};
use volts_protocol::native::{decode_publish, SBE_SUBPROTOCOL};

const BODY: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const BIG: &str = "9007199254740993";

async fn mock(
    selected: bool,
    welcome: Value,
    bound: Value,
    after: Vec<Message>,
) -> (Session, tokio::task::JoinHandle<()>) {
    mock_protocol(SBE_SUBPROTOCOL, selected, welcome, bound, after).await
}

async fn mock_protocol(
    protocol: &'static str,
    selected: bool,
    welcome: Value,
    bound: Value,
    after: Vec<Message>,
) -> (Session, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let session = if protocol == volts_protocol::sbe_fixed::SUBPROTOCOL {
        Session::fixed_sbe(
            &format!("ws://{}/v1/ws", listener.local_addr().unwrap()),
            "quotes",
            1,
            "hash",
            FixedLayout {
                manifest_hash: "manifest".into(),
                schema_id: 42,
                template_id: 1,
                version: 1,
                block_length: 41,
            },
        )
    } else {
        Session::new(
            &format!("ws://{}/v1/ws", listener.local_addr().unwrap()),
            Profile::Sbe,
            "quotes",
            1,
            "hash",
        )
    };
    let peer = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        #[allow(clippy::result_large_err)] // tungstenite's handshake callback signature
        let handshake = move |req: &Request, mut res: Response| {
            assert_eq!(req.headers()["sec-websocket-protocol"], protocol);
            if selected {
                res.headers_mut()
                    .insert("sec-websocket-protocol", protocol.parse().unwrap());
            }
            Ok(res)
        };
        let mut socket = tokio_tungstenite::accept_hdr_async(tcp, handshake)
            .await
            .unwrap();
        for (op, reply) in [("HELLO", welcome), ("BIND", bound)] {
            if reply.is_null() {
                break;
            }
            let msg = socket.next().await.unwrap().unwrap();
            let request: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert_eq!(request["op"], op);
            socket.send(Message::Text(reply.to_string())).await.unwrap();
        }
        if !after.is_empty() {
            let msg = socket.next().await.unwrap().unwrap();
            match msg {
                Message::Binary(bytes) => {
                    let p = if protocol == volts_protocol::sbe_fixed::SUBPROTOCOL {
                        volts_protocol::sbe_fixed::decode_publish(&bytes, 1048576)
                    } else {
                        decode_publish(&bytes, 1048576)
                    }
                    .unwrap();
                    assert_eq!(p.topic_handle, 7);
                    assert_eq!(p.floor, Floor::Durable);
                    assert_eq!(p.producer, Some(("p1", 1)));
                    assert_eq!(p.payload, BODY);
                }
                Message::Text(s) => assert_eq!(
                    serde_json::from_str::<Value>(&s).unwrap()["op"],
                    "SUBSCRIBE"
                ),
                _ => panic!("unexpected message"),
            }
            for reply in after {
                socket.send(reply).await.unwrap();
            }
        }
        assert!(!matches!(
            socket.next().await,
            Some(Ok(Message::Binary(_) | Message::Text(_)))
        ));
    });
    (session, peer)
}
fn welcome() -> Value {
    json!({"op":"WELCOME","rid":"hello","version":1,"native":{"protocol":SBE_SUBPROTOCOL,"version":1},
        "limits":{"maxFrameBytes":1048576,"maxPayloadBytes":262144}})
}
fn bound() -> Value {
    json!({"op":"BOUND","rid":"bind","topic":"quotes","fingerprint":"hash","generation":1,"topicHandle":7,"journaled":true})
}

#[tokio::test]
async fn rejects_downgrade_echo_and_incompatible_binding_before_any_send() {
    let mut wrong_hash = bound();
    wrong_hash["fingerprint"] = json!("wrong");
    let mut wrong_topic = bound();
    wrong_topic["topic"] = json!("orders");
    let mut volatile = bound();
    volatile["journaled"] = json!(false);
    let mut wrong_version = welcome();
    wrong_version["version"] = json!(2);
    let mut wrong_protocol = welcome();
    wrong_protocol["native"]["protocol"] = json!("flux.protobuf.v1");
    for (selected, greeting, binding) in [
        (false, Value::Null, Value::Null),
        (
            true,
            json!({"op":"WELCOME","rid":"hello","capabilities":["codec_registry"]}),
            Value::Null,
        ),
        (true, wrong_protocol, Value::Null),
        (true, wrong_version, Value::Null),
        (true, welcome(), wrong_hash),
        (true, welcome(), wrong_topic),
        (true, welcome(), volatile),
    ] {
        let (session, peer) = mock(selected, greeting, binding, vec![]).await;
        assert!(session.publisher(Floor::Durable).await.is_err());
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn insufficient_or_mismatched_receipt_fences_reuse() {
    for (field, value) in [
        ("achieved", json!("WRITTEN")),
        ("rid", json!("2")),
        ("version", json!("1")),
        ("duplicate", json!("true")),
        ("duplicate", json!(true)),
    ] {
        let mut ack = json!({"op":"ACK","rid":"1","level":"APPLIED","offset":BIG,"version":BIG,"achieved":"DURABLE"});
        let valid = value == true;
        ack[field] = value;
        let (session, peer) = mock(
            true,
            welcome(),
            bound(),
            vec![Message::Text(ack.to_string())],
        )
        .await;
        let mut publisher = session.publisher(Floor::Durable).await.unwrap();
        let before = publisher.wire_bytes();
        let reply = publisher.publish("ACME", BODY, ("p1", 1), None).await;
        if valid {
            let receipt = reply.unwrap();
            assert_eq!(receipt.offset, 9_007_199_254_740_993);
            assert!(receipt.duplicate);
        } else {
            assert_eq!(reply, Err(Error::Unknown));
            assert_eq!(
                publisher.publish("ACME", BODY, ("p1", 2), None).await,
                Err(Error::Unknown)
            );
        }
        let after = publisher.wire_bytes();
        assert!(after.0 > before.0 && after.1 > before.1);
        drop(publisher);
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn verifies_epoch_and_sequence_on_every_row() {
    let accepted = json!({"op":"ACCEPTED","rid":"sub","sid":"s","subHandle":19,"epoch":3});
    let vector = include_bytes!("../../../spec/sbe/v1/vectors/delivery.bin");
    for byte in [11, 15, 39, 59, 67] {
        let mut bad = vector.to_vec();
        bad[byte] += 1;
        let (session, peer) = mock(
            true,
            welcome(),
            bound(),
            vec![Message::Text(accepted.to_string()), Message::Binary(bad)],
        )
        .await;
        let mut subscriber = session.subscriber(Start::Live, None).await.unwrap();
        assert_eq!(subscriber.receive().await, Err(Error::Protocol));
        drop(subscriber);
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn rejects_incompatible_strict_receipt_before_fixed_bind() {
    let mut v = welcome();
    v.as_object_mut().unwrap().remove("native");
    v["extensions"] = json!({
        "sbe_fixed_v1":{"version":1,"headerLength":8,"byteOrder":"littleEndian",
            "operations":["BIND","PUBLISH"],"limits":v["limits"]},
        "strict_receipt":{"version":2,"floor":"DURABLE"}
    });
    let (session, peer) = mock_protocol(
        volts_protocol::sbe_fixed::SUBPROTOCOL,
        true,
        v,
        Value::Null,
        vec![],
    )
    .await;
    assert!(matches!(
        session.publisher(Floor::Durable).await,
        Err(Error::Protocol)
    ));
    peer.await.unwrap();
}

#[tokio::test]
async fn ambiguous_receipts_never_release_the_pending_write() {
    for reply in [
        r#"{"op":"ACK","rid":"1","level":"APPLIED","achieved":"WRITTEN","achieved":"DURABLE","offset":"1","version":"1"}"#,
        r#"{"op":"ERROR","rid":"1","code":"BUSY","retryable":"true"}"#,
        r#"{"op":"ERROR","rid":"1","code":"BUSY"}"#,
        r#"{"op":"ERROR","rid":"1","code":"","retryable":false}"#,
        r#"{"op":"ERROR","rid":"1","code":"OUTCOME_UNKNOWN","retryable":false}"#,
    ] {
        let (session, peer) =
            mock(true, welcome(), bound(), vec![Message::Text(reply.into())]).await;
        let mut publisher = session.publisher(Floor::Durable).await.unwrap();
        for seq in 1..=2 {
            assert_eq!(
                publisher.publish("ACME", BODY, ("p1", seq), None).await,
                Err(Error::Unknown)
            );
        }
        drop(publisher);
        peer.await.unwrap();
    }
}

/// Q02-01. Hold every other capability and limit constant. The peer also
/// checks that a refusal closes the socket without BIND or a binary write.
#[tokio::test]
async fn q02_01_echo_does_not_authorize_a_durable_write() {
    let mut greeting = welcome();
    greeting.as_object_mut().unwrap().remove("native");
    greeting["capabilities"] = json!(["dx_extensions_v1", "sbe_fixed_v1", "strict_receipt"]);
    greeting["extensions"] = json!({
        "sbe_fixed_v1":{"version":1,"headerLength":8,"byteOrder":"littleEndian",
            "operations":["BIND","PUBLISH"],"limits":greeting["limits"]}
    });
    let protocol = volts_protocol::sbe_fixed::SUBPROTOCOL;
    let (client, peer) = mock_protocol(protocol, true, greeting.clone(), Value::Null, vec![]).await;
    assert!(matches!(
        client.publisher(Floor::Durable).await,
        Err(Error::Protocol)
    ));
    peer.await.unwrap();

    greeting["extensions"]["strict_receipt"] = json!({"version":1,"floor":"DURABLE"});
    let binding = json!({"op":"BOUND","rid":"bind","topic":"quotes","generation":1,
        "topicHandle":7,"journaled":true,"manifestHash":"manifest","layoutHash":"hash",
        "partition":0,"schemaId":42,"templateId":1,"version":1,"blockLength":41,
        "limits":greeting["limits"]});
    let ack = json!({"op":"ACK","rid":"1","level":"APPLIED","achieved":"DURABLE",
                     "offset":"1","version":"1"});
    let (client, peer) = mock_protocol(
        protocol,
        true,
        greeting,
        binding,
        vec![Message::Text(ack.to_string())],
    )
    .await;
    let mut publisher = client.publisher(Floor::Durable).await.unwrap();
    let receipt = publisher
        .publish("ACME", BODY, ("p1", 1), None)
        .await
        .unwrap();
    assert_eq!((receipt.achieved, receipt.offset), (Floor::Durable, 1));
    drop(publisher);
    peer.await.unwrap();
}
