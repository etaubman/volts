//! Inspect deterministic CLI output, including the frames received by a local broker.

use std::process::Command;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
};
use volts_model::StateMutation;
use volts_sim::{
    canonical_logical_digest, generate_logical_records, generate_state_mutation_at,
    generate_state_mutations, golden_rows, SynthConfig,
};

fn cli(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_volts-sim"))
        .env("TOKIO_WORKER_THREADS", "1")
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn offline_digest_uses_the_seed_and_only_the_requested_prefix() {
    let records = generate_logical_records(
        &SynthConfig {
            seed: 77,
            ..Default::default()
        },
        17,
    );
    assert_eq!(golden_rows(&records, 19), records);
    assert!(golden_rows(&records, 0).is_empty());
    let args = ["--seed", "77", "--count", "17", "--golden", "4", "digest"];
    let expected = format!(
        "seed=77 count=17 digest={} golden_digest={}\n",
        canonical_logical_digest(&records),
        canonical_logical_digest(&records[..4])
    );
    assert_eq!(cli(&args), expected);
    assert_eq!(cli(&args[..6]), expected);
}

#[test]
fn sequential_generation_matches_random_access_and_the_demo_barrier() {
    for seed in [0, 42, u64::MAX] {
        for (i, actual) in generate_state_mutations(seed, 128).into_iter().enumerate() {
            assert_eq!(actual, generate_state_mutation_at(seed, i));
        }
    }
    assert_eq!(
        cli(&["demo-barrier"]),
        "seed=42 barrier=3793437ef03773b05449935c502328dacb6d138d9f0b9fb28b7b023003b20e89\n"
    );
}

async fn peer(listener: TcpListener) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    let (socket, _) = listener.accept().await.unwrap();
    let mut ws = accept_hdr_async(socket, |req: &Request, mut resp: Response| {
        assert_eq!(req.uri().path(), "/v1/ws");
        assert_eq!(req.headers()["sec-websocket-protocol"], "flux.json.v1");
        resp.headers_mut()
            .insert("sec-websocket-protocol", "flux.json.v1".parse().unwrap());
        Ok(resp)
    })
    .await
    .unwrap();
    let message = ws.next().await.unwrap().unwrap();
    let hello: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(
        hello,
        json!({"op":"HELLO","rid":"sim-hello","client":"volts-sim",
                          "versions":[1],"capabilities":["snapshot","progress"]})
    );
    ws
}

#[tokio::test]
async fn stream_emits_replacements_and_deletes_in_seed_order() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    let child = tokio::task::spawn_blocking(move || {
        cli(&["stream", "--url", &url, "--rate", "1000", "--events", "7"])
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut ws = peer(listener).await;
        ws.send(Message::Text(json!({"op":"WELCOME","rid":"sim-hello","version":1}).to_string())).await.unwrap();
        let mut deletes = 0;
        for i in 0..7 {
            let msg = ws.next().await.unwrap().unwrap();
            let actual: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            let mutation = generate_state_mutation_at(42,i);
            let rid = format!("pub-{i}");
            let mut expected = json!({"op":"PUBLISH","rid":rid,"topic":"orders","key":mutation.key()});
            if let StateMutation::Replace(row) = mutation {
                expected["data"] = json!({"region":row.region,"status":row.status,"filled":row.filled.unwrap().to_string()});
            } else {
                deletes += 1;
                expected["delete"] = json!(true);
            }
            assert_eq!(actual, expected);
            ws.send(Message::Text(json!({"op":"ACK","rid":rid}).to_string())).await.unwrap();
        }
        assert_eq!(deletes, 1);
        assert_eq!(child.await.unwrap(), "");
    }).await.unwrap();
}

#[tokio::test]
async fn invalid_welcome_never_starts_publication() {
    use volts_sim::stream::{run_stream, StreamConfig};
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    let client = run_stream(StreamConfig {
        url,
        count: 1,
        ..Default::default()
    });
    let server = async {
        let mut ws = peer(listener).await;
        ws.send(Message::Text(
            json!({"op":"WELCOME","rid":"sim-hello","version":2}).to_string(),
        ))
        .await
        .unwrap();
        assert!(!matches!(ws.next().await, Some(Ok(Message::Text(_)))));
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client, server)
    })
    .await
    .unwrap();
    assert!(result.unwrap_err().to_string().contains("protocol version"));
}
