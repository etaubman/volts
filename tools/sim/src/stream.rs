use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error as WsError};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_model::StateMutation;
use volts_protocol::SUBPROTOCOL;

use crate::{mutations::state_mutations, SynthConfig};

#[derive(Debug, Clone)]
pub struct StreamConfig {
    pub url: String,
    pub seed: u64,
    pub rate: f64,
    pub count: usize,
    pub topic: String,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            url: "ws://127.0.0.1:9000/v1/ws".into(),
            seed: SynthConfig::default().seed,
            rate: 1000.0,
            count: usize::MAX,
            topic: "orders".into(),
        }
    }
}

/// Send a seeded sequence over one JSON session with one publish in flight.
/// The configured rate controls the delay after each reply. Network and
/// broker latency add to that interval, so this is a paced demonstration.
pub async fn run_stream(cfg: StreamConfig) -> Result<()> {
    let mut request = cfg
        .url
        .as_str()
        .into_client_request()
        .context("invalid stream URL")?;
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", ws_request_subprotocol().parse()?);
    let (mut ws, _) = connect_async(request)
        .await
        .with_context(|| format!("connect {}", cfg.url))?;
    let hello = json!({
        "op": "HELLO",
        "rid": "sim-hello",
        "versions": [1],
        "client": "volts-sim",
        "capabilities": ["snapshot","progress"]
    });
    ws.send(Message::Text(hello.to_string())).await?;
    let welcome = read_reply(&mut ws, "WELCOME", "sim-hello").await?;
    anyhow::ensure!(welcome["version"] == 1, "expected Volts protocol version 1");

    let interval = Duration::from_secs_f64(1.0 / cfg.rate.max(1.0));
    for (i, mutation) in state_mutations(cfg.seed).take(cfg.count).enumerate() {
        let rid = format!("pub-{i}");
        let frame = mutation_frame(&cfg.topic, &rid, mutation);
        ws.send(Message::Text(frame.to_string())).await?;
        read_reply(&mut ws, "ACK", &rid).await?;
        sleep(interval).await;
    }
    Ok(())
}

/// Skip transport control traffic while waiting for the one outstanding
/// request. A different request ID signals a protocol mismatch here because
/// this publisher never pipelines writes.
async fn read_reply(
    ws: &mut (impl futures_util::Stream<Item = Result<Message, WsError>> + Unpin),
    expected: &str,
    rid: &str,
) -> Result<Value> {
    while let Some(msg) = ws.next().await {
        match msg? {
            Message::Text(text) => {
                let frame: Value = serde_json::from_str(&text)?;
                if frame["op"] == "HEARTBEAT" {
                    continue;
                }
                if frame["op"] == "ERROR" {
                    anyhow::bail!("broker refused {rid}: {}", frame["code"]);
                }
                anyhow::ensure!(
                    frame["op"] == expected && frame["rid"] == rid,
                    "expected {expected} for {rid}"
                );
                return Ok(frame);
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => break,
            _ => anyhow::bail!("expected {expected} text frame"),
        }
    }
    anyhow::bail!("missing {expected} for {rid}")
}

fn mutation_frame(topic: &str, rid: &str, mutation: StateMutation) -> Value {
    use StateMutation::*;
    let mut frame = json!({"op": "PUBLISH", "rid": rid, "topic": topic, "key": mutation.key()});
    let expected = match &mutation {
        ReplaceIf {
            expected_version, ..
        }
        | DeleteIf {
            expected_version, ..
        }
        | PatchIf {
            expected_version, ..
        } => *expected_version,
        Expire {
            scheduled_version, ..
        } => Some(*scheduled_version),
        Evict { version, .. } => Some(*version),
        _ => None,
    };
    if let Some(version) = expected {
        frame["expectedVersion"] = json!(version.to_string());
    }
    match mutation {
        Replace(row) | ReplaceIf { row, .. } => {
            frame["data"] = json!({
                "region": row.region, "status": row.status, "filled": row.filled_qty().to_string()
            });
        }
        Delete { .. } | DeleteIf { .. } | Expire { .. } | Evict { .. } => {
            frame["delete"] = json!(true);
        }
        Patch {
            base_version, ops, ..
        }
        | PatchIf {
            base_version, ops, ..
        } => {
            frame["op"] = json!("PATCH");
            frame["baseVersion"] = json!(base_version.to_string());
            frame["ops"] = json!(ops);
        }
    }
    frame
}

pub fn ws_request_subprotocol() -> &'static str {
    SUBPROTOCOL
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_model::{OrderRow, PatchOp, StateMutation::*};

    #[test]
    fn conditional_operations_keep_exact_versions_in_the_wire_frame() {
        let key = || "K".to_owned();
        let expected_version = Some(u64::MAX);
        let row = OrderRow {
            key: key(),
            region: "APAC".into(),
            status: "WORKING".into(),
            filled: Some(7),
        };
        let replace = mutation_frame(
            "orders",
            "1",
            ReplaceIf {
                row,
                expected_version,
            },
        );
        assert_eq!(replace["data"]["filled"], "7");
        assert_eq!(replace["expectedVersion"], u64::MAX.to_string());
        for mutation in [
            DeleteIf {
                key: key(),
                expected_version,
            },
            Expire {
                key: key(),
                scheduled_version: u64::MAX,
            },
            Evict {
                key: key(),
                version: u64::MAX,
            },
        ] {
            assert_eq!(
                mutation_frame("orders", "2", mutation),
                json!({
                    "op":"PUBLISH", "topic":"orders", "key":"K", "rid":"2",
                    "delete":true, "expectedVersion":u64::MAX.to_string()
                })
            );
        }
        let ops = vec![PatchOp::Increment {
            field: "filled".into(),
            delta: 3,
        }];
        let patch = mutation_frame(
            "orders",
            "3",
            Patch {
                key: key(),
                base_version: 9,
                ops: ops.clone(),
            },
        );
        assert_eq!(
            patch,
            json!({"op":"PATCH", "rid":"3", "topic":"orders", "key":"K",
            "baseVersion":"9","ops":[{"kind":"INCREMENT","field":"filled","delta":3}]})
        );
        let guarded = mutation_frame(
            "orders",
            "3",
            PatchIf {
                key: key(),
                base_version: 9,
                ops,
                expected_version,
            },
        );
        assert_eq!(guarded["expectedVersion"], u64::MAX.to_string());
        assert_eq!(guarded["ops"], patch["ops"]);
    }

    #[tokio::test]
    async fn only_matching_replies_complete_a_write() {
        use futures_util::stream::iter;
        for (msg, error) in [
            (Message::Close(None), "missing ACK"),
            (Message::Binary(vec![]), "expected ACK text frame"),
            (
                Message::Text(json!({"op":"ACK","rid":"wrong"}).to_string()),
                "expected ACK for pub",
            ),
            (
                Message::Text(json!({"op":"ERROR","code":"DENIED"}).to_string()),
                "DENIED",
            ),
        ] {
            let result = read_reply(&mut iter([Ok(msg)]), "ACK", "pub").await;
            assert!(result.unwrap_err().to_string().contains(error));
        }
        let mut frames = iter([
            Ok(Message::Ping(vec![])),
            Ok(Message::Text(json!({"op":"HEARTBEAT"}).to_string())),
            Ok(Message::Text(json!({"op":"ACK","rid":"pub"}).to_string())),
        ]);
        assert_eq!(
            read_reply(&mut frames, "ACK", "pub").await.unwrap()["rid"],
            "pub"
        );
    }
}
