use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_protocol::SUBPROTOCOL;

use crate::{generate_state_mutations, SynthConfig};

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

pub async fn run_stream(cfg: StreamConfig) -> Result<()> {
    let (ws, _) = connect_async(&cfg.url)
        .await
        .with_context(|| format!("connect {}", cfg.url))?;
    let (mut write, mut read) = ws.split();

    let hello = json!({
        "op": "HELLO",
        "rid": "sim-hello",
        "versions": [1],
        "client": "volts-sim",
        "capabilities": ["snapshot","progress"]
    });
    write.send(Message::Text(hello.to_string())).await?;

    let welcome = read
        .next()
        .await
        .context("missing WELCOME")?
        .context("ws error")?;
    welcome.into_text().context("expected WELCOME text frame")?;

    let mutations = generate_state_mutations(cfg.seed, cfg.count.min(100_000_000));
    let interval = Duration::from_secs_f64(1.0 / cfg.rate.max(1.0));

    for (i, mutation) in mutations.iter().enumerate().take(cfg.count) {
        let (key, data, delete) = match mutation {
            volts_model::StateMutation::Replace(row)
            | volts_model::StateMutation::ReplaceIf { row, .. } => (
                row.key.clone(),
                Some(json!({
                    "region": row.region,
                    "status": row.status,
                    "filled": row.filled_qty().to_string()
                })),
                false,
            ),
            volts_model::StateMutation::Delete { key }
            | volts_model::StateMutation::DeleteIf { key, .. }
            | volts_model::StateMutation::Expire { key, .. } => (key.clone(), None, true),
            volts_model::StateMutation::Patch {
                key,
                base_version,
                ops,
            } => {
                let patch_frame = json!({
                    "op": "PATCH",
                    "rid": format!("pub-{i}"),
                    "topic": cfg.topic,
                    "key": key,
                    "baseVersion": base_version.to_string(),
                    "ops": ops
                });
                let text = serde_json::to_string(&patch_frame)?;
                write
                    .send(tokio_tungstenite::tungstenite::Message::Text(text))
                    .await?;
                if interval > Duration::ZERO {
                    tokio::time::sleep(interval).await;
                }
                continue;
            }
            volts_model::StateMutation::PatchIf {
                key,
                base_version,
                expected_version,
                ops,
            } => {
                let patch_frame = json!({
                    "op": "PATCH",
                    "rid": format!("pub-{i}"),
                    "topic": cfg.topic,
                    "key": key,
                    "baseVersion": base_version.to_string(),
                    "expectedVersion": expected_version.map(|v| v.to_string()),
                    "ops": ops
                });
                let text = serde_json::to_string(&patch_frame)?;
                write
                    .send(tokio_tungstenite::tungstenite::Message::Text(text))
                    .await?;
                if interval > Duration::ZERO {
                    tokio::time::sleep(interval).await;
                }
                continue;
            }
        };
        let rid = format!("pub-{i}");
        let frame = if delete {
            json!({
                "op": "PUBLISH",
                "rid": rid,
                "topic": cfg.topic,
                "key": key,
                "delete": true
            })
        } else {
            json!({
                "op": "PUBLISH",
                "rid": rid,
                "topic": cfg.topic,
                "key": key,
                "data": data
            })
        };
        write.send(Message::Text(frame.to_string())).await?;
        if let Some(Ok(msg)) = read.next().await {
            if msg.is_close() {
                break;
            }
        }
        sleep(interval).await;
    }
    Ok(())
}

pub fn ws_request_subprotocol() -> &'static str {
    SUBPROTOCOL
}
