//! Open a new session and recover a change published after a saved offset.
use std::{env, error::Error, time::Duration};

use serde_json::json;
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let config = FailoverConfig::new([url]);
    let mut writer = FailoverClient::connect(config.clone()).await?;
    let key = format!("reading-{}", writer.producer_id());
    let first = writer
        .publish("sensors", &key, json!({"value":"0"}))
        .await?;
    // Treat the first state as processed. In an application, save its offset
    // together with the state, after the business operation has succeeded.
    let saved = first.offset;
    let update = writer
        .publish("sensors", &key, json!({"value":"25"}))
        .await?;
    drop(writer);

    let mut reader = FailoverClient::connect(config).await?;
    let filter = format!("/key = '{key}'");
    reader
        .subscribe("catchup", "sensors", Some(&filter), Start::After(saved))
        .await?;
    loop {
        match reader.next_event(Duration::from_secs(5)).await? {
            Some(Event::FailedOver { .. }) => continue,
            Some(Event::Upsert {
                key: k,
                offset,
                data,
                ..
            }) => {
                assert_eq!(k, key);
                assert_eq!(offset, update.offset);
                assert_eq!(data["value"], "25");
                println!("Resumed after {saved}, recovered {key} at {offset}");
                return Ok(());
            }
            other => return Err(format!("expected the missed update, got {other:?}").into()),
        }
    }
}
