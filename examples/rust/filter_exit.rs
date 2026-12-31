//! Watch one online sensor enter a view, then leave when it goes offline.
use std::{env, error::Error, time::Duration};

use serde_json::json;
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect(FailoverConfig::new([url])).await?;
    let key = format!("reading-{}", client.producer_id());
    let filter = format!("/key = '{key}' AND /status = 'ONLINE'");
    client
        .subscribe("open", "sensors", Some(&filter), Start::Now)
        .await?;

    for status in ["ONLINE", "OFFLINE"] {
        let ack = client
            .publish("sensors", &key, json!({"status": status}))
            .await?;
        loop {
            match client.next_event(Duration::from_secs(5)).await? {
                Some(Event::FailedOver { .. }) => continue,
                Some(Event::Upsert { key: k, offset, .. }) if status == "ONLINE" => {
                    assert_eq!((k, offset), (key.clone(), ack.offset));
                    println!("Visible {key}");
                }
                Some(Event::Remove {
                    key: k,
                    offset,
                    reason,
                    ..
                }) if status == "OFFLINE" => {
                    assert_eq!((k, offset), (key.clone(), ack.offset));
                    assert_eq!(reason, "FILTER_EXIT");
                    println!("{reason} {key} remains on the topic");
                }
                other => {
                    return Err(format!("expected a change for {status}, got {other:?}").into())
                }
            }
            break;
        }
    }
    Ok(())
}
