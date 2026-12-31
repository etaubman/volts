//! Replace a reading at a stable key and compare the two publish receipts.
use std::{env, error::Error};

use serde_json::json;
use volts_client::failover::{FailoverClient, FailoverConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect(FailoverConfig::new([url])).await?;
    let key = format!("sensor-a-{}", client.producer_id());

    // Config revisions are integers.
    let mut previous = None;
    for revision in [7230, 7235] {
        let reading = json!({"sensor": "sensor-a", "revision": revision, "ttl": revision + 2});
        let ack = client.publish("config", &key, reading).await?;
        if let Some(offset) = previous {
            assert!(ack.offset > offset);
        }
        println!(
            "{key} revision {revision} at offset {} ({})",
            ack.offset, ack.achieved
        );
        previous = Some(ack.offset);
    }
    Ok(())
}
