//! Replace a quote at a stable key and compare the two publish receipts.
use std::{env, error::Error};

use serde_json::json;
use volts_client::failover::{FailoverClient, FailoverConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect(FailoverConfig::new([url])).await?;
    let key = format!("VOD.L-{}", client.producer_id());

    // Prices are integers in hundredths of a penny.
    let mut previous = None;
    for bid in [7230, 7235] {
        let quote = json!({"symbol": "VOD.L", "bid": bid, "ask": bid + 2});
        let ack = client.publish("quotes", &key, quote).await?;
        if let Some(offset) = previous {
            assert!(ack.offset > offset);
        }
        println!(
            "{key} bid {bid} at offset {} ({})",
            ack.offset, ack.achieved
        );
        previous = Some(ack.offset);
    }
    Ok(())
}
