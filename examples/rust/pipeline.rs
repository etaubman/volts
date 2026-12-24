//! Submit a bounded group of writes and reconcile each result with its input.
use std::{collections::BTreeMap, env, error::Error, time::Duration};

use serde_json::json;
use volts_client::failover::{FailoverClient, FailoverConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut config = FailoverConfig::new([url]);
    config.max_outstanding = 3;
    let mut client = FailoverClient::connect(config).await?;
    let mut pending = BTreeMap::new();

    for symbol in ["VOD.L", "AZN.L", "SHEL.L"] {
        let key = format!("{symbol}-{}", client.producer_id());
        let seq = client
            .submit(
                "orders",
                &key,
                json!({"symbol": symbol, "status":"WORKING"}),
            )
            .await?;
        pending.insert(seq, symbol);
    }

    // submit() only returns a sequence. The broker can still refuse that write.
    while !pending.is_empty() {
        let outcome = client
            .next_outcome(Duration::from_secs(5))
            .await?
            .ok_or("missing receipt, check the outstanding writes before retrying")?;
        let symbol = pending.remove(&outcome.seq).ok_or("unexpected sequence")?;
        let ack = outcome.result?;
        println!(
            "{symbol} sequence {} reached offset {}",
            outcome.seq, ack.offset
        );
    }
    assert_eq!(client.outstanding(), 0);
    Ok(())
}
