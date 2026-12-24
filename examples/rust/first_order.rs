//! Subscribe from the current head, then correlate a write with its live update.

use std::{env, error::Error, time::Duration};

use serde_json::json;
use tokio::time::timeout;
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    timeout(Duration::from_secs(15), first_order()).await?
}

async fn first_order() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect(FailoverConfig::new([url])).await?;
    client
        .subscribe("live", "orders", Some("/region = 'EMEA'"), Start::Now)
        .await?;

    let id = format!("rust-{}", client.producer_id());
    let order = json!({
        "orderId": id, "region": "EMEA", "status": "WORKING", "quantity": 10, "filled": "0"
    });
    let ack = client.publish("orders", &id, order.clone()).await?;
    println!("ACK {id} at {} ({})", ack.offset, ack.achieved);

    while let Some(event) = client.next_event(Duration::from_secs(5)).await? {
        match event {
            Event::Upsert {
                sid,
                key,
                data,
                offset,
            } if sid == "live" && key == id => {
                if offset != ack.offset || data != order {
                    return Err("update differs from the acknowledged order".into());
                }
                println!("UPSERT {key} at {offset} {data}");
                return Ok(());
            }
            Event::Revoked { reason, .. } => return Err(reason.into()),
            Event::Diverged { .. } => return Err("leader history diverged".into()),
            _ => continue,
        }
    }
    Err("timed out waiting for the live order".into())
}
