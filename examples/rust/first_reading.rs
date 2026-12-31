//! Subscribe from the current head, then correlate a write with its live update.

use std::{env, error::Error, time::Duration};

use serde_json::json;
use tokio::time::timeout;
use volts_client::failover::{Event, FailoverClient, FailoverConfig, Start};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    timeout(Duration::from_secs(15), first_reading()).await?
}

async fn first_reading() -> Result<(), Box<dyn Error>> {
    let url = env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect(FailoverConfig::new([url])).await?;
    client
        .subscribe("live", "sensors", Some("/site = 'hall-a'"), Start::Now)
        .await?;

    let id = format!("rust-{}", client.producer_id());
    let reading = json!({
        "sensorId": id, "site": "hall-a", "status": "ONLINE", "threshold": 10, "value": "0"
    });
    let ack = client.publish("sensors", &id, reading.clone()).await?;
    println!("ACK {id} at {} ({})", ack.offset, ack.achieved);

    while let Some(event) = client.next_event(Duration::from_secs(5)).await? {
        match event {
            Event::Upsert {
                sid,
                key,
                data,
                offset,
            } if sid == "live" && key == id => {
                if offset != ack.offset
                    || data["sensorId"] != reading["sensorId"]
                    || data["site"] != reading["site"]
                    || data["status"] != reading["status"]
                    || data["threshold"] != reading["threshold"]
                    || data["value"] != reading["value"]
                {
                    return Err("update differs from the acknowledged reading".into());
                }
                println!(
                    "UPSERT {key} at {offset} sensorId={} site={} status={} value={}",
                    data["sensorId"], data["site"], data["status"], data["value"]
                );
                return Ok(());
            }
            Event::Revoked { reason, .. } => return Err(reason.into()),
            Event::Diverged { .. } => return Err("leader history diverged".into()),
            _ => continue,
        }
    }
    Err("timed out waiting for the live reading".into())
}
