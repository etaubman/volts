//! Query sensors with a JSON plan on a negotiated Rust session.

use serde_json::json;
use volts_client::failover::{FailoverClient, FailoverConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("VOLTS_WS_URL").unwrap_or_else(|_| "ws://127.0.0.1:9000/v1/ws".into());
    let mut client = FailoverClient::connect_dx(FailoverConfig::new([url])).await?;
    client
        .publish("sensors", "S-1048", json!({"status":"ONLINE","value":"0"}))
        .await?;
    let mut topic = client.topic("sensors");
    let plan = json!({
        "filter": {"v":1,"op":"eq","field":"/status","value":{"type":"string","value":"ONLINE"}},
        "select": ["/status","/value"],
        "sort": [{"field":"/value","dir":"desc"}],
        "limit": 20
    });
    let mut rows = 0usize;
    topic
        .query(plan, json!({}), 20, |page| {
            rows += page.value.len();
            true
        })
        .await?;
    if rows == 0 {
        return Err("expected at least one ONLINE row".into());
    }
    println!("rows {rows}");
    Ok(())
}
