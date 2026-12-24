//! Sequential against pipelined publishing on a running broker:
//!
//! ```bash
//! cargo run --release -p volts-client --example pipelined_publish -- ws://127.0.0.1:8088/v1/ws
//! ```

use std::time::{Duration, Instant};

use serde_json::json;
use volts_client::failover::{ClientError, FailoverClient, FailoverConfig};

const WRITES: u64 = 20_000;
const TOPIC: &str = "example.pipelined";

fn report(what: &str, started: Instant, mut waits: Vec<Duration>) {
    waits.sort_unstable();
    let at = |q: f64| waits[((waits.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
    println!(
        "{what:<16} {:>8.0} writes/s  p50 {:.3} ms  p99 {:.3} ms",
        waits.len() as f64 / started.elapsed().as_secs_f64(),
        at(0.5),
        at(0.99)
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), ClientError> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "ws://127.0.0.1:8088/v1/ws".into());

    let mut client = FailoverClient::connect(FailoverConfig::new([url.clone()])).await?;
    let (started, mut waits) = (Instant::now(), Vec::new());
    for i in 0..WRITES {
        let sent = Instant::now();
        client
            .publish(TOPIC, &format!("K{}", i % 1_000), json!({"i": i}))
            .await?;
        waits.push(sent.elapsed());
    }
    report("sequential", started, waits);

    for window in [8, 32, 128] {
        let mut client = FailoverClient::connect(FailoverConfig {
            max_outstanding: window,
            ..FailoverConfig::new([url.clone()])
        })
        .await?;
        let (started, mut waits) = (Instant::now(), Vec::new());
        for i in 0..WRITES {
            client
                .submit(TOPIC, &format!("K{}", i % 1_000), json!({"i": i}))
                .await?;
            while let Some(done) = client.next_outcome(Duration::ZERO).await? {
                done.result?;
                waits.push(done.age);
            }
        }
        while let Some(done) = client.next_outcome(Duration::from_secs(10)).await? {
            done.result?;
            waits.push(done.age);
        }
        report(&format!("window of {window}"), started, waits);
    }
    Ok(())
}
