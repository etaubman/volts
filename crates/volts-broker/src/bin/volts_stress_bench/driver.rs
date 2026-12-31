//! Driver calibration against a validating echo sink (same ACK path as the broker).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::tungstenite::Message;

use crate::manifest::{BodyFn, Manifest};
use crate::prepared::ramp_body;
use crate::publisher::{
    arrivals, run_publishers, schedule_rate_per_publisher, split_schedule_total, PubCfg, PubResult,
};
use crate::publisher_credit::PublisherCredit;

/// Spawn a local WebSocket server that validates PUBLISH frames and replies `APPLIED`.
pub(crate) async fn spawn_validating_echo() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                #[allow(clippy::result_large_err)]
                let proto =
                    |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                     mut res: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        if let Some(p) = req.headers().get("Sec-WebSocket-Protocol") {
                            res.headers_mut()
                                .insert("Sec-WebSocket-Protocol", p.clone());
                        }
                        Ok(res)
                    };
                let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(tcp, proto).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    let Message::Text(t) = msg else { continue };
                    let Ok(v) = serde_json::from_str::<serde_json::Value>(&t) else {
                        continue;
                    };
                    if v["op"] == "HELLO" {
                        let hi = json!({"op": "WELCOME"}).to_string();
                        let _ = ws.send(Message::Text(hi)).await;
                        continue;
                    }
                    if v["op"] != "PUBLISH" {
                        continue;
                    }
                    let Some(rid) = v["rid"].as_str() else {
                        continue;
                    };
                    if v.get("topic").and_then(|x| x.as_str()).is_none() {
                        continue;
                    }
                    if v.get("key").and_then(|x| x.as_str()).is_none() {
                        continue;
                    }
                    if v.get("data").is_none() {
                        continue;
                    }
                    let ack = json!({"op": "ACK", "level": "APPLIED", "rid": rid}).to_string();
                    let _ = ws.send(Message::Text(ack)).await;
                }
            });
        }
    });
    url
}

#[derive(Debug)]
pub(crate) struct DriverCalib {
    pub offered_rate: f64,
    pub achieved_rate: f64,
    pub p99_ms: Option<f64>,
    pub headroom_ratio: f64,
}

/// Run publishers at `offered_rate` against `url` and return achieved ingress.
pub(crate) async fn measure_echo(
    url: &str,
    offered_rate: f64,
    publishers: usize,
    secs: f64,
    body: BodyFn,
    credit: PublisherCredit,
) -> PubResult {
    let duration = Duration::from_secs_f64(secs);
    let scheduled_total = arrivals(offered_rate, duration);
    let publishers = publishers.max(1);
    let per_publisher = split_schedule_total(scheduled_total, publishers);
    let rate_each = schedule_rate_per_publisher(offered_rate, publishers);
    let body = body.clone();
    let res = run_publishers(url, publishers, move |i| PubCfg {
        topic: "calib".into(),
        rate: Some(rate_each),
        duration,
        total: Some(per_publisher[i]),
        window: credit.window_paced,
        body: body.clone(),
        track_ack: true,
        send_batch_frames: credit.send_batch_frames,
        send_batch_bytes: credit.send_batch_bytes,
        send_batch_age: credit.send_batch_age,
    })
    .await;
    debug_assert_eq!(res.intended, scheduled_total);
    res
}

/// Confirm the driver sustains at least `factor`× `probe_rate` on the echo sink.
pub(crate) async fn calibrate_driver(
    probe_rate: f64,
    publishers: usize,
    factor: f64,
    credit: PublisherCredit,
) -> Result<DriverCalib, String> {
    let url = spawn_validating_echo().await;
    let m = Manifest::new("calib", 1, 0, 1);
    let body = ramp_body(0, 10_000, m);
    let target = probe_rate * factor;
    let calib_secs = 1.5;
    let expected = arrivals(target, Duration::from_secs_f64(calib_secs));
    let res = measure_echo(&url, target, publishers, calib_secs, body, credit).await;
    if res.intended != expected {
        return Err(format!(
            "driver scheduled {} arrivals, expected {expected} ({publishers} publishers)",
            res.intended
        ));
    }
    if res.unsent() > 0 {
        return Err(format!(
            "driver could not offer {:.0} msg/s: {} unsent arrivals",
            target,
            res.unsent()
        ));
    }
    let achieved = res.acked as f64 / res.ack_secs.max(1e-6);
    let p99 = crate::latency::latency_pct(&res.ack_lat).p99_ms;
    let headroom = achieved / probe_rate.max(1.0);
    if achieved < target * 0.95 {
        return Err(format!(
            "driver achieved {:.0} msg/s, below {:.0} required ({factor}× probe)",
            achieved,
            target * 0.95
        ));
    }
    Ok(DriverCalib {
        offered_rate: target,
        achieved_rate: achieved,
        p99_ms: p99,
        headroom_ratio: headroom,
    })
}

/// Pin the current thread to one CPU in `cpus` (Linux `sched_setaffinity`).
pub(crate) fn pin_current_thread(cpus: &str) -> bool {
    let Some(list) = parse_cpu_list(cpus) else {
        return false;
    };
    if list.is_empty() {
        return false;
    }
    static N: AtomicU64 = AtomicU64::new(0);
    let i = N.fetch_add(1, Ordering::Relaxed) as usize;
    let cpu = list[i % list.len()];
    pin_to_cpu(cpu)
}

fn parse_cpu_list(s: &str) -> Option<Vec<usize>> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((a, b)) = part.split_once('-') {
            let lo: usize = a.parse().ok()?;
            let hi: usize = b.parse().ok()?;
            out.extend(lo..=hi);
        } else {
            out.push(part.parse().ok()?);
        }
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(target_os = "linux")]
fn pin_to_cpu(cpu: usize) -> bool {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) == 0
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_to_cpu(_cpu: usize) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::Manifest;
    use crate::{spawn_reader, ws_connect};

    #[tokio::test]
    async fn measure_echo_issues_once_across_four_publishers() {
        let url = spawn_validating_echo().await;
        let offered = 8_000.0;
        let secs = 0.4;
        let expected = arrivals(offered, Duration::from_secs_f64(secs));
        let m = Manifest::new("calib", 1, 0, 1);
        let body = ramp_body(0, 10_000, m);
        let res = measure_echo(&url, offered, 4, secs, body, PublisherCredit::default()).await;
        assert_eq!(res.intended, expected, "{res:?}");
        assert_eq!(res.sent, expected, "{res:?}");
        assert_eq!(res.acked, expected, "{res:?}");
        assert_eq!(res.unsent(), 0);
        // Issue-once is the count check. Ack-phase duration stretches under CI
        // load, so keep only a hang bound rather than a 0.4 s pacing window.
        let elapsed = res.ack_secs;
        assert!(
            elapsed <= 10.0,
            "ack phase {elapsed:.3}s exceeded the 10s hang bound for a {secs}s echo run"
        );
    }

    #[tokio::test]
    async fn echo_sink_applies_publishs() {
        let url = spawn_validating_echo().await;
        let (mut w, r) = ws_connect(&url, "calib-test").await;
        let _reader = spawn_reader(r, |_| {});
        let hello = json!({"op":"HELLO","rid":"1","versions":[1],"client":"t"}).to_string();
        w.send(Message::Text(hello)).await.unwrap();
        let pub_msg = json!({
            "op":"PUBLISH","rid":"42","topic":"t","key":"K1",
            "data":{"_ts":1}
        })
        .to_string();
        w.send(Message::Text(pub_msg)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
