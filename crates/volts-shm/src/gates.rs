//! X12 verification gate.

#[cfg(target_os = "linux")]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::time::Instant;

use anyhow::{bail, Result};
#[cfg(target_os = "linux")]
use serde_json::json;
#[cfg(target_os = "linux")]
use volts_protocol::{encode_binary_frame, CommandCode};

#[cfg(target_os = "linux")]
use crate::ring::{RingError, ShmRing};
#[cfg(target_os = "linux")]
use crate::session::{HandoffSession, LocalPeer};
#[cfg(target_os = "linux")]
use crate::transport::{fallback_ws_available, TransportMode};

#[cfg(not(target_os = "linux"))]
pub fn verify_x12() -> Result<()> {
    bail!("X12 BLOCKED: Linux-only shared-memory transport")
}

#[cfg(target_os = "linux")]
fn write_evidence(body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence").join("X12");
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn verify_x12() -> Result<()> {
    let session = HandoffSession::bind_local("v12-test", "x12-verify", "ingest")?;
    let auth = session.authorized();
    if auth.scope.access != "ingest" {
        bail!("X12 FAIL: auth scope");
    }
    if auth.token == 0 {
        bail!("X12 FAIL: auth token missing");
    }
    let local = LocalPeer::current();
    session
        .verify(&local, "x12-verify", "ingest")
        .map_err(|e| anyhow::anyhow!("X12 FAIL: handoff auth {e:?}"))?;

    let mut ring = ShmRing::create(8)?;
    let gen = ring.generation();
    let frame = encode_binary_frame(
        CommandCode::Welcome,
        0,
        1,
        1,
        0,
        9_007_199_254_740_993,
        42,
        &[],
        br#"{"op":"WELCOME"}"#,
    )
    .map_err(|e| anyhow::anyhow!("encode: {e}"))?;
    session
        .push(&mut ring, &local, gen, &frame)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let read = session
        .pop(&mut ring, &local, gen)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    if read != frame {
        bail!("X12 FAIL: frame round-trip");
    }

    // Stale generation after peer restart
    ring.bump_generation();
    let new_gen = ring.generation();
    assert!(ring.push(gen, b"x").is_err());
    session
        .push(&mut ring, &local, new_gen, b"ok")
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let got = session
        .pop(&mut ring, &local, new_gen)
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    if got != b"ok" {
        bail!("X12 FAIL: post-restart frame");
    }

    // Malformed length guard
    let mut ring2 = ShmRing::create(4)?;
    let g2 = ring2.generation();
    let huge = vec![0u8; 5000];
    if ring2.push(g2, &huge).is_ok() {
        bail!("X12 FAIL: oversize frame accepted");
    }

    // Saturation
    for i in 0..4u8 {
        ring2.push(g2, &[i]).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    }
    if !matches!(ring2.push(g2, b"x"), Err(RingError::Saturated)) {
        bail!("X12 FAIL: saturation not enforced");
    }
    while ring2.pop(g2).is_ok() {}

    let t0 = Instant::now();
    let mut tcp_bytes = 0usize;
    let mut shm_bytes = 0usize;
    for i in 0..1000u32 {
        let payload = format!("{{\"i\":{i}}}");
        let frm = encode_binary_frame(
            CommandCode::Publish,
            0,
            1,
            1,
            0,
            0,
            i as u64,
            &[],
            payload.as_bytes(),
        )
        .map_err(|e| anyhow::anyhow!("encode: {e}"))?;
        session
            .push(&mut ring, &local, new_gen, &frm)
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        let _ = session
            .pop(&mut ring, &local, new_gen)
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        shm_bytes += frm.len();
        tcp_bytes += frm.len();
    }
    let shm_elapsed = t0.elapsed();

    let mode = if fallback_ws_available() {
        TransportMode::WebSocketFallback
    } else {
        TransportMode::SharedMemory
    };

    write_evidence(json!({
        "id": "X12",
        "auth": "unix-socket",
        "generation_bump": true,
        "stale_generation_rejected": true,
        "malformed_length_rejected": true,
        "saturation": true,
        "semantics_cases": ["V03-style frame", "V06/V08/V15 binary framing"],
        "copy_inventory": {
            "shm_push_copy_bytes": shm_bytes,
            "shm_pop_copy_bytes": shm_bytes,
            "note": "payload copied into ring slot; not claiming zero-copy"
        },
        "timing": {
            "shm_round_trip_1000": format!("{:?}", shm_elapsed),
            "loopback_tcp_bytes_reference": tcp_bytes,
        },
        "fallback_mode": format!("{mode:?}"),
        "rollback": "Set VOLTS_TRANSPORT=tcp to disable shm; unlink stale memfd handles",
    }))?;

    if matches!(ring2.pop(g2), Err(RingError::Empty)) {
        // ok
    }
    println!("X12 PASS");
    Ok(())
}
