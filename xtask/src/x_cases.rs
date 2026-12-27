use anyhow::{bail, Result};
use serde::Serialize;

#[derive(Debug, Serialize)]
struct GateEvidence {
    id: String,
    status: &'static str,
    phase: &'static str,
    gap: &'static str,
    evidence_path: Option<String>,
}

pub fn run(id: &str) -> Result<()> {
    match id {
        "X01" => volts_instrument::verify_x01(),
        "X02" => volts_instrument::verify_x02(),
        "X03" => volts_instrument::verify_x03(),
        "X04" => volts_model::verify_x04().map_err(|e| anyhow::anyhow!(e)),
        "X05" => volts_model::verify_x05().map_err(|e| anyhow::anyhow!(e)),
        "X07" => volts_embed::verify_x07().map_err(|e| anyhow::anyhow!(e)),
        "X06" => volts_storage::verify_x06().map_err(|e| anyhow::anyhow!(e)),
        "X08" => volts_storage::verify_x08().map_err(|e| anyhow::anyhow!(e)),
        "X09" => volts_schema::verify_x09().map_err(|e| anyhow::anyhow!(e)),
        "X10" => volts_cli::verify_x10().map_err(|e| anyhow::anyhow!(e)),
        "X11" => volts_wasm::verify_x11().map_err(|e| anyhow::anyhow!(e)),
        "X12" => volts_shm::verify_x12().map_err(|e| anyhow::anyhow!(e)),
        "X13" => volts_cluster::verify_x13().map_err(|e| anyhow::anyhow!(e)),
        "X14" => volts_model::verify_x14().map_err(|e| anyhow::anyhow!(e)),
        "X15" => {
            if volts_parity::ci_r5_batch_complete()? {
                volts_parity::verify_x15()
            } else {
                volts_parity::verify_c01()?;
                volts_parity::verify_c02()?;
                volts_parity::verify_c03()?;
                volts_parity::verify_c04()?;
                volts_parity::verify_c05()?;
                volts_parity::verify_c06()?;
                volts_parity::write_r5_evidence()?;
                volts_parity::verify_c07()?;
                volts_parity::verify_u08()?;
                volts_parity::verify_x15()
            }
        }
        _ => blocked(id),
    }
}

fn blocked(id: &str) -> Result<()> {
    let evidence = GateEvidence {
        id: id.to_string(),
        status: "BLOCKED",
        phase: phase_for(id),
        gap: gap_for(id),
        evidence_path: None,
    };
    println!("{}", serde_json::to_string_pretty(&evidence)?);
    bail!("{id} BLOCKED: not yet implemented ({})", evidence.gap);
}

fn phase_for(id: &str) -> &'static str {
    match id {
        "X01" | "X02" | "X03" | "X04" | "X05" | "X07" => "F4-F5",
        "X06" | "X08" => "F6-F7",
        "X09" | "X10" | "X11" => "F8-F9",
        "X12" | "X13" | "X14" => "F10-F11",
        "X15" => "F12",
        _ => "unknown",
    }
}

fn gap_for(id: &str) -> &'static str {
    match id {
        "X01" => "fixed-schema allocation zero-heap route + pool exhaustion tests",
        "X02" => "CPU topology, affinity, B01/B04/B13 placement harness",
        "X03" => "bounded SPSC/MPSC rings with model-checked schedules",
        "X04" => "compiled bytecode expression engine parity with scan oracle",
        "X05" => "composite/prefix/inverted indexes with scan oracle",
        "X06" => "Prometheus/OTLP dashboards, alerts, config lifecycle",
        "X07" => "embedded public Rust application library (in-process API)",
        "X08" => "durable scheduled priority queues (V21)",
        "X09" => "multi-language bindings and schema generation",
        "X10" => "Arrow/Parquet/Protobuf analytical tooling + CLI",
        "X11" => "sandboxed WASM transform isolation",
        "X12" => "Linux shared-memory transport",
        "X13" => "multi-site DR profiles",
        "X14" => "ordered-group sequencing profiles",
        "X15" => "release qualification accounting with reference parity",
        _ => "unregistered X case",
    }
}
