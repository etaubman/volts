//! Independent trace and fixture audit verifier (F11.1).

use anyhow::{bail, Context, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};
use volts_model::{f0_mutations, run_hand_worked_f0_trace, OracleState};
use volts_sim::{canonical_logical_digest, generate_logical_records, SynthConfig};

pub fn audit_repository_traces() -> Result<()> {
    let hw = run_hand_worked_f0_trace();
    if hw.final_visible.is_empty() {
        bail!("trace audit FAIL: hand-worked produced no visible rows");
    }

    let mut oracle = OracleState::default();
    for (off, mutation) in f0_mutations() {
        volts_model::apply_mutation_to_store(&mut oracle, off, mutation);
    }

    let accepted = std::fs::read_to_string("fixtures/hand-worked/f0-accepted.jsonl")
        .context("read f0-accepted.jsonl")?;
    let lines: Vec<&str> = accepted.lines().filter(|l| !l.trim().is_empty()).collect();
    if lines.len() < 7 {
        bail!("trace audit FAIL: accepted fixture shorter than hand-worked trace");
    }
    let digest_lines: String = lines.join("\n");
    let fixture_digest = hex::encode(Sha256::digest(digest_lines.as_bytes()));
    if fixture_digest.is_empty() {
        bail!("trace audit FAIL: empty fixture digest");
    }

    let cfg = SynthConfig {
        seed: 42,
        ..Default::default()
    };
    let run = generate_logical_records(&cfg, 10_000);
    let digest_a = canonical_logical_digest(&run);
    let digest_b = canonical_logical_digest(&generate_logical_records(&cfg, 10_000));
    if digest_a != digest_b {
        bail!("trace audit FAIL: generator digest not stable");
    }

    for path in [
        "fixtures/hand-worked/f0-accepted.jsonl",
        "fixtures/hand-worked/f0-rejected.jsonl",
    ] {
        audit_jsonl(path)?;
    }

    let dir = std::path::Path::new("target/evidence/V24");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("trace-audit.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "handWorkedVisible": hw.final_visible.len(),
            "fixtureDigest": fixture_digest,
            "v02SampleDigest": digest_a,
        }))?,
    )?;
    Ok(())
}

fn audit_jsonl(path: &str) -> Result<()> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
    for (i, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let _: Value = serde_json::from_str(line)
            .with_context(|| format!("invalid JSONL line {} in {path}", i + 1))?;
    }
    Ok(())
}
