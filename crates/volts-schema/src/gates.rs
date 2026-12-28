//! X09 verification — deterministic schema generation.

use std::path::Path;

use serde_json::json;

use crate::{
    digest_strings, generate_ffi_h, generate_rust, generate_typescript, load_trade_order_schema,
    parse_record_schema, validate_record_json, SchemaGenerationError,
};

pub fn verify_x09() -> anyhow::Result<()> {
    let root = Path::new(".");
    let schema = load_trade_order_schema(root)?;
    gate_supported_subset_contract()?;
    let out_dir = Path::new("target/schema-gen/x09");
    std::fs::create_dir_all(out_dir)?;

    let rust = generate_rust(&schema);
    let ts = generate_typescript(&schema);
    let ffi = generate_ffi_h(&schema);

    let rust_path = out_dir.join("trade_order.rs");
    let ts_path = out_dir.join("trade_order.ts");
    let ffi_path = out_dir.join("trade_order.h");
    std::fs::write(&rust_path, &rust)?;
    std::fs::write(&ts_path, &ts)?;
    std::fs::write(&ffi_path, &ffi)?;

    let rust2 = generate_rust(&schema);
    let ts2 = generate_typescript(&schema);
    let ffi2 = generate_ffi_h(&schema);
    if rust != rust2 || ts != ts2 || ffi != ffi2 {
        anyhow::bail!("X09 FAIL: non-deterministic generation");
    }

    let digest_a = digest_strings(&[&rust, &ts, &ffi]);

    let golden_path = Path::new("fixtures/schema/x09-artifact.sha256");
    if golden_path.exists() {
        let expected = std::fs::read_to_string(golden_path)?.trim().to_string();
        if expected != digest_a {
            anyhow::bail!("X09 FAIL: digest mismatch expected={expected} got={digest_a}");
        }
    } else {
        std::fs::create_dir_all("fixtures/schema")?;
        std::fs::write(golden_path, format!("{digest_a}\n"))?;
    }

    roundtrip_wire_fixtures(&schema)?;

    let evidence = json!({
        "status": "PASS",
        "digest": digest_a,
        "artifacts": ["rust", "typescript", "ffi_h"],
        "golden": "fixtures/schema/x09-artifact.sha256"
    });
    let ev_dir = Path::new("target/evidence/X09");
    std::fs::create_dir_all(ev_dir)?;
    std::fs::write(
        ev_dir.join("manifest.json"),
        serde_json::to_vec_pretty(&evidence)?,
    )?;

    println!("X09 PASS digest={digest_a}");
    Ok(())
}

fn roundtrip_wire_fixtures(schema: &crate::RecordSchema) -> anyhow::Result<()> {
    let fixture = Path::new("fixtures/schema/sample-order.json");
    let raw = std::fs::read_to_string(fixture)?;
    let v: serde_json::Value = serde_json::from_str(&raw)?;
    validate_record_json(&v, schema).map_err(|e| anyhow::anyhow!("X09 FAIL: {e}"))?;
    let qty = v
        .get("quantity")
        .and_then(|q| q.as_str())
        .ok_or_else(|| anyhow::anyhow!("quantity must be decimal string"))?;
    if qty.parse::<i64>().is_err() {
        anyhow::bail!("X09 FAIL: quantity not i64 string");
    }
    Ok(())
}

/// Gate-level negative controls: unsupported schema features fail before codegen.
fn gate_supported_subset_contract() -> anyhow::Result<()> {
    let reject = |label: &str, v: serde_json::Value| -> anyhow::Result<()> {
        match parse_record_schema(&v) {
            Ok(_) => anyhow::bail!("X09 FAIL: expected rejection for {label}"),
            Err(SchemaGenerationError { code, detail, .. }) => {
                if code != "UNSUPPORTED_KEYWORD" && code != "UNSUPPORTED_TYPE" {
                    anyhow::bail!("X09 FAIL: {label} wrong code {code}: {detail}");
                }
                Ok(())
            }
        }
    };

    reject(
        "oneOf",
        json!({
            "type": "object",
            "additionalProperties": false,
            "oneOf": [{ "type": "object" }],
            "properties": { "a": { "type": "string" } }
        }),
    )?;
    reject(
        "patternProperties",
        json!({
            "type": "object",
            "additionalProperties": false,
            "patternProperties": { "^x": { "type": "string" } }
        }),
    )?;
    reject(
        "field $ref",
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "a": { "$ref": "#/defs/A" } }
        }),
    )?;

    let semantics = parse_record_schema(&json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["need"],
        "properties": {
            "need": { "type": "string" },
            "opt": { "type": "string" },
            "withDefault": { "type": "boolean", "default": false },
            "nullable": { "type": ["string", "null"] }
        }
    }))?;
    let by_name: std::collections::BTreeMap<_, _> = semantics
        .fields
        .iter()
        .map(|f| (f.json_name.as_str(), f))
        .collect();
    assert!(by_name["need"].required && !by_name["need"].nullable);
    assert!(!by_name["opt"].required && !by_name["opt"].nullable);
    assert!(!by_name["withDefault"].required && by_name["withDefault"].default.is_some());
    assert!(!by_name["nullable"].required && by_name["nullable"].nullable);

    validate_record_json(
        &json!({ "need": "x", "nullable": null }),
        &semantics,
    )
    .map_err(|e| anyhow::anyhow!("X09 FAIL: semantics fixture: {e}"))?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn x09_gate_subset_contract() {
        gate_supported_subset_contract().expect("gate contract");
    }

    #[test]
    fn x09_roundtrip_sample_fixture() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let schema = load_trade_order_schema(&root).expect("load trade order");
        let fixture = root.join("fixtures/schema/sample-order.json");
        let raw = std::fs::read_to_string(&fixture).expect("read sample fixture");
        let v: serde_json::Value = serde_json::from_str(&raw).expect("parse sample");
        validate_record_json(&v, &schema).expect("validate sample");
    }
}