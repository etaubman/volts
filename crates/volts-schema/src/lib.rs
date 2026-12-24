//! Generate Rust, TypeScript and C declarations from the trade order schema.
//!
//! All emitters consume the same ordered [`RecordSchema`]. Keep field order
//! stable across generators because it determines the C layout as well as
//! the text used for fixture comparisons.

mod gates;

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub use gates::verify_x09;

#[derive(Debug, Clone)]
pub struct FieldSpec {
    pub name: String,
    pub json_name: String,
    pub rust_type: String,
    pub ts_type: String,
    pub optional: bool,
}

#[derive(Debug, Clone)]
pub struct RecordSchema {
    pub title: String,
    pub fields: Vec<FieldSpec>,
}

/// Read the repository’s trade order fixture and normalize its supported
/// field types. Quantities stay strings in both languages to preserve the
/// wire representation across JavaScript and Rust.
pub fn load_trade_order_schema(root: &Path) -> anyhow::Result<RecordSchema> {
    let path = root.join("spec/v1/trade-order.schema.json");
    let raw = std::fs::read_to_string(&path)?;
    let v: serde_json::Value = serde_json::from_str(&raw)?;
    let props = v
        .get("properties")
        .and_then(|p| p.as_object())
        .ok_or_else(|| anyhow::anyhow!("missing properties"))?;
    let required: Vec<String> = v
        .get("required")
        .and_then(|r| r.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let mut fields = Vec::new();
    for (json_name, spec) in props {
        let typ = spec
            .get("type")
            .and_then(|t| t.as_str())
            .unwrap_or("string");
        let (rust_type, ts_type) = match typ {
            "boolean" => ("bool".into(), "boolean".into()),
            "string" if json_name == "quantity" => ("String".into(), "string".into()),
            "string" => ("String".into(), "string".into()),
            _ => ("String".into(), "string".into()),
        };
        let name = camel_to_snake(json_name);
        let optional = !required.iter().any(|r| r == json_name) || spec.get("default").is_some();
        fields.push(FieldSpec {
            name,
            json_name: json_name.clone(),
            rust_type,
            ts_type,
            optional,
        });
    }
    // Schema object member order must not affect the generated ABI.
    fields.sort_by(|a, b| a.json_name.cmp(&b.json_name));
    Ok(RecordSchema {
        title: v
            .get("title")
            .and_then(|t| t.as_str())
            .unwrap_or("Record")
            .into(),
        fields,
    })
}

pub fn generate_rust(schema: &RecordSchema) -> String {
    let mut out = String::from("//! @generated — do not edit\n\n");
    out.push_str("#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]\n");
    out.push_str(&format!("pub struct {} {{\n", schema.title));
    for f in &schema.fields {
        let serde_attr = if f.json_name != f.name {
            format!("    #[serde(rename = \"{}\")]\n", f.json_name)
        } else {
            String::new()
        };
        let ty = if f.optional {
            format!("Option<{}>", f.rust_type)
        } else {
            f.rust_type.clone()
        };
        out.push_str(&serde_attr);
        out.push_str(&format!("    pub {}: {},\n", f.name, ty));
    }
    out.push_str("}\n");
    out
}

pub fn generate_typescript(schema: &RecordSchema) -> String {
    let mut out = String::from("/** @generated — do not edit */\n");
    out.push_str(&format!("export type {} = {{\n", schema.title));
    for f in &schema.fields {
        let opt = if f.optional { "?" } else { "" };
        out.push_str(&format!("  {}{}: {};\n", f.json_name, opt, f.ts_type));
    }
    out.push('}');
    out.push('\n');
    out
}

/// Emit the C layout consumed by the Python fixture, with one byte per boolean.
pub fn generate_ffi_h(schema: &RecordSchema) -> String {
    let mut out = String::from("/* @generated — C ABI contract for Python ctypes */\n");
    out.push_str("#pragma once\n#include <stdint.h>\n\n");
    out.push_str(&format!(
        "typedef struct volts_{} {{\n",
        schema.title.to_ascii_lowercase()
    ));
    for f in &schema.fields {
        let c_ty = if f.rust_type == "bool" {
            "uint8_t"
        } else {
            "const char*"
        };
        out.push_str(&format!("  {} {};\n", c_ty, f.name));
    }
    out.push_str("} volts_TradeOrder;\n");
    out
}

pub fn digest_strings(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p.as_bytes());
    }
    hex::encode(h.finalize())
}

/// Hash sorted paths along with their file contents. Use the same path
/// base across runs so moving a checkout does not change the input names.
pub fn digest_artifacts(paths: &[PathBuf]) -> anyhow::Result<String> {
    let mut paths_sorted = paths.to_vec();
    paths_sorted.sort();
    let mut h = Sha256::new();
    for p in paths_sorted {
        h.update(p.to_string_lossy().as_bytes());
        h.update(std::fs::read(p)?);
    }
    Ok(hex::encode(h.finalize()))
}

fn camel_to_snake(s: &str) -> String {
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}
