//! Generate Rust, TypeScript and C declarations from a documented JSON Schema subset.
//!
//! # Supported subset (X09 / volts-schema)
//!
//! **Root object** keys: `title`, `type` (`"object"` only), `properties`, `required`,
//! `additionalProperties` (must be `false`), plus informational `$schema` and `$id`.
//!
//! **Per-field** keys: `type` (`string` or `boolean`, optionally with `null` in a type
//! union or via `"nullable": true`), `default`, and `pattern` (strings only).
//!
//! All other JSON Schema keywords are rejected at generation time (for example `oneOf`,
//! `anyOf`, `allOf`, `$ref`, `patternProperties`, `enum`, `format`, numeric / array types).
//!
//! Field **presence** (`required`), **nullability** (`nullable`), and **default** are
//! independent and each maps to distinct generated types and validation rules.

pub mod bindings;
mod gates;
pub mod manifest;

use std::collections::BTreeSet;

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use thiserror::Error;

pub use gates::verify_x09;

/// Classification of how a field binds on the wire vs generated types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldBinding {
    RequiredNonNullable,
    RequiredNullable,
    RequiredWithDefault,
    OptionalNonNullable,
    OptionalNullable,
    OptionalWithDefault,
}

#[derive(Debug, Clone)]
pub struct FieldSpec {
    pub name: String,
    pub json_name: String,
    pub rust_type: String,
    pub ts_type: String,
    pub required: bool,
    pub nullable: bool,
    pub default: Option<Value>,
    /// String constraint from JSON Schema `pattern`, when present.
    pub pattern: Option<String>,
}

impl FieldSpec {
    pub fn binding(&self) -> FieldBinding {
        if self.required {
            if self.nullable {
                FieldBinding::RequiredNullable
            } else if self.default.is_some() {
                FieldBinding::RequiredWithDefault
            } else {
                FieldBinding::RequiredNonNullable
            }
        } else if self.default.is_some() {
            FieldBinding::OptionalWithDefault
        } else if self.nullable {
            FieldBinding::OptionalNullable
        } else {
            FieldBinding::OptionalNonNullable
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecordSchema {
    pub title: String,
    pub fields: Vec<FieldSpec>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{code} at {path}: {detail}")]
pub struct SchemaGenerationError {
    pub code: &'static str,
    pub path: String,
    pub detail: String,
}

impl SchemaGenerationError {
    fn new(code: &'static str, path: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            code,
            path: path.into(),
            detail: detail.into(),
        }
    }
}

const ROOT_ALLOWED: &[&str] = &[
    "$schema",
    "$id",
    "title",
    "type",
    "properties",
    "required",
    "additionalProperties",
];

const FIELD_ALLOWED: &[&str] = &["type", "default", "nullable", "pattern"];

fn reject_unknown_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), SchemaGenerationError> {
    let allowed: BTreeSet<&str> = allowed.iter().copied().collect();
    for key in obj.keys() {
        if !allowed.contains(key.as_str()) {
            return Err(SchemaGenerationError::new(
                "UNSUPPORTED_KEYWORD",
                path,
                format!("unsupported keyword `{key}`"),
            ));
        }
    }
    Ok(())
}

/// Parse a JSON value into a [`RecordSchema`], enforcing the supported subset.
pub fn parse_record_schema(v: &Value) -> Result<RecordSchema, SchemaGenerationError> {
    let root = v.as_object().ok_or_else(|| {
        SchemaGenerationError::new("INVALID_SCHEMA", "$", "root must be an object")
    })?;
    reject_unknown_keys(root, ROOT_ALLOWED, "$")?;

    match root.get("type").and_then(|t| t.as_str()) {
        Some("object") | None => {}
        Some(other) => {
            return Err(SchemaGenerationError::new(
                "UNSUPPORTED_TYPE",
                "$.type",
                format!("root type must be \"object\", got {other:?}"),
            ));
        }
    }

    match root.get("additionalProperties") {
        Some(Value::Bool(false)) | None => {}
        Some(other) => {
            return Err(SchemaGenerationError::new(
                "UNSUPPORTED_KEYWORD",
                "$.additionalProperties",
                format!("additionalProperties must be false when present, got {other}"),
            ));
        }
    }

    let props = root
        .get("properties")
        .and_then(|p| p.as_object())
        .ok_or_else(|| {
            SchemaGenerationError::new(
                "INVALID_SCHEMA",
                "$.properties",
                "missing object properties",
            )
        })?;
    for (name, spec) in props {
        let spec_obj = spec.as_object().ok_or_else(|| {
            SchemaGenerationError::new(
                "INVALID_SCHEMA",
                format!("$.properties.{name}"),
                "field spec must be an object",
            )
        })?;
        reject_unknown_keys(spec_obj, FIELD_ALLOWED, &format!("$.properties.{name}"))?;
    }

    let required: BTreeSet<String> = root
        .get("required")
        .map(|r| parse_required_array(r, "$.required"))
        .transpose()?
        .unwrap_or_default();

    for key in &required {
        if !props.contains_key(key) {
            return Err(SchemaGenerationError::new(
                "INVALID_SCHEMA",
                "$.required",
                format!("required field `{key}` is not declared in properties"),
            ));
        }
    }

    let mut fields = Vec::new();
    for (json_name, spec) in props {
        let spec_obj = spec.as_object().expect("checked above");
        fields.push(parse_field_spec(json_name, spec_obj)?);
    }
    for field in &mut fields {
        field.required = required.contains(&field.json_name);
    }

    fields.sort_by(|a, b| a.json_name.cmp(&b.json_name));

    Ok(RecordSchema {
        title: root
            .get("title")
            .and_then(|t| t.as_str())
            .unwrap_or("Record")
            .into(),
        fields,
    })
}

fn parse_required_array(v: &Value, path: &str) -> Result<BTreeSet<String>, SchemaGenerationError> {
    let arr = v.as_array().ok_or_else(|| {
        SchemaGenerationError::new(
            "INVALID_SCHEMA",
            path,
            "required must be an array of strings",
        )
    })?;
    let mut out = BTreeSet::new();
    for (i, item) in arr.iter().enumerate() {
        let s = item.as_str().ok_or_else(|| {
            SchemaGenerationError::new(
                "INVALID_SCHEMA",
                format!("{path}[{i}]"),
                "required entry must be a string",
            )
        })?;
        if !out.insert(s.to_string()) {
            return Err(SchemaGenerationError::new(
                "INVALID_SCHEMA",
                format!("{path}[{i}]"),
                format!("duplicate required field `{s}`"),
            ));
        }
    }
    Ok(out)
}

fn parse_field_spec(
    json_name: &str,
    spec: &Map<String, Value>,
) -> Result<FieldSpec, SchemaGenerationError> {
    let path = format!("$.properties.{json_name}");
    let (wire_type, nullable) = parse_field_type(spec.get("type"), &path)?;
    let nullable = nullable
        || spec
            .get("nullable")
            .map(|n| {
                n.as_bool().ok_or_else(|| {
                    SchemaGenerationError::new(
                        "INVALID_SCHEMA",
                        format!("{path}.nullable"),
                        "nullable must be a boolean",
                    )
                })
            })
            .transpose()?
            .unwrap_or(false);

    let default = spec.get("default").cloned();

    if default.is_some() && nullable {
        return Err(SchemaGenerationError::new(
            "UNSUPPORTED_COMBINATION",
            path,
            "default is not supported together with nullable in this subset",
        ));
    }

    if let Some(def) = &default {
        validate_default_matches_type(def, wire_type, &path)?;
    }

    let pattern = match spec.get("pattern") {
        None => None,
        Some(p) => {
            if wire_type != WireScalarType::String {
                return Err(SchemaGenerationError::new(
                    "UNSUPPORTED_KEYWORD",
                    format!("{path}.pattern"),
                    "pattern is only supported on string fields",
                ));
            }
            let s = p.as_str().ok_or_else(|| {
                SchemaGenerationError::new(
                    "INVALID_SCHEMA",
                    format!("{path}.pattern"),
                    "pattern must be a string",
                )
            })?;
            Some(s.to_string())
        }
    };

    let (rust_type, ts_type) = match wire_type {
        WireScalarType::String => ("String".into(), "string".into()),
        WireScalarType::Boolean => ("bool".into(), "boolean".into()),
    };

    Ok(FieldSpec {
        name: camel_to_snake(json_name),
        json_name: json_name.to_string(),
        rust_type,
        ts_type,
        required: false,
        nullable,
        default,
        pattern,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireScalarType {
    String,
    Boolean,
}

fn parse_field_type(
    v: Option<&Value>,
    path: &str,
) -> Result<(WireScalarType, bool), SchemaGenerationError> {
    let v =
        v.ok_or_else(|| SchemaGenerationError::new("INVALID_SCHEMA", path, "missing field type"))?;
    if let Some(s) = v.as_str() {
        return Ok((parse_scalar_type_name(s, path)?, false));
    }
    let arr = v.as_array().ok_or_else(|| {
        SchemaGenerationError::new(
            "INVALID_SCHEMA",
            format!("{path}.type"),
            "type must be a string or array of strings",
        )
    })?;
    if arr.is_empty() {
        return Err(SchemaGenerationError::new(
            "INVALID_SCHEMA",
            format!("{path}.type"),
            "type array must not be empty",
        ));
    }
    let mut nullable = false;
    let mut scalar: Option<WireScalarType> = None;
    for (i, item) in arr.iter().enumerate() {
        let s = item.as_str().ok_or_else(|| {
            SchemaGenerationError::new(
                "INVALID_SCHEMA",
                format!("{path}.type[{i}]"),
                "type entry must be a string",
            )
        })?;
        if s == "null" {
            nullable = true;
            continue;
        }
        let parsed = parse_scalar_type_name(s, &format!("{path}.type[{i}]"))?;
        match scalar {
            None => scalar = Some(parsed),
            Some(existing) if existing == parsed => {}
            Some(_) => {
                return Err(SchemaGenerationError::new(
                    "UNSUPPORTED_TYPE",
                    format!("{path}.type"),
                    "only one non-null scalar type is supported in a union",
                ));
            }
        }
    }
    let scalar = scalar.ok_or_else(|| {
        SchemaGenerationError::new(
            "INVALID_SCHEMA",
            format!("{path}.type"),
            "type must include a non-null scalar",
        )
    })?;
    Ok((scalar, nullable))
}

fn parse_scalar_type_name(s: &str, path: &str) -> Result<WireScalarType, SchemaGenerationError> {
    match s {
        "string" => Ok(WireScalarType::String),
        "boolean" => Ok(WireScalarType::Boolean),
        other => Err(SchemaGenerationError::new(
            "UNSUPPORTED_TYPE",
            path,
            format!("unsupported field type `{other}` (supported: string, boolean)"),
        )),
    }
}

fn validate_default_matches_type(
    def: &Value,
    wire: WireScalarType,
    path: &str,
) -> Result<(), SchemaGenerationError> {
    let ok = match wire {
        WireScalarType::String => def.is_string(),
        WireScalarType::Boolean => def.is_boolean(),
    };
    if ok {
        Ok(())
    } else {
        Err(SchemaGenerationError::new(
            "INVALID_SCHEMA",
            format!("{path}.default"),
            "default value does not match field type",
        ))
    }
}

/// Read the repository’s trade order fixture and parse it as a [`RecordSchema`].
pub fn load_trade_order_schema(root: &Path) -> anyhow::Result<RecordSchema> {
    let path = root.join("spec/v1/trade-order.schema.json");
    let raw = std::fs::read_to_string(&path)?;
    let v: Value = serde_json::from_str(&raw)?;
    parse_record_schema(&v).map_err(|e| anyhow::anyhow!(e))
}

/// Validate a JSON object against parsed field presence / null / default semantics.
pub fn validate_record_json(
    value: &Value,
    schema: &RecordSchema,
) -> Result<(), SchemaGenerationError> {
    let obj = value.as_object().ok_or_else(|| {
        SchemaGenerationError::new("INVALID_INSTANCE", "$", "instance must be an object")
    })?;
    for field in &schema.fields {
        validate_field_json(field, obj)?;
    }
    Ok(())
}

fn validate_field_json(
    field: &FieldSpec,
    obj: &Map<String, Value>,
) -> Result<(), SchemaGenerationError> {
    let path = format!("$.{}", field.json_name);
    let present = obj.contains_key(&field.json_name);
    if field.required && !present {
        return Err(SchemaGenerationError::new(
            "MISSING_REQUIRED",
            path,
            "required property is absent",
        ));
    }
    if !present {
        return Ok(());
    }
    let v = &obj[&field.json_name];
    if v.is_null() {
        if !field.nullable {
            return Err(SchemaGenerationError::new(
                "NULL_NOT_ALLOWED",
                path,
                "null is not allowed for this field",
            ));
        }
        return Ok(());
    }
    if let Some(pattern) = &field.pattern {
        let s = v.as_str().ok_or_else(|| {
            SchemaGenerationError::new("TYPE_MISMATCH", &path, "expected string value")
        })?;
        validate_pattern(s, pattern, &path)?;
    }
    match field.rust_type.as_str() {
        "bool" if !v.is_boolean() => {
            return Err(SchemaGenerationError::new(
                "TYPE_MISMATCH",
                &path,
                "expected boolean value",
            ));
        }
        "String" if !v.is_string() => {
            return Err(SchemaGenerationError::new(
                "TYPE_MISMATCH",
                &path,
                "expected string value",
            ));
        }
        _ => {}
    }
    Ok(())
}

fn validate_pattern(value: &str, pattern: &str, path: &str) -> Result<(), SchemaGenerationError> {
    let re = regex::Regex::new(pattern).map_err(|e| {
        SchemaGenerationError::new(
            "INVALID_SCHEMA",
            path,
            format!("invalid pattern `{pattern}`: {e}"),
        )
    })?;
    if re.is_match(value) {
        Ok(())
    } else {
        Err(SchemaGenerationError::new(
            "PATTERN_MISMATCH",
            path,
            format!("value does not match pattern `{pattern}`"),
        ))
    }
}

pub fn generate_rust(schema: &RecordSchema) -> String {
    let mut out = String::from("//! @generated — do not edit\n\n");
    let mut default_fns = String::new();
    for f in &schema.fields {
        if let Some(default_fn) = rust_default_fn(f) {
            default_fns.push_str(&default_fn);
            default_fns.push('\n');
        }
    }
    if !default_fns.is_empty() {
        out.push_str(&default_fns);
        out.push('\n');
    }
    out.push_str("#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]\n");
    out.push_str(&format!("pub struct {} {{\n", schema.title));
    for f in &schema.fields {
        out.push_str(&rust_field_lines(f));
    }
    out.push_str("}\n");
    out
}

fn rust_field_lines(f: &FieldSpec) -> String {
    let mut lines = String::new();
    if f.json_name != f.name {
        lines.push_str(&format!("    #[serde(rename = \"{}\")]\n", f.json_name));
    }
    match f.binding() {
        FieldBinding::OptionalWithDefault | FieldBinding::RequiredWithDefault => {
            let fn_name = rust_default_fn_name(f);
            lines.push_str(&format!("    #[serde(default = \"{fn_name}\")]\n"));
        }
        FieldBinding::OptionalNonNullable | FieldBinding::OptionalNullable => {
            lines.push_str("    #[serde(default)]\n");
        }
        FieldBinding::RequiredNonNullable | FieldBinding::RequiredNullable => {}
    }
    let ty = match f.binding() {
        FieldBinding::RequiredNonNullable
        | FieldBinding::OptionalWithDefault
        | FieldBinding::RequiredWithDefault => f.rust_type.clone(),
        FieldBinding::RequiredNullable | FieldBinding::OptionalNonNullable => {
            format!("Option<{}>", f.rust_type)
        }
        FieldBinding::OptionalNullable => format!("Option<Option<{}>>", f.rust_type),
    };
    lines.push_str(&format!("    pub {}: {},\n", f.name, ty));
    lines
}

fn rust_default_fn_name(f: &FieldSpec) -> String {
    format!("default_{}", f.name)
}

fn rust_default_fn(f: &FieldSpec) -> Option<String> {
    let def = f.default.as_ref()?;
    let fn_name = rust_default_fn_name(f);
    let body = match f.rust_type.as_str() {
        "bool" => format!("{}", def.as_bool().unwrap_or(false)),
        "String" => format!("{:?}.to_string()", def.as_str().unwrap_or_default()),
        _ => return None,
    };
    Some(format!("fn {fn_name}() -> {} {{ {body} }}", f.rust_type))
}

pub fn generate_typescript(schema: &RecordSchema) -> String {
    let mut out = String::from("/** @generated — do not edit */\n");
    out.push_str(&format!("export type {} = {{\n", schema.title));
    for f in &schema.fields {
        let opt = if f.required { "" } else { "?" };
        let mut ts_ty = f.ts_type.clone();
        if f.nullable {
            ts_ty = format!("{ts_ty} | null");
        }
        out.push_str(&format!("  {}{}: {};\n", f.json_name, opt, ts_ty));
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn field_map(schema: &RecordSchema) -> BTreeMap<String, FieldSpec> {
        schema
            .fields
            .iter()
            .cloned()
            .map(|f| (f.json_name.clone(), f))
            .collect()
    }

    #[test]
    fn trade_order_fixture_file_load_preserves_semantics() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let schema = load_trade_order_schema(&root).expect("fixture schema");
        let deleted = schema
            .fields
            .iter()
            .find(|f| f.json_name == "deleted")
            .expect("deleted field");
        assert_eq!(deleted.binding(), FieldBinding::OptionalWithDefault);
        let rust = generate_rust(&schema);
        assert!(rust.contains("pub deleted: bool"));
        assert!(rust.contains("fn default_deleted() -> bool"));
    }

    #[test]
    fn trade_order_preserves_semantics() {
        let schema = parse_record_schema(&json!({
            "title": "TradeOrder",
            "type": "object",
            "required": ["orderKey", "desk", "currency", "instrumentId", "quantity"],
            "additionalProperties": false,
            "properties": {
                "orderKey": { "type": "string" },
                "desk": { "type": "string" },
                "currency": { "type": "string" },
                "instrumentId": { "type": "string" },
                "quantity": { "type": "string", "pattern": "^-?[0-9]+$" },
                "deleted": { "type": "boolean", "default": false }
            }
        }))
        .expect("trade order schema");

        let fields = field_map(&schema);
        for key in ["orderKey", "desk", "currency", "instrumentId", "quantity"] {
            let f = &fields[key];
            assert!(f.required, "{key} should be required");
            assert!(!f.nullable, "{key} should not be nullable");
            assert!(f.default.is_none(), "{key} should have no default");
            assert_eq!(f.binding(), FieldBinding::RequiredNonNullable);
        }
        let deleted = &fields["deleted"];
        assert!(!deleted.required);
        assert!(!deleted.nullable);
        assert_eq!(deleted.default, Some(json!(false)));
        assert_eq!(deleted.binding(), FieldBinding::OptionalWithDefault);

        let sample = json!({
            "orderKey": "O1",
            "desk": "D",
            "currency": "USD",
            "instrumentId": "I",
            "quantity": "10",
            "deleted": false
        });
        validate_record_json(&sample, &schema).expect("valid sample");

        let rust = generate_rust(&schema);
        assert!(rust.contains("pub deleted: bool"));
        assert!(rust.contains("fn default_deleted() -> bool"));
        assert!(!rust.contains("Option<bool>"));
    }

    #[test]
    fn distinct_presence_nullable_default_bindings() {
        let schema = parse_record_schema(&json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["reqPlain", "reqNull"],
            "properties": {
                "reqPlain": { "type": "string" },
                "reqNull": { "type": ["string", "null"] },
                "optPlain": { "type": "string" },
                "optDefault": { "type": "boolean", "default": true }
            }
        }))
        .unwrap();
        let m = field_map(&schema);
        assert_eq!(m["reqPlain"].binding(), FieldBinding::RequiredNonNullable);
        assert_eq!(m["reqNull"].binding(), FieldBinding::RequiredNullable);
        assert_eq!(m["optPlain"].binding(), FieldBinding::OptionalNonNullable);
        assert_eq!(m["optDefault"].binding(), FieldBinding::OptionalWithDefault);

        let rust = generate_rust(&schema);
        assert!(rust.contains("pub req_plain: String,"));
        assert!(rust.contains("pub req_null: Option<String>,"));
        assert!(rust.contains("pub opt_plain: Option<String>,"));
        assert!(rust.contains("pub opt_default: bool,"));

        let ts = generate_typescript(&schema);
        assert!(ts.contains("reqPlain: string;"));
        assert!(ts.contains("reqNull: string | null;"));
        assert!(ts.contains("optPlain?: string;"));
        assert!(ts.contains("optDefault?: boolean;"));

        validate_record_json(
            &json!({
                "reqPlain": "a",
                "reqNull": null,
                "optDefault": false
            }),
            &schema,
        )
        .expect("absent optional is ok");

        let err = validate_record_json(&json!({ "reqPlain": "a" }), &schema).unwrap_err();
        assert_eq!(err.code, "MISSING_REQUIRED");

        let err = validate_record_json(
            &json!({ "reqPlain": "a", "reqNull": null, "optPlain": null }),
            &schema,
        )
        .unwrap_err();
        assert_eq!(err.code, "NULL_NOT_ALLOWED");
    }

    #[test]
    fn optional_nullable_maps_distinctly() {
        let schema = parse_record_schema(&json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "maybeNull": { "type": ["string", "null"] }
            }
        }))
        .unwrap();
        assert_eq!(schema.fields[0].binding(), FieldBinding::OptionalNullable);
        let rust = generate_rust(&schema);
        assert!(rust.contains("Option<Option<String>>"));

        validate_record_json(&json!({}), &schema).expect("absent ok");
        validate_record_json(&json!({ "maybeNull": null }), &schema).expect("null ok");
        validate_record_json(&json!({ "maybeNull": "x" }), &schema).expect("value ok");
    }

    #[test]
    fn rejects_unsupported_root_keywords() {
        for (extra_key, extra_val) in [
            ("oneOf", json!([])),
            ("anyOf", json!([])),
            ("allOf", json!([])),
            ("$ref", json!("#/definitions/X")),
            ("patternProperties", json!({})),
        ] {
            let mut root = json!({
                "type": "object",
                "additionalProperties": false,
                "properties": { "a": { "type": "string" } }
            });
            root.as_object_mut()
                .unwrap()
                .insert(extra_key.to_string(), extra_val);
            let err = parse_record_schema(&root).unwrap_err();
            assert_eq!(err.code, "UNSUPPORTED_KEYWORD", "key={extra_key}");
            assert!(err.detail.contains(extra_key), "{err}");
        }
    }

    #[test]
    fn rejects_unsupported_field_keywords() {
        let err = parse_record_schema(&json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "a": { "type": "string", "enum": ["x"] } }
        }))
        .unwrap_err();
        assert_eq!(err.code, "UNSUPPORTED_KEYWORD");
        assert!(err.detail.contains("enum"));

        let err = parse_record_schema(&json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "a": { "$ref": "#/defs/A" } }
        }))
        .unwrap_err();
        assert_eq!(err.code, "UNSUPPORTED_KEYWORD");
    }

    #[test]
    fn rejects_unsupported_scalar_types() {
        let err = parse_record_schema(&json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "n": { "type": "integer" } }
        }))
        .unwrap_err();
        assert_eq!(err.code, "UNSUPPORTED_TYPE");
    }

    #[test]
    fn generation_is_deterministic() {
        let schema = parse_record_schema(&json!({
            "title": "Row",
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "z": { "type": "string" },
                "a": { "type": "boolean", "default": false }
            }
        }))
        .unwrap();
        let a = generate_rust(&schema);
        let b = generate_rust(&schema);
        assert_eq!(a, b);
    }
}
