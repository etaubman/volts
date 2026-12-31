//! Topic manifests compile through the existing object schema and its binding model.
use crate::{parse_record_schema, RecordSchema, SchemaGenerationError};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

type Error = SchemaGenerationError;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Manifest {
    pub manifest_version: u8,
    pub topic: String,
    pub schema_id: String,
    pub schema_version: String,
    pub key: String,
    pub mode: String,
    #[serde(deserialize_with = "unique_fields")]
    pub fields: BTreeMap<String, Field>,
}

fn unique_fields<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<BTreeMap<String, Field>, D::Error> {
    use serde::de::{Error as _, MapAccess, Visitor};
    struct Fields;
    impl<'de> Visitor<'de> for Fields {
        type Value = BTreeMap<String, Field>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("an object of distinct fields")
        }
        fn visit_map<M: MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut fields = BTreeMap::new();
            while let Some((name, spec)) = map.next_entry::<String, Field>()? {
                if fields.insert(name, spec).is_some() {
                    return Err(M::Error::custom("repeated field"));
                }
                if fields.len() > 128 {
                    return Err(M::Error::custom("more than 128 fields"));
                }
            }
            Ok(fields)
        }
    }
    de.deserialize_map(Fields)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    String,
    Boolean,
    Enum,
    Uint64,
    Int64,
    Decimal,
    TimestampNs,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Field {
    #[serde(rename = "type")]
    pub kind: Kind,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub immutable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_length: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub precision: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scale: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wire: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Compiled {
    manifest: Manifest,
    record: RecordSchema,
    hash: String,
}

fn name_valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.split('.').all(|part| {
            part.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
}

fn field_valid(key: &str) -> bool {
    // This profile is shared by all emitters. Never place executable source
    // fragments from a manifest in identifiers, comments or module paths.
    if !key.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        || key.len() > 63
        || !key.bytes().all(|c| c.is_ascii_alphanumeric())
    {
        return false;
    }
    let keywords="equals hashCode toString getClass notify notifyAll wait clone finalize abstract alignas alignof and as asm assert async auto await base bool boolean break byte case catch char checked class const constructor continue crate decimal default defer delegate delete do double dynamic else enum event explicit export extends extern false final finally fixed float for foreach friend from func function get global go goto if impl implements import in inline instanceof int interface internal is lambda let long loop map match mod move mut namespace native new nil null object operator or out override package params pass private protected prototype public raise range readonly record ref register repeat return rune sealed self set short signed sizeof static string struct super switch synchronized template this throw throws trait true try type typedef typeof union unsafe unsigned use using var virtual void volatile where while with yield";
    !keywords.split_ascii_whitespace().any(|s| s == key)
}

fn version(s: &str) -> Option<(u32, u32, u32)> {
    let mut items = s.split('.');
    let mut component = || {
        let n = items.next()?;
        let value = n.parse::<u32>().ok()?;
        (n == value.to_string()).then_some(value)
    };
    let parsed = (component()?, component()?, component()?);
    items.next().is_none().then_some(parsed)
}

fn invalid(path: impl Into<String>, message: &str) -> Error {
    Error::new("BAD_MANIFEST", path, message)
}

/// Recognize a canonical decimal at the declared scale without floating point.
fn decimal(text: &str, precision: u8, scale: u8) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, tail) = match unsigned.split_once('.') {
        Some((a, b)) if scale > 0 => (a, b),
        None if scale == 0 => (unsigned, ""),
        _ => return false,
    };
    !whole.is_empty()
        && (whole == "0" || !whole.starts_with('0'))
        && (whole == "0" || whole.len() <= usize::from(precision - scale))
        && tail.len() == usize::from(scale)
        && whole
            .bytes()
            .chain(tail.bytes())
            .all(|b| b.is_ascii_digit())
        && !(text.starts_with('-') && whole == "0" && tail.bytes().all(|b| b == b'0'))
}

impl Field {
    fn normalize(&mut self, path: &str) -> Result<()> {
        let numeric = matches!(
            self.kind,
            Kind::Uint64 | Kind::Int64 | Kind::Decimal | Kind::TimestampNs
        );
        if numeric != self.wire.is_some()
            || numeric && self.wire.as_deref() != Some("decimal-string")
        {
            return Err(invalid(
                format!("{path}.wire"),
                "only exact numbers use wire decimal-string",
            ));
        }
        if self.kind != Kind::Decimal && (self.precision.is_some() || self.scale.is_some()) {
            return Err(invalid(path, "precision and scale apply to decimal"));
        }
        if self.kind != Kind::String && self.max_length.is_some() {
            return Err(invalid(path, "maxLength applies to string"));
        }
        if self.kind != Kind::Enum && self.values.is_some() {
            return Err(invalid(path, "values applies to enum"));
        }
        match self.kind {
            Kind::String if self.max_length.is_some_and(|n| !(1..=65536).contains(&n)) => {
                return Err(invalid(path, "maxLength out of range"))
            }
            Kind::Enum => {
                let labels = self
                    .values
                    .as_mut()
                    .ok_or_else(|| invalid(path, "missing enum values"))?;
                labels.sort();
                if !(1..=128).contains(&labels.len())
                    || labels.windows(2).any(|p| p[0] == p[1])
                    || labels.iter().any(|l| {
                        l.is_empty()
                            || l.len() > 96
                            || !l
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
                    })
                {
                    return Err(invalid(path, "invalid enum labels"));
                }
            }
            Kind::Decimal => {
                let (Some(p), Some(s)) = (self.precision, self.scale) else {
                    return Err(invalid(path, "precision and scale required"));
                };
                if p == 0 || p > 38 || s > p {
                    return Err(invalid(path, "invalid decimal bounds"));
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn accepts(&self, v: &Value) -> bool {
        if v.is_null() {
            return self.nullable;
        }
        if self.kind == Kind::Boolean {
            return v.is_boolean();
        }
        let Some(raw) = v.as_str() else { return false };
        match self.kind {
            Kind::String => raw.chars().count() <= self.max_length.unwrap_or(65536),
            Kind::Enum => self
                .values
                .as_ref()
                .is_some_and(|vs| vs.binary_search_by(|s| s.as_str().cmp(raw)).is_ok()),
            Kind::Uint64 => raw.parse::<u64>().is_ok_and(|n| raw == n.to_string()),
            Kind::Int64 | Kind::TimestampNs => {
                raw.parse::<i64>().is_ok_and(|n| raw == n.to_string())
            }
            Kind::Decimal => decimal(raw, self.precision.unwrap(), self.scale.unwrap()),
            Kind::Boolean => false,
        }
    }

    fn json_property(&self) -> Value {
        let ty = if self.kind == Kind::Boolean {
            "boolean"
        } else {
            "string"
        };
        let mut value = json!({"type":if self.nullable{json!([ty,"null"])}else{json!(ty)}});
        if let Some(labels) = &self.values {
            value["enum"] = json!(labels);
            if self.nullable {
                value["enum"].as_array_mut().unwrap().push(Value::Null)
            }
        }
        if self.kind == Kind::String {
            value["maxLength"] = json!(self.max_length.unwrap_or(65536));
        }
        if self.wire.is_some() {
            value["x-volts-wire"] = json!(self.kind);
            value["pattern"] = json!(match self.kind {
                Kind::Decimal => {
                    let scale = self.scale.unwrap();
                    let digits = self.precision.unwrap() - scale;
                    let integer = if digits == 0 {
                        "0".into()
                    } else {
                        format!("(0|[1-9][0-9]{{0,{}}})", digits - 1)
                    };
                    value["x-volts-precision"] = json!(self.precision);
                    value["x-volts-scale"] = json!(scale);
                    if scale > 0 {
                        format!(r"^-?{integer}\.[0-9]{{{scale}}}$")
                    } else {
                        format!("^-?{integer}$")
                    }
                }
                Kind::Uint64 => "^(0|[1-9][0-9]{0,19})$".into(),
                _ => "^(0|-?[1-9][0-9]{0,18})$".into(),
            });
        }
        value
    }
}

impl Compiled {
    pub fn parse(raw: &[u8]) -> Result<Self> {
        if raw.len() > 65536 {
            return Err(invalid("$", "manifest exceeds 64 KiB"));
        }
        let mut manifest: Manifest = serde_yaml::from_slice(raw).map_err(|e| {
            let at = e
                .location()
                .map(|l| format!("line {}, column {}", l.line(), l.column()))
                .unwrap_or_else(|| "$".to_string());
            invalid(at, &e.to_string())
        })?;
        if manifest.manifest_version != 1 {
            return Err(invalid("$.manifestVersion", "expected 1"));
        }
        if !name_valid(&manifest.topic) {
            return Err(invalid("$.topic", "invalid qualified topic"));
        }
        if !name_valid(&manifest.schema_id) {
            return Err(invalid("$.schemaId", "invalid schema ID"));
        }
        if version(&manifest.schema_version).is_none() {
            return Err(invalid("$.schemaVersion", "use major.minor.patch"));
        }
        if !matches!(manifest.mode.as_str(), "memory" | "journaled") {
            return Err(invalid("$.mode", "expected memory or journaled"));
        }
        let key = manifest
            .fields
            .get(&manifest.key)
            .ok_or_else(|| invalid("$.key", "unknown key field"))?;
        if key.kind != Kind::String
            || key.nullable
            || !key.required
            || !key.immutable
            || key.max_length.is_none_or(|n| n > 256)
        {
            return Err(invalid(
                "$.key",
                "a key must be a required immutable string of at most 256 characters",
            ));
        }
        if manifest.fields.len() > 128 {
            return Err(invalid("$.fields", "too many fields"));
        }
        let mut properties = json!({});
        let mut required = Vec::new();
        let mut folded = BTreeSet::new();
        for (key, field) in &mut manifest.fields {
            let path = format!("$.fields.{key}");
            if !field_valid(key) || !folded.insert(key.to_ascii_lowercase()) {
                return Err(invalid(path, "unsafe or colliding binding"));
            }
            field.normalize(&path)?;
            if field.required {
                required.push(key.clone());
            }
            properties[key] = json!({"type":if field.kind==Kind::Boolean{"boolean"}else{"string"},"nullable":field.nullable});
        }
        let core = json!({"type":"object","title":"TopicRecord","properties":properties,"required":required,"additionalProperties":false});
        let record = parse_record_schema(&core)?;
        let mut normalized =
            serde_json::to_value(&manifest).map_err(|_| invalid("$", "cannot normalize schema"))?;
        normalized.sort_all_objects();
        let hash = crate::digest_strings(&[&normalized.to_string()]);
        Ok(Self {
            manifest,
            record,
            hash,
        })
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }
    pub fn hash(&self) -> &str {
        &self.hash
    }
    pub fn record(&self) -> &RecordSchema {
        &self.record
    }
    pub fn describe(&self) -> Value {
        json!({"topic":self.manifest.topic,"schemaId":self.manifest.schema_id,"schemaVersion":self.manifest.schema_version,
            "schemaHash":self.hash,"mode":self.manifest.mode,"key":self.manifest.key})
    }
    pub fn json_schema(&self) -> Value {
        let mut props = json!({});
        let mut required = Vec::new();
        for (name, field) in &self.manifest.fields {
            props[name] = field.json_property();
            if field.required {
                required.push(name)
            }
        }
        json!({"$schema":"https://json-schema.org/draft/2020-12/schema","title":self.record.title,
               "type":"object","properties":props,"required":required,"additionalProperties":false})
    }
    pub fn validate(&self, key: &str, data: &Value, previous: Option<&Value>) -> Result<()> {
        crate::validate_record_json(data, &self.record)?;
        let map = data
            .as_object()
            .ok_or_else(|| invalid("$", "expected document"))?;
        for (name, v) in map {
            let path = format!("$.{name}");
            let field = self
                .manifest
                .fields
                .get(name)
                .ok_or_else(|| Error::new("UNKNOWN_FIELD", &path, "undeclared field"))?;
            if !field.accepts(v) {
                return Err(Error::new(
                    "INVALID_WIRE_VALUE",
                    path,
                    "value violates wire constraints",
                ));
            }
        }
        if key.is_empty() || key.len() > 256 || data[&self.manifest.key] != key {
            return Err(Error::new(
                "KEY_MISMATCH",
                format!("$.{}", self.manifest.key),
                "key and record disagree",
            ));
        }
        if let Some(old) = previous {
            for (name, field) in &self.manifest.fields {
                if field.immutable && old.get(name) != data.get(name) {
                    return Err(Error::new(
                        "IMMUTABLE",
                        format!("$.{name}"),
                        "immutable field changed",
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn diff(&self, next: &Self) -> Value {
        let old = &self.manifest;
        let new = &next.manifest;
        let mut changes = Vec::new();
        let mut breaking = false;
        let mut report = |path: String, kind: &str, reason: &str| {
            breaking |= kind == "breaking";
            changes.push(json!({"path":path,"classification":kind,"reason":reason}));
        };
        for (name, changed) in [
            ("key", old.key != new.key),
            ("topic", old.topic != new.topic),
            ("mode", old.mode != new.mode),
            ("schemaId", old.schema_id != new.schema_id),
        ] {
            if changed {
                report(
                    format!("$.{name}"),
                    "breaking",
                    "identity or storage changed",
                )
            }
        }
        for (field, before) in &old.fields {
            let path = format!("$.fields.{field}");
            let Some(after) = new.fields.get(field) else {
                report(path, "breaking", "field removed");
                continue;
            };
            if before == after {
                continue;
            }
            let removes_labels = before.values.as_ref().is_some_and(|labels| {
                labels
                    .iter()
                    .any(|v| !after.values.as_ref().is_some_and(|a| a.contains(v)))
            });
            if before.kind != after.kind
                || before.scale != after.scale
                || before.precision > after.precision
                || before.max_length.unwrap_or(65536) > after.max_length.unwrap_or(65536)
                || !before.required && after.required
                || before.nullable && !after.nullable
                || before.immutable != after.immutable
                || removes_labels
            {
                report(
                    path,
                    "breaking",
                    "type, presence, immutability, range or scale changed",
                );
            } else if before.values != after.values {
                report(
                    path,
                    "breaking",
                    "new labels require updating exhaustive readers",
                );
            } else {
                report(path, "compatible", "widened an existing constraint")
            }
        }
        for (field, spec) in &new.fields {
            if !old.fields.contains_key(field) {
                if spec.required {
                    report(
                        format!("$.fields.{field}"),
                        "breaking",
                        "required addition needs explicit backfill",
                    )
                } else {
                    report(
                        format!("$.fields.{field}"),
                        "compatible",
                        "optional addition",
                    )
                }
            }
        }
        if self.hash != next.hash && version(&new.schema_version) <= version(&old.schema_version) {
            report(
                "$.schemaVersion".into(),
                "breaking",
                "changed manifest requires a newer revision",
            );
        }
        json!({"classification":if breaking{"breaking"}else{"compatible"},"from":self.hash,"to":next.hash,"changes":changes,
            "migration":if breaking{"Create a new generation, explicitly migrate and validate stored rows, then rebuild indexes."}else{"Check old-reader projection before rollout."}})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const EXAMPLE: &str = include_str!("../../../examples/manifests/orders.yaml");

    #[test]
    fn exact_wire_values_and_absence_are_distinct() {
        let schema = Compiled::parse(EXAMPLE.as_bytes()).unwrap();
        let data = json!({"orderId":"A","symbol":"ACME","status":"OPEN","leavesQty":"9007199254740993","limitPrice":"12.340000","eventTime":"1710000000123456789"});
        let valid = |v: &Value| schema.validate("A", v, None);
        valid(&data).unwrap();
        let mut maybe = data.clone();
        maybe["limitPrice"] = Value::Null;
        valid(&maybe).unwrap();
        for (field, candidates) in [
            (
                "leavesQty",
                vec![
                    json!(9007199254740993u64),
                    json!("01"),
                    json!("+1"),
                    json!("18446744073709551616"),
                    json!("-1"),
                ],
            ),
            (
                "limitPrice",
                vec![
                    json!(12.34),
                    json!("12.34"),
                    json!("-0.000000"),
                    json!("+1.000000"),
                    json!("9e5"),
                    json!("NaN"),
                    json!("1234567890123.123456"),
                ],
            ),
            (
                "eventTime",
                vec![json!("9223372036854775808"), json!(19), Value::Null],
            ),
            ("symbol", vec![Value::Null, json!("X".repeat(17))]),
            ("status", vec![json!("NEW")]),
        ] {
            for value in candidates {
                let mut bad = data.clone();
                bad[field] = value;
                assert!(valid(&bad).is_err(), "{bad}");
            }
        }
        maybe.as_object_mut().unwrap().remove("limitPrice");
        valid(&maybe).unwrap();
        assert_eq!(
            schema.validate("B", &maybe, None).unwrap_err().code,
            "KEY_MISMATCH"
        );
        maybe.as_object_mut().unwrap().remove("symbol");
        assert_eq!(valid(&maybe).unwrap_err().code, "MISSING_REQUIRED");
    }

    #[test]
    fn manifest_diff_is_sorted_and_refuses_generated_code_injection() {
        let first = Compiled::parse(EXAMPLE.as_bytes()).unwrap();
        let mut yaml: Value = serde_yaml::from_str(EXAMPLE).unwrap();
        let labels = yaml["fields"]["status"]["values"].as_array_mut().unwrap();
        labels.reverse();
        let parse = |doc: &Value| Compiled::parse(doc.to_string().as_bytes());
        assert_eq!(first.hash(), parse(&yaml).unwrap().hash());
        for name in [
            "x;import",
            "abc-xyz",
            "constructor",
            "mod",
            "__proto__",
            "this",
            "type",
            "x/y",
            "job.id",
        ] {
            let mut bad = yaml.clone();
            bad["fields"][name] = json!({"type":"string"});
            assert!(parse(&bad).is_err());
        }
        let mut changed = yaml.clone();
        changed["schemaVersion"] = json!("1.1.0");
        changed["fields"]["note"] = json!({"type":"string","maxLength":256});
        assert_eq!(
            first.diff(&parse(&changed).unwrap())["classification"],
            "compatible"
        );
        changed["fields"]["limitPrice"]["scale"] = json!(3);
        assert_eq!(
            first.diff(&parse(&changed).unwrap())["classification"],
            "breaking"
        );
        changed = yaml.clone();
        changed["fields"]["status"]["values"]
            .as_array_mut()
            .unwrap()
            .push(json!("EXPIRED"));
        assert_eq!(
            first.diff(&parse(&changed).unwrap())["classification"],
            "breaking"
        );
        changed["fields"]["status"]["default"] = json!("OPEN");
        assert!(parse(&changed).is_err());
        let repeated = format!("{EXAMPLE}\n  symbol: {{type: string}}\n");
        assert!(Compiled::parse(repeated.as_bytes()).is_err());
    }
}
