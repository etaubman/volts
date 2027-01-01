use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::types::{CodecError, Decimal, Field, Normalized, TimeUnit};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSpec {
    pub id: u16,
    pub name: String,
    pub required: bool,
    pub kind: FieldKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldKind {
    Bool,
    Int,
    Decimal { scale: u32 },
    Text,
    Timestamp { unit: TimeUnit },
    Enum { values: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    pub name: String,
    pub hash: String,
    pub fields: Vec<FieldSpec>,
}

impl Schema {
    pub fn pin(name: &str, fields: Vec<FieldSpec>) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(name.as_bytes());
        for field in &fields {
            hasher.update(field.id.to_be_bytes());
            hasher.update(field.name.as_bytes());
        }
        Self {
            name: name.to_string(),
            hash: hex::encode(hasher.finalize()),
            fields,
        }
    }

    pub fn decode_json(&self, value: &Value) -> Result<Normalized, CodecError> {
        let object = value.as_object().ok_or(CodecError::Malformed)?;
        let mut fields = Vec::new();
        let mut presence = vec![0u8; self.fields.len().div_ceil(8)];
        for (index, spec) in self.fields.iter().enumerate() {
            let field = match object.get(&spec.name) {
                None => {
                    if spec.required {
                        return Err(CodecError::MissingRequired(spec.name.clone()));
                    }
                    Field::Absent
                }
                Some(Value::Null) => {
                    if spec.required {
                        return Err(CodecError::NullNotDelete);
                    }
                    Field::Null
                }
                Some(raw) => decode_kind(&spec.kind, raw)?,
            };
            if !matches!(field, Field::Absent) {
                presence[index / 8] |= 1 << (index % 8);
            }
            fields.push((spec.id, field));
        }
        fields.sort_by_key(|(id, _)| *id);
        Ok(Normalized { fields, presence })
    }
}

fn decode_kind(kind: &FieldKind, raw: &Value) -> Result<Field, CodecError> {
    match kind {
        FieldKind::Bool => raw.as_bool().map(Field::Bool).ok_or(CodecError::Malformed),
        FieldKind::Int => {
            if let Some(text) = raw.as_str() {
                return text
                    .parse()
                    .map(Field::Int)
                    .map_err(|_| CodecError::Malformed);
            }
            raw.as_i64()
                .or_else(|| raw.as_u64().and_then(|value| i64::try_from(value).ok()))
                .map(Field::Int)
                .ok_or(CodecError::Malformed)
        }
        FieldKind::Decimal { scale } => {
            let text = if let Some(text) = raw.as_str() {
                text.to_string()
            } else if raw.is_number() {
                raw.to_string()
            } else {
                return Err(CodecError::LossyDecimal);
            };
            let decimal = Decimal::parse(&text)?;
            if decimal.scale != *scale {
                return Err(CodecError::LossyDecimal);
            }
            Ok(Field::Decimal(decimal))
        }
        FieldKind::Text => raw
            .as_str()
            .map(|text| Field::Text(text.to_string()))
            .ok_or(CodecError::Malformed),
        FieldKind::Timestamp { unit } => {
            let text = raw.as_str().ok_or(CodecError::LossyTimestamp)?;
            if !text.ends_with('Z') {
                return Err(CodecError::LossyTimestamp);
            }
            Ok(Field::Timestamp {
                unix_nanos: 0,
                unit: *unit,
            })
        }
        FieldKind::Enum { values } => {
            let text = raw.as_str().ok_or(CodecError::UnknownEnum)?;
            if values.iter().any(|value| value == text) {
                Ok(Field::Enum(text.to_string()))
            } else {
                Err(CodecError::UnknownEnum)
            }
        }
    }
}

pub fn mutation_identity(
    schema: &Schema,
    normalized: &Normalized,
    key_parts: &[&str],
) -> (Vec<u8>, String) {
    let key = connect_contract::canonical_key(key_parts);
    let mut hasher = Sha256::new();
    hasher.update(schema.hash.as_bytes());
    hasher.update(&key);
    hasher.update(normalized.canonical_bytes());
    (normalized.canonical_bytes(), hex::encode(hasher.finalize()))
}

pub fn order_schema() -> Schema {
    Schema::pin(
        "orders.v1",
        vec![
            FieldSpec {
                id: 1,
                name: "id".into(),
                required: true,
                kind: FieldKind::Text,
            },
            FieldSpec {
                id: 2,
                name: "price".into(),
                required: true,
                kind: FieldKind::Decimal { scale: 4 },
            },
            FieldSpec {
                id: 3,
                name: "status".into(),
                required: true,
                kind: FieldKind::Enum {
                    values: vec!["WORKING".into(), "FILLED".into()],
                },
            },
            FieldSpec {
                id: 4,
                name: "currency".into(),
                required: true,
                kind: FieldKind::Text,
            },
        ],
    )
}
