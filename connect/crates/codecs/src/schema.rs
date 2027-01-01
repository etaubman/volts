use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::types::{CodecError, Decimal, Field, Normalized, TimeUnit};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSpec {
    pub id: u16,
    pub name: String,
    pub required: bool,
    pub kind: FieldKind,
    pub default: Option<serde_json::Value>,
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
                    if let Some(default) = &spec.default {
                        decode_kind(&spec.kind, default)?
                    } else if spec.required {
                        return Err(CodecError::MissingRequired(spec.name.clone()));
                    } else {
                        Field::Absent
                    }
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
        Ok(Normalized {
            fields,
            presence,
            original: Vec::new(),
        })
    }

    pub fn field(&self, name: &str) -> Option<&FieldSpec> {
        self.fields.iter().find(|field| field.name == name)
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
            let unix_nanos = parse_utc_nanos(text, *unit)?;
            Ok(Field::Timestamp {
                unix_nanos,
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

pub fn parse_utc_nanos(text: &str, unit: TimeUnit) -> Result<i128, CodecError> {
    if !text.ends_with('Z') {
        return Err(CodecError::LossyTimestamp);
    }
    let body = &text[..text.len() - 1];
    let (date, time) = body.split_once('T').ok_or(CodecError::LossyTimestamp)?;
    let mut date_parts = date.split('-');
    let year: i32 = date_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    let month: u32 = date_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    let day: u32 = date_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    if date_parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(CodecError::LossyTimestamp);
    }
    let (hms, frac) = match time.split_once('.') {
        Some((hms, frac)) => (hms, frac),
        None => (time, ""),
    };
    if !frac.chars().all(|ch| ch.is_ascii_digit()) {
        return Err(CodecError::LossyTimestamp);
    }
    let allowed = match unit {
        TimeUnit::Millis => 3,
        TimeUnit::Micros => 6,
        TimeUnit::Nanos => 9,
    };
    if frac.len() > allowed {
        return Err(CodecError::LossyTimestamp);
    }
    let mut time_parts = hms.split(':');
    let hour: u32 = time_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    let minute: u32 = time_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    let second: u32 = time_parts
        .next()
        .and_then(|part| part.parse().ok())
        .ok_or(CodecError::LossyTimestamp)?;
    if time_parts.next().is_some() || hour > 23 || minute > 59 || second > 60 {
        return Err(CodecError::LossyTimestamp);
    }
    let days = days_from_civil(year, month, day)?;
    let mut nanos_frac = 0i128;
    if !frac.is_empty() {
        let mut padded = frac.to_string();
        while padded.len() < 9 {
            padded.push('0');
        }
        nanos_frac = padded.parse().map_err(|_| CodecError::LossyTimestamp)?;
    }
    let secs = i128::from(days) * 86_400
        + i128::from(hour) * 3_600
        + i128::from(minute) * 60
        + i128::from(second);
    Ok(secs * 1_000_000_000 + nanos_frac)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Result<i32, CodecError> {
    let mut year = year;
    let month = month as i32;
    year -= i32::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = (year - era * 400) as u32;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) as u32 + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Ok(era * 146_097 + doe as i32 - 719_468)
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
                default: None,
            },
            FieldSpec {
                id: 2,
                name: "price".into(),
                required: true,
                kind: FieldKind::Decimal { scale: 4 },
                default: None,
            },
            FieldSpec {
                id: 3,
                name: "status".into(),
                required: true,
                kind: FieldKind::Enum {
                    values: vec!["WORKING".into(), "FILLED".into()],
                },
                default: None,
            },
            FieldSpec {
                id: 4,
                name: "currency".into(),
                required: true,
                kind: FieldKind::Text,
                default: None,
            },
        ],
    )
}
