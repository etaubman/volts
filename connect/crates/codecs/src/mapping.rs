use crate::schema::{FieldKind, Schema};
use crate::types::{CodecError, Field, Normalized};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    pub fields: Vec<(String, String)>,
}

impl Mapping {
    pub fn identity(schema: &Schema) -> Self {
        Self {
            fields: schema
                .fields
                .iter()
                .map(|field| (field.name.clone(), field.name.clone()))
                .collect(),
        }
    }

    pub fn apply(
        &self,
        source: &Schema,
        target: &Schema,
        input: &Normalized,
    ) -> Result<Normalized, CodecError> {
        let mut object = serde_json::Map::new();
        for (from, to) in &self.fields {
            let source_field = source.field(from).ok_or_else(|| CodecError::Field {
                field: from.clone(),
                code: "unmapped source",
            })?;
            let target_field = target.field(to).ok_or_else(|| CodecError::Field {
                field: to.clone(),
                code: "unmapped target",
            })?;
            if !compatible(&source_field.kind, &target_field.kind) {
                return Err(CodecError::Field {
                    field: to.clone(),
                    code: "lossy mapping",
                });
            }
            let value = input
                .fields
                .iter()
                .find(|(id, _)| *id == source_field.id)
                .map(|(_, field)| field)
                .unwrap_or(&Field::Absent);
            if let Some(json) = field_json(value) {
                object.insert(to.clone(), json);
            }
        }
        let mut mapped = target.decode_json(&serde_json::Value::Object(object))?;
        mapped.original = input.original.clone();
        Ok(mapped)
    }
}

fn compatible(source: &FieldKind, target: &FieldKind) -> bool {
    match (source, target) {
        (FieldKind::Decimal { scale: left }, FieldKind::Decimal { scale: right }) => left == right,
        (FieldKind::Timestamp { unit: left }, FieldKind::Timestamp { unit: right }) => {
            left == right
        }
        (FieldKind::Enum { values: left }, FieldKind::Enum { values: right }) => left == right,
        (left, right) => std::mem::discriminant(left) == std::mem::discriminant(right),
    }
}

fn field_json(field: &Field) -> Option<serde_json::Value> {
    match field {
        Field::Absent => None,
        Field::Null => Some(serde_json::Value::Null),
        Field::Bool(value) => Some(serde_json::Value::Bool(*value)),
        Field::Int(value) => Some(serde_json::Value::from(*value)),
        Field::Decimal(value) => Some(serde_json::Value::String(value.canonical())),
        Field::Text(value) | Field::Enum(value) => Some(serde_json::Value::String(value.clone())),
        Field::Timestamp { unix_nanos, unit } => Some(serde_json::Value::String(format_timestamp(
            *unix_nanos,
            *unit,
        ))),
    }
}

fn format_timestamp(unix_nanos: i128, unit: crate::types::TimeUnit) -> String {
    let _ = unit;
    let secs = unix_nanos.div_euclid(1_000_000_000);
    let frac = unix_nanos.rem_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400) as i32;
    let tod = secs.rem_euclid(86_400) as u32;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i32 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i32::from(m <= 2);
    format!(
        "{year:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:09}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        frac
    )
}
