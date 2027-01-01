use serde_json::Value;

use crate::schema::{FieldKind, Schema};
use crate::types::{CodecError, Decimal, Field, Normalized, TimeUnit};

const MAGIC: &[u8; 4] = b"Obj\x01";
const MAX_BLOCK: usize = 262_144;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvroField {
    pub name: String,
    pub kind: AvroKind,
    pub default: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AvroKind {
    Null,
    Boolean,
    Long,
    String,
    Bytes,
    Enum { symbols: Vec<String> },
    Union(Vec<AvroKind>),
    Decimal { scale: u32 },
    Timestamp { unit: TimeUnit },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvroSchema {
    pub name: String,
    pub fields: Vec<AvroField>,
}

impl AvroSchema {
    pub fn from_connect(schema: &Schema) -> Self {
        Self {
            name: schema.name.clone(),
            fields: schema
                .fields
                .iter()
                .map(|field| AvroField {
                    name: field.name.clone(),
                    kind: match &field.kind {
                        FieldKind::Bool => AvroKind::Boolean,
                        FieldKind::Int => AvroKind::Long,
                        FieldKind::Decimal { scale } => AvroKind::Decimal { scale: *scale },
                        FieldKind::Text => AvroKind::String,
                        FieldKind::Timestamp { unit } => AvroKind::Timestamp { unit: *unit },
                        FieldKind::Enum { values } => AvroKind::Enum {
                            symbols: values.clone(),
                        },
                    },
                    default: if field.required {
                        None
                    } else {
                        Some(Value::Null)
                    },
                })
                .collect(),
        }
    }

    pub fn parse_json(text: &str) -> Result<Self, CodecError> {
        let value: Value = serde_json::from_str(text).map_err(|_| CodecError::Malformed)?;
        parse_record(&value)
    }

    pub fn to_json(&self) -> String {
        let fields: Vec<Value> = self
            .fields
            .iter()
            .map(|field| {
                let mut item = serde_json::Map::new();
                item.insert("name".into(), Value::String(field.name.clone()));
                item.insert("type".into(), kind_json(&field.kind));
                if let Some(default) = &field.default {
                    item.insert("default".into(), default.clone());
                }
                Value::Object(item)
            })
            .collect();
        serde_json::json!({
            "type": "record",
            "name": self.name,
            "fields": fields
        })
        .to_string()
    }
}

pub fn decode_avro(schema: &Schema, bytes: &[u8]) -> Result<Normalized, CodecError> {
    if bytes.starts_with(MAGIC) {
        let rows = decode_avro_container(schema, bytes)?;
        return rows.into_iter().next().ok_or(CodecError::Malformed);
    }
    decode_avro_record(schema, &AvroSchema::from_connect(schema), bytes)
}

pub fn encode_avro(schema: &Schema, normalized: &Normalized) -> Result<Vec<u8>, CodecError> {
    encode_avro_writer(&AvroSchema::from_connect(schema), schema, normalized)
}

pub fn encode_avro_writer(
    writer: &AvroSchema,
    schema: &Schema,
    normalized: &Normalized,
) -> Result<Vec<u8>, CodecError> {
    encode_record(writer, schema, normalized)
}

pub fn decode_avro_record(
    reader: &Schema,
    writer: &AvroSchema,
    bytes: &[u8],
) -> Result<Normalized, CodecError> {
    if bytes.len() > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let mut cursor = 0usize;
    let mut object = serde_json::Map::new();
    for field in &writer.fields {
        let value = read_kind(bytes, &mut cursor, &field.kind)?;
        object.insert(field.name.clone(), value);
    }
    if cursor != bytes.len() {
        return Err(CodecError::Malformed);
    }
    resolve_reader(reader, writer, &object)
}

pub fn decode_avro_container(schema: &Schema, bytes: &[u8]) -> Result<Vec<Normalized>, CodecError> {
    if bytes.len() > crate::json::MAX_BYTES.saturating_mul(4) {
        return Err(CodecError::Oversize);
    }
    if bytes.len() < 4 + 16 || &bytes[..4] != MAGIC {
        return Err(CodecError::Malformed);
    }
    let mut cursor = 4usize;
    let meta = read_metadata(bytes, &mut cursor)?;
    let codec = meta.get("avro.codec").map(String::as_str).unwrap_or("null");
    if codec != "null" {
        return Err(CodecError::UnsupportedCodec(codec.to_string()));
    }
    let writer = match meta.get("avro.schema") {
        Some(text) => AvroSchema::parse_json(text)?,
        None => AvroSchema::from_connect(schema),
    };
    let sync = bytes
        .get(cursor..cursor + 16)
        .ok_or(CodecError::Malformed)?
        .to_vec();
    cursor += 16;
    let mut rows = Vec::new();
    while cursor < bytes.len() {
        let count = read_long(bytes, &mut cursor)?;
        if count < 0 {
            return Err(CodecError::Malformed);
        }
        let size = read_long(bytes, &mut cursor)?;
        if size < 0 || size as usize > MAX_BLOCK {
            return Err(CodecError::Oversize);
        }
        let block = bytes
            .get(cursor..cursor + size as usize)
            .ok_or(CodecError::Malformed)?;
        cursor += size as usize;
        let mut inner = 0usize;
        for _ in 0..count {
            let start = inner;
            skip_record(block, &mut inner, &writer)?;
            rows.push(decode_avro_record(schema, &writer, &block[start..inner])?);
        }
        if inner != block.len() {
            return Err(CodecError::Malformed);
        }
        let marker = bytes
            .get(cursor..cursor + 16)
            .ok_or(CodecError::Malformed)?;
        if marker != sync.as_slice() {
            return Err(CodecError::Malformed);
        }
        cursor += 16;
    }
    Ok(rows)
}

pub fn encode_avro_container(schema: &Schema, rows: &[Normalized]) -> Result<Vec<u8>, CodecError> {
    let writer = AvroSchema::from_connect(schema);
    let mut payload = Vec::new();
    for row in rows {
        payload.extend(encode_record(&writer, schema, row)?);
    }
    if payload.len() > MAX_BLOCK {
        return Err(CodecError::Oversize);
    }
    let sync = [7u8; 16];
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    write_metadata(
        &mut out,
        &[
            ("avro.codec", b"null"),
            ("avro.schema", writer.to_json().as_bytes()),
        ],
    );
    out.extend_from_slice(&sync);
    write_long(&mut out, rows.len() as i64);
    write_long(&mut out, payload.len() as i64);
    out.extend_from_slice(&payload);
    out.extend_from_slice(&sync);
    Ok(out)
}

fn resolve_reader(
    reader: &Schema,
    writer: &AvroSchema,
    object: &serde_json::Map<String, Value>,
) -> Result<Normalized, CodecError> {
    let mut filled = object.clone();
    for spec in &reader.fields {
        if filled.contains_key(&spec.name) {
            continue;
        }
        let writer_field = writer.fields.iter().find(|field| field.name == spec.name);
        let default = writer_field
            .and_then(|field| field.default.clone())
            .or_else(|| spec.default.clone());
        match default {
            Some(default) => {
                filled.insert(spec.name.clone(), default);
            }
            None if spec.required => {
                return Err(CodecError::MissingRequired(spec.name.clone()));
            }
            None => {}
        }
    }
    reader.decode_json(&Value::Object(filled))
}

fn encode_record(
    writer: &AvroSchema,
    schema: &Schema,
    normalized: &Normalized,
) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    for field in &writer.fields {
        let spec = schema.field(&field.name).ok_or(CodecError::Malformed)?;
        let value = normalized
            .fields
            .iter()
            .find(|(id, _)| *id == spec.id)
            .map(|(_, field)| field)
            .unwrap_or(&Field::Absent);
        write_kind(&mut out, &field.kind, value)?;
    }
    Ok(out)
}

fn parse_record(value: &Value) -> Result<AvroSchema, CodecError> {
    let object = value.as_object().ok_or(CodecError::Malformed)?;
    if object.get("type").and_then(Value::as_str) != Some("record") {
        return Err(CodecError::Malformed);
    }
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or(CodecError::Malformed)?
        .to_string();
    let fields = object
        .get("fields")
        .and_then(Value::as_array)
        .ok_or(CodecError::Malformed)?;
    if fields.len() > 64 {
        return Err(CodecError::Oversize);
    }
    let mut parsed = Vec::new();
    for field in fields {
        let item = field.as_object().ok_or(CodecError::Malformed)?;
        parsed.push(AvroField {
            name: item
                .get("name")
                .and_then(Value::as_str)
                .ok_or(CodecError::Malformed)?
                .to_string(),
            kind: parse_kind(item.get("type").ok_or(CodecError::Malformed)?)?,
            default: item.get("default").cloned(),
        });
    }
    Ok(AvroSchema {
        name,
        fields: parsed,
    })
}

fn parse_kind(value: &Value) -> Result<AvroKind, CodecError> {
    if let Some(text) = value.as_str() {
        return Ok(match text {
            "null" => AvroKind::Null,
            "boolean" => AvroKind::Boolean,
            "int" | "long" => AvroKind::Long,
            "string" => AvroKind::String,
            "bytes" => AvroKind::Bytes,
            _ => return Err(CodecError::Malformed),
        });
    }
    if let Some(items) = value.as_array() {
        if items.len() > 4 {
            return Err(CodecError::Malformed);
        }
        let mut kinds = Vec::new();
        for item in items {
            kinds.push(parse_kind(item)?);
        }
        return Ok(AvroKind::Union(kinds));
    }
    let object = value.as_object().ok_or(CodecError::Malformed)?;
    match object.get("type").and_then(Value::as_str) {
        Some("enum") => {
            let symbols = object
                .get("symbols")
                .and_then(Value::as_array)
                .ok_or(CodecError::Malformed)?
                .iter()
                .map(|item| {
                    item.as_str()
                        .map(str::to_string)
                        .ok_or(CodecError::Malformed)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(AvroKind::Enum { symbols })
        }
        Some("bytes") if object.get("logicalType").and_then(Value::as_str) == Some("decimal") => {
            let scale = object
                .get("scale")
                .and_then(Value::as_u64)
                .ok_or(CodecError::Malformed)? as u32;
            Ok(AvroKind::Decimal { scale })
        }
        Some("long")
            if object.get("logicalType").and_then(Value::as_str) == Some("timestamp-millis") =>
        {
            Ok(AvroKind::Timestamp {
                unit: TimeUnit::Millis,
            })
        }
        Some("long")
            if object.get("logicalType").and_then(Value::as_str) == Some("timestamp-micros") =>
        {
            Ok(AvroKind::Timestamp {
                unit: TimeUnit::Micros,
            })
        }
        _ => Err(CodecError::Malformed),
    }
}

fn kind_json(kind: &AvroKind) -> Value {
    match kind {
        AvroKind::Null => Value::String("null".into()),
        AvroKind::Boolean => Value::String("boolean".into()),
        AvroKind::Long => Value::String("long".into()),
        AvroKind::String => Value::String("string".into()),
        AvroKind::Bytes => Value::String("bytes".into()),
        AvroKind::Enum { symbols } => serde_json::json!({
            "type": "enum",
            "name": "Enum",
            "symbols": symbols
        }),
        AvroKind::Union(kinds) => Value::Array(kinds.iter().map(kind_json).collect()),
        AvroKind::Decimal { scale } => serde_json::json!({
            "type": "bytes",
            "logicalType": "decimal",
            "precision": 38,
            "scale": scale
        }),
        AvroKind::Timestamp { unit } => serde_json::json!({
            "type": "long",
            "logicalType": match unit {
                TimeUnit::Millis => "timestamp-millis",
                TimeUnit::Micros | TimeUnit::Nanos => "timestamp-micros",
            }
        }),
    }
}

fn read_kind(bytes: &[u8], cursor: &mut usize, kind: &AvroKind) -> Result<Value, CodecError> {
    match kind {
        AvroKind::Null => Ok(Value::Null),
        AvroKind::Boolean => {
            let value = *bytes.get(*cursor).ok_or(CodecError::Malformed)?;
            *cursor += 1;
            match value {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                _ => Err(CodecError::Malformed),
            }
        }
        AvroKind::Long => Ok(Value::from(read_long(bytes, cursor)?)),
        AvroKind::String => Ok(Value::String(read_string(bytes, cursor)?)),
        AvroKind::Bytes => {
            let raw = read_bytes(bytes, cursor)?;
            Ok(Value::String(hex::encode(raw)))
        }
        AvroKind::Enum { symbols } => {
            let index = read_long(bytes, cursor)?;
            let symbol = symbols.get(index as usize).ok_or(CodecError::UnknownEnum)?;
            Ok(Value::String(symbol.clone()))
        }
        AvroKind::Union(kinds) => {
            let index = read_long(bytes, cursor)? as usize;
            let chosen = kinds.get(index).ok_or(CodecError::Malformed)?;
            read_kind(bytes, cursor, chosen)
        }
        AvroKind::Decimal { scale } => {
            let raw = read_bytes(bytes, cursor)?;
            let unscaled = decode_unscaled(&raw)?;
            Ok(Value::String(
                Decimal {
                    unscaled,
                    scale: *scale,
                }
                .canonical(),
            ))
        }
        AvroKind::Timestamp { unit } => {
            let value = read_long(bytes, cursor)?;
            Ok(Value::String(format_timestamp(value, *unit)))
        }
    }
}

fn write_kind(out: &mut Vec<u8>, kind: &AvroKind, field: &Field) -> Result<(), CodecError> {
    match (kind, field) {
        (AvroKind::Union(kinds), Field::Absent | Field::Null) => {
            let index = kinds
                .iter()
                .position(|item| matches!(item, AvroKind::Null))
                .ok_or(CodecError::Malformed)?;
            write_long(out, index as i64);
            Ok(())
        }
        (AvroKind::Union(kinds), other) => {
            let index = kinds
                .iter()
                .position(|item| !matches!(item, AvroKind::Null))
                .ok_or(CodecError::Malformed)?;
            write_long(out, index as i64);
            write_kind(out, &kinds[index], other)
        }
        (_, Field::Absent | Field::Null) => Err(CodecError::MissingRequired("avro".into())),
        (AvroKind::Boolean, Field::Bool(value)) => {
            out.push(u8::from(*value));
            Ok(())
        }
        (AvroKind::Long, Field::Int(value)) => {
            write_long(out, *value);
            Ok(())
        }
        (AvroKind::String, Field::Text(text) | Field::Enum(text)) => {
            write_string(out, text);
            Ok(())
        }
        (AvroKind::Enum { symbols }, Field::Enum(text)) => {
            let index = symbols
                .iter()
                .position(|item| item == text)
                .ok_or(CodecError::UnknownEnum)?;
            write_long(out, index as i64);
            Ok(())
        }
        (AvroKind::Decimal { scale }, Field::Decimal(decimal)) => {
            if decimal.scale != *scale {
                return Err(CodecError::LossyDecimal);
            }
            write_bytes(out, &encode_unscaled(decimal.unscaled));
            Ok(())
        }
        (AvroKind::Timestamp { unit }, Field::Timestamp { unix_nanos, .. }) => {
            let value = match unit {
                TimeUnit::Millis => unix_nanos / 1_000_000,
                TimeUnit::Micros => unix_nanos / 1_000,
                TimeUnit::Nanos => *unix_nanos,
            };
            write_long(
                out,
                i64::try_from(value).map_err(|_| CodecError::LossyTimestamp)?,
            );
            Ok(())
        }
        _ => Err(CodecError::Malformed),
    }
}

fn skip_record(bytes: &[u8], cursor: &mut usize, schema: &AvroSchema) -> Result<(), CodecError> {
    for field in &schema.fields {
        let _ = read_kind(bytes, cursor, &field.kind)?;
    }
    Ok(())
}

fn read_metadata(
    bytes: &[u8],
    cursor: &mut usize,
) -> Result<std::collections::BTreeMap<String, String>, CodecError> {
    let mut map = std::collections::BTreeMap::new();
    loop {
        let count = read_long(bytes, cursor)?;
        if count == 0 {
            break;
        }
        if !(0..=32).contains(&count) {
            return Err(CodecError::Malformed);
        }
        for _ in 0..count {
            let key = read_string(bytes, cursor)?;
            let value = read_bytes(bytes, cursor)?;
            let text = String::from_utf8(value).map_err(|_| CodecError::Malformed)?;
            map.insert(key, text);
        }
    }
    Ok(map)
}

fn write_metadata(out: &mut Vec<u8>, entries: &[(&str, &[u8])]) {
    write_long(out, entries.len() as i64);
    for (key, value) in entries {
        write_string(out, key);
        write_bytes(out, value);
    }
    write_long(out, 0);
}

fn read_long(bytes: &[u8], cursor: &mut usize) -> Result<i64, CodecError> {
    let mut value = 0u64;
    for shift in 0..10 {
        let byte = *bytes.get(*cursor).ok_or(CodecError::Malformed)?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << (shift * 7);
        if byte & 0x80 == 0 {
            let decoded = ((value >> 1) as i64) ^ (-((value & 1) as i64));
            return Ok(decoded);
        }
    }
    Err(CodecError::Malformed)
}

fn write_long(out: &mut Vec<u8>, value: i64) {
    let mut encoded = ((value << 1) ^ (value >> 63)) as u64;
    while encoded >= 0x80 {
        out.push((encoded as u8) | 0x80);
        encoded >>= 7;
    }
    out.push(encoded as u8);
}

fn read_bytes(bytes: &[u8], cursor: &mut usize) -> Result<Vec<u8>, CodecError> {
    let len = read_long(bytes, cursor)?;
    if len < 0 || len as usize > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let slice = bytes
        .get(*cursor..*cursor + len as usize)
        .ok_or(CodecError::Malformed)?;
    *cursor += len as usize;
    Ok(slice.to_vec())
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

fn read_string(bytes: &[u8], cursor: &mut usize) -> Result<String, CodecError> {
    String::from_utf8(read_bytes(bytes, cursor)?).map_err(|_| CodecError::Malformed)
}

fn write_string(out: &mut Vec<u8>, text: &str) {
    write_bytes(out, text.as_bytes());
}

fn encode_unscaled(value: i128) -> Vec<u8> {
    let mut bytes = value.to_be_bytes().to_vec();
    while bytes.len() > 1
        && ((bytes[0] == 0 && bytes[1] & 0x80 == 0) || (bytes[0] == 0xff && bytes[1] & 0x80 != 0))
    {
        bytes.remove(0);
    }
    bytes
}

fn decode_unscaled(bytes: &[u8]) -> Result<i128, CodecError> {
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(CodecError::LossyDecimal);
    }
    let mut padded = if bytes[0] & 0x80 != 0 {
        vec![0xff; 16]
    } else {
        vec![0; 16]
    };
    padded[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(padded.try_into().unwrap()))
}

fn format_timestamp(value: i64, unit: TimeUnit) -> String {
    let nanos = match unit {
        TimeUnit::Millis => i128::from(value) * 1_000_000,
        TimeUnit::Micros => i128::from(value) * 1_000,
        TimeUnit::Nanos => i128::from(value),
    };
    let secs = nanos.div_euclid(1_000_000_000);
    let frac = nanos.rem_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400) as i32;
    let tod = secs.rem_euclid(86_400) as u32;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        frac
    )
}

fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i32 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (y + i32::from(m <= 2), m, d)
}
