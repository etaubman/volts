use crate::schema::{FieldKind, Schema};
use crate::types::{CodecError, Field, Normalized};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoField {
    pub number: u16,
    pub name: String,
    pub kind: ProtoKind,
    pub optional: bool,
    pub oneof: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtoKind {
    Bool,
    Int64,
    String,
    Enum { values: Vec<String> },
    Decimal { scale: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoDescriptor {
    pub name: String,
    pub fields: Vec<ProtoField>,
}

impl ProtoDescriptor {
    pub fn from_connect(schema: &Schema) -> Self {
        Self {
            name: schema.name.clone(),
            fields: schema
                .fields
                .iter()
                .map(|field| ProtoField {
                    number: field.id,
                    name: field.name.clone(),
                    kind: match &field.kind {
                        FieldKind::Bool => ProtoKind::Bool,
                        FieldKind::Int => ProtoKind::Int64,
                        FieldKind::Decimal { scale } => ProtoKind::Decimal { scale: *scale },
                        FieldKind::Text | FieldKind::Timestamp { .. } => ProtoKind::String,
                        FieldKind::Enum { values } => ProtoKind::Enum {
                            values: values.clone(),
                        },
                    },
                    optional: !field.required,
                    oneof: None,
                })
                .collect(),
        }
    }

    pub fn parse_json(text: &str) -> Result<Self, CodecError> {
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|_| CodecError::Malformed)?;
        let object = value.as_object().ok_or(CodecError::Malformed)?;
        let name = object
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or(CodecError::Malformed)?
            .to_string();
        let fields = object
            .get("fields")
            .and_then(serde_json::Value::as_array)
            .ok_or(CodecError::Malformed)?;
        if fields.len() > 64 {
            return Err(CodecError::Oversize);
        }
        let mut parsed = Vec::new();
        let mut numbers = Vec::new();
        for field in fields {
            let item = field.as_object().ok_or(CodecError::Malformed)?;
            let number = item
                .get("number")
                .and_then(serde_json::Value::as_u64)
                .ok_or(CodecError::Malformed)? as u16;
            if number == 0 || numbers.contains(&number) {
                return Err(CodecError::Malformed);
            }
            numbers.push(number);
            parsed.push(ProtoField {
                number,
                name: item
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .ok_or(CodecError::Malformed)?
                    .to_string(),
                kind: parse_kind(item)?,
                optional: item
                    .get("optional")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                oneof: item
                    .get("oneof")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
            });
        }
        Ok(Self {
            name,
            fields: parsed,
        })
    }
}

pub fn decode_protobuf(schema: &Schema, bytes: &[u8]) -> Result<Normalized, CodecError> {
    decode_protobuf_with(schema, &ProtoDescriptor::from_connect(schema), bytes)
}

pub fn decode_protobuf_with(
    schema: &Schema,
    descriptor: &ProtoDescriptor,
    bytes: &[u8],
) -> Result<Normalized, CodecError> {
    if bytes.len() > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let mut cursor = 0usize;
    let mut object = serde_json::Map::new();
    let mut seen = Vec::new();
    let mut oneofs = Vec::new();
    while cursor < bytes.len() {
        let key = read_varint(bytes, &mut cursor)?;
        let number = (key >> 3) as u16;
        let wire = key & 0x7;
        if seen.contains(&number) {
            return Err(CodecError::Malformed);
        }
        seen.push(number);
        let Some(field) = descriptor
            .fields
            .iter()
            .find(|field| field.number == number)
        else {
            skip_unknown(bytes, &mut cursor, wire)?;
            continue;
        };
        if let Some(group) = &field.oneof {
            if oneofs.iter().any(|seen| seen == group) {
                return Err(CodecError::Malformed);
            }
            oneofs.push(group.clone());
        }
        let value = read_field(bytes, &mut cursor, wire, field)?;
        object.insert(field.name.clone(), value);
    }
    let mut normalized = schema.decode_json(&serde_json::Value::Object(object))?;
    normalized.original = bytes.to_vec();
    Ok(normalized)
}

pub fn encode_protobuf(schema: &Schema, normalized: &Normalized) -> Result<Vec<u8>, CodecError> {
    encode_protobuf_with(&ProtoDescriptor::from_connect(schema), schema, normalized)
}

pub fn encode_protobuf_with(
    descriptor: &ProtoDescriptor,
    schema: &Schema,
    normalized: &Normalized,
) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    for field in &descriptor.fields {
        let spec = schema.field(&field.name).ok_or(CodecError::Malformed)?;
        let value = normalized
            .fields
            .iter()
            .find(|(id, _)| *id == spec.id)
            .map(|(_, field)| field)
            .unwrap_or(&Field::Absent);
        if matches!(value, Field::Absent | Field::Null) {
            if spec.required {
                return Err(CodecError::MissingRequired(spec.name.clone()));
            }
            continue;
        }
        write_field(&mut out, field, value)?;
    }
    Ok(out)
}

fn parse_kind(item: &serde_json::Map<String, serde_json::Value>) -> Result<ProtoKind, CodecError> {
    match item.get("type").and_then(serde_json::Value::as_str) {
        Some("bool") => Ok(ProtoKind::Bool),
        Some("int64") => Ok(ProtoKind::Int64),
        Some("string") => Ok(ProtoKind::String),
        Some("enum") => {
            let values = item
                .get("values")
                .and_then(serde_json::Value::as_array)
                .ok_or(CodecError::Malformed)?
                .iter()
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_string)
                        .ok_or(CodecError::Malformed)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ProtoKind::Enum { values })
        }
        Some("decimal") => {
            let scale = item
                .get("scale")
                .and_then(serde_json::Value::as_u64)
                .ok_or(CodecError::Malformed)? as u32;
            Ok(ProtoKind::Decimal { scale })
        }
        _ => Err(CodecError::Malformed),
    }
}

fn read_field(
    bytes: &[u8],
    cursor: &mut usize,
    wire: u64,
    field: &ProtoField,
) -> Result<serde_json::Value, CodecError> {
    match &field.kind {
        ProtoKind::Bool => {
            if wire != 0 {
                return Err(CodecError::Malformed);
            }
            Ok(serde_json::Value::Bool(read_varint(bytes, cursor)? != 0))
        }
        ProtoKind::Int64 => {
            if wire != 0 {
                return Err(CodecError::Malformed);
            }
            Ok(serde_json::Value::from(read_varint(bytes, cursor)? as i64))
        }
        ProtoKind::Enum { values } => {
            if wire != 0 {
                return Err(CodecError::Malformed);
            }
            let index = read_varint(bytes, cursor)? as usize;
            let symbol = values.get(index).ok_or(CodecError::UnknownEnum)?;
            Ok(serde_json::Value::String(symbol.clone()))
        }
        ProtoKind::String | ProtoKind::Decimal { .. } => {
            if wire != 2 {
                return Err(CodecError::Malformed);
            }
            let text = read_len_string(bytes, cursor)?;
            if let ProtoKind::Decimal { scale } = field.kind {
                let decimal = crate::types::Decimal::parse(&text)?;
                if decimal.scale != scale {
                    return Err(CodecError::LossyDecimal);
                }
            }
            Ok(serde_json::Value::String(text))
        }
    }
}

fn write_field(out: &mut Vec<u8>, field: &ProtoField, value: &Field) -> Result<(), CodecError> {
    match (&field.kind, value) {
        (ProtoKind::Bool, Field::Bool(flag)) => {
            write_varint(out, u64::from(field.number) << 3);
            write_varint(out, u64::from(*flag));
        }
        (ProtoKind::Int64, Field::Int(number)) => {
            write_varint(out, u64::from(field.number) << 3);
            write_varint(out, *number as u64);
        }
        (ProtoKind::Enum { values }, Field::Enum(text)) => {
            let index = values
                .iter()
                .position(|item| item == text)
                .ok_or(CodecError::UnknownEnum)?;
            write_varint(out, u64::from(field.number) << 3);
            write_varint(out, index as u64);
        }
        (ProtoKind::String, Field::Text(text) | Field::Enum(text)) => {
            write_len(out, field.number, text.as_bytes());
        }
        (ProtoKind::Decimal { scale }, Field::Decimal(decimal)) => {
            if decimal.scale != *scale {
                return Err(CodecError::LossyDecimal);
            }
            write_len(out, field.number, decimal.canonical().as_bytes());
        }
        _ => return Err(CodecError::Malformed),
    }
    Ok(())
}

fn skip_unknown(bytes: &[u8], cursor: &mut usize, wire: u64) -> Result<(), CodecError> {
    match wire {
        0 => {
            read_varint(bytes, cursor)?;
        }
        1 => {
            bytes
                .get(*cursor..*cursor + 8)
                .ok_or(CodecError::Malformed)?;
            *cursor += 8;
        }
        2 => {
            let len = read_varint(bytes, cursor)? as usize;
            if len > crate::json::MAX_BYTES {
                return Err(CodecError::Oversize);
            }
            bytes
                .get(*cursor..*cursor + len)
                .ok_or(CodecError::Malformed)?;
            *cursor += len;
        }
        5 => {
            bytes
                .get(*cursor..*cursor + 4)
                .ok_or(CodecError::Malformed)?;
            *cursor += 4;
        }
        _ => return Err(CodecError::Malformed),
    }
    Ok(())
}

fn read_len_string(bytes: &[u8], cursor: &mut usize) -> Result<String, CodecError> {
    let len = read_varint(bytes, cursor)? as usize;
    if len > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let slice = bytes
        .get(*cursor..*cursor + len)
        .ok_or(CodecError::Malformed)?;
    *cursor += len;
    String::from_utf8(slice.to_vec()).map_err(|_| CodecError::Malformed)
}

fn write_len(out: &mut Vec<u8>, number: u16, bytes: &[u8]) {
    write_varint(out, (u64::from(number) << 3) | 2);
    write_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn read_varint(bytes: &[u8], cursor: &mut usize) -> Result<u64, CodecError> {
    let mut value = 0u64;
    for shift in 0..10 {
        let byte = *bytes.get(*cursor).ok_or(CodecError::Malformed)?;
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << (shift * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(CodecError::Malformed)
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}
