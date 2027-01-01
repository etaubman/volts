use crate::schema::Schema;
use crate::types::{CodecError, Normalized};

/// Bounded protobuf-like payload: repeated key/value length-delimited fields.
pub fn decode_protobuf(schema: &Schema, bytes: &[u8]) -> Result<Normalized, CodecError> {
    if bytes.len() > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let mut cursor = 0usize;
    let mut object = serde_json::Map::new();
    let mut seen = Vec::new();
    while cursor < bytes.len() {
        let key = read_varint(bytes, &mut cursor)?;
        let field_number = (key >> 3) as u16;
        let wire = key & 0x7;
        if seen.contains(&field_number) {
            return Err(CodecError::Malformed);
        }
        seen.push(field_number);
        let spec = schema
            .fields
            .iter()
            .find(|field| field.id == field_number)
            .ok_or(CodecError::Malformed)?;
        if wire != 2 {
            return Err(CodecError::Malformed);
        }
        let len = read_varint(bytes, &mut cursor)? as usize;
        let slice = bytes
            .get(cursor..cursor + len)
            .ok_or(CodecError::Malformed)?;
        cursor += len;
        let text = String::from_utf8(slice.to_vec()).map_err(|_| CodecError::Malformed)?;
        object.insert(spec.name.clone(), serde_json::Value::String(text));
    }
    schema.decode_json(&serde_json::Value::Object(object))
}

pub fn encode_protobuf(normalized: &Normalized) -> Vec<u8> {
    let mut out = Vec::new();
    for (id, field) in &normalized.fields {
        let text = match field {
            crate::types::Field::Text(text) | crate::types::Field::Enum(text) => text.clone(),
            crate::types::Field::Decimal(decimal) => decimal.canonical(),
            crate::types::Field::Null | crate::types::Field::Absent => continue,
            _ => continue,
        };
        write_varint(&mut out, ((*id as u64) << 3) | 2);
        write_varint(&mut out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
    }
    out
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
