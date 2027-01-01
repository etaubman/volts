use crate::schema::Schema;
use crate::types::{CodecError, Decimal, Field, Normalized};

/// Bounded Avro-like binary: field count, then id + tag + payload.
pub fn decode_avro(schema: &Schema, bytes: &[u8]) -> Result<Normalized, CodecError> {
    if bytes.len() > crate::json::MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    let mut cursor = 0usize;
    let count = read_u8(bytes, &mut cursor)? as usize;
    if count > schema.fields.len() {
        return Err(CodecError::Malformed);
    }
    let mut object = serde_json::Map::new();
    for _ in 0..count {
        let id = read_u16(bytes, &mut cursor)?;
        let spec = schema
            .fields
            .iter()
            .find(|field| field.id == id)
            .ok_or(CodecError::Malformed)?;
        let tag = read_u8(bytes, &mut cursor)?;
        let value = match tag {
            0 => serde_json::Value::Null,
            1 => serde_json::Value::String(read_text(bytes, &mut cursor)?),
            2 => serde_json::Value::from(read_i64(bytes, &mut cursor)?),
            _ => return Err(CodecError::Malformed),
        };
        if spec.name == "price" {
            if let serde_json::Value::String(text) = &value {
                Decimal::parse(text)?;
            }
        }
        object.insert(spec.name.clone(), value);
    }
    schema.decode_json(&serde_json::Value::Object(object))
}

pub fn encode_avro(normalized: &Normalized) -> Vec<u8> {
    let mut out = vec![normalized.fields.len() as u8];
    for (id, field) in &normalized.fields {
        out.extend_from_slice(&id.to_be_bytes());
        match field {
            Field::Null | Field::Absent => out.push(0),
            Field::Text(text) | Field::Enum(text) => {
                out.push(1);
                out.extend_from_slice(&(text.len() as u16).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
            Field::Decimal(decimal) => {
                let text = decimal.canonical();
                out.push(1);
                out.extend_from_slice(&(text.len() as u16).to_be_bytes());
                out.extend_from_slice(text.as_bytes());
            }
            Field::Int(value) => {
                out.push(2);
                out.extend_from_slice(&value.to_be_bytes());
            }
            _ => out.push(0),
        }
    }
    out
}

fn read_u8(bytes: &[u8], cursor: &mut usize) -> Result<u8, CodecError> {
    let value = *bytes.get(*cursor).ok_or(CodecError::Malformed)?;
    *cursor += 1;
    Ok(value)
}

fn read_u16(bytes: &[u8], cursor: &mut usize) -> Result<u16, CodecError> {
    let slice = bytes
        .get(*cursor..*cursor + 2)
        .ok_or(CodecError::Malformed)?;
    *cursor += 2;
    Ok(u16::from_be_bytes([slice[0], slice[1]]))
}

fn read_i64(bytes: &[u8], cursor: &mut usize) -> Result<i64, CodecError> {
    let slice = bytes
        .get(*cursor..*cursor + 8)
        .ok_or(CodecError::Malformed)?;
    *cursor += 8;
    Ok(i64::from_be_bytes(slice.try_into().unwrap()))
}

fn read_text(bytes: &[u8], cursor: &mut usize) -> Result<String, CodecError> {
    let len = read_u16(bytes, cursor)? as usize;
    let slice = bytes
        .get(*cursor..*cursor + len)
        .ok_or(CodecError::Malformed)?;
    *cursor += len;
    String::from_utf8(slice.to_vec()).map_err(|_| CodecError::Malformed)
}
