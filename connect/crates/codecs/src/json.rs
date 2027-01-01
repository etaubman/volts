use serde_json::Value;

use crate::schema::Schema;
use crate::types::{json_depth, CodecError, Normalized};

pub const MAX_BYTES: usize = 262_144;
pub const MAX_DEPTH: usize = 32;

pub fn decode_json(schema: &Schema, bytes: &[u8]) -> Result<Normalized, CodecError> {
    if bytes.len() > MAX_BYTES {
        return Err(CodecError::Oversize);
    }
    reject_duplicate_keys(bytes)?;
    let value: Value = serde_json::from_slice(bytes).map_err(|_| CodecError::Malformed)?;
    json_depth(&value, 1, MAX_DEPTH)?;
    if value.get("delete") == Some(&Value::Null) {
        return Err(CodecError::NullNotDelete);
    }
    let mut normalized = schema.decode_json(&value)?;
    normalized.original = bytes.to_vec();
    Ok(normalized)
}

fn reject_duplicate_keys(bytes: &[u8]) -> Result<(), CodecError> {
    let text = std::str::from_utf8(bytes).map_err(|_| CodecError::Malformed)?;
    let mut keys = Vec::new();
    let mut in_string = false;
    let mut escape = false;
    let mut current = String::new();
    let mut collecting_key = false;
    for ch in text.chars() {
        if in_string {
            if escape {
                current.push(ch);
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_string = false;
                if collecting_key {
                    if keys.iter().any(|seen| seen == &current) {
                        return Err(CodecError::DuplicateKey);
                    }
                    keys.push(current.clone());
                    collecting_key = false;
                }
                current.clear();
            } else {
                current.push(ch);
            }
            continue;
        }
        if ch == '"' {
            in_string = true;
            collecting_key = true;
            current.clear();
        }
    }
    Ok(())
}
