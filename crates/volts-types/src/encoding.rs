//! Canonical length-prefixed, type-tagged key encoding (requirements §4).

use thiserror::Error;

const MAX_KEY_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum KeyComponent {
    Utf8Text = 1,
    Int64 = 2,
    UInt64 = 3,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KeyEncodingError {
    #[error("encoded key exceeds {MAX_KEY_BYTES} bytes")]
    TooLong,
    #[error("invalid key component tag")]
    InvalidTag,
    #[error("utf-8 key component is invalid")]
    InvalidUtf8,
}

/// Encode each component as a one-byte tag, a big-endian four-byte length
/// and the original payload bytes. Lengths preserve boundaries even when
/// text contains separators or a component is empty.
///
/// Supply the intended integer representation and valid UTF-8 text. This
/// function copies payloads verbatim. The 256-byte limit includes five
/// bytes of framing per component.
///
/// ```
/// use volts_types::{decode_key, encode_key, KeyComponent::Utf8Text};
///
/// let key = encode_key(&[(&Utf8Text, b"orders"), (&Utf8Text, b"P-1048")])?;
/// let parts = decode_key(&key)?;
/// assert_eq!(parts[1].1, b"P-1048");
/// # Ok::<(), volts_types::KeyEncodingError>(())
/// ```
pub fn encode_key(components: &[(&KeyComponent, &[u8])]) -> Result<Vec<u8>, KeyEncodingError> {
    let mut out = Vec::new();
    for (tag, payload) in components {
        out.push(**tag as u8);
        let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(payload);
        if out.len() > MAX_KEY_BYTES {
            return Err(KeyEncodingError::TooLong);
        }
    }
    Ok(out)
}

/// Recover ordered, owned components and validate UTF-8 text. Integer
/// payloads stay in byte form. Unknown tags and truncated component
/// boundaries both return [`KeyEncodingError::InvalidTag`].
pub fn decode_key(bytes: &[u8]) -> Result<Vec<(KeyComponent, Vec<u8>)>, KeyEncodingError> {
    if bytes.len() > MAX_KEY_BYTES {
        return Err(KeyEncodingError::TooLong);
    }
    let mut pos = 0;
    let mut out = Vec::new();
    while pos < bytes.len() {
        let tag_byte = bytes[pos];
        pos += 1;
        let tag = match tag_byte {
            1 => KeyComponent::Utf8Text,
            2 => KeyComponent::Int64,
            3 => KeyComponent::UInt64,
            _ => return Err(KeyEncodingError::InvalidTag),
        };
        if pos + 4 > bytes.len() {
            return Err(KeyEncodingError::InvalidTag);
        }
        let len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > bytes.len() {
            return Err(KeyEncodingError::InvalidTag);
        }
        let payload = bytes[pos..pos + len].to_vec();
        pos += len;
        if tag == KeyComponent::Utf8Text && std::str::from_utf8(&payload).is_err() {
            return Err(KeyEncodingError::InvalidUtf8);
        }
        out.push((tag, payload));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn fixture_key_vectors_round_trip() {
        let raw = include_str!("../../../fixtures/keys/vectors.json");
        let doc: Value = serde_json::from_str(raw).expect("vectors.json");
        for entry in doc["vectors"].as_array().expect("vectors array") {
            let hex = entry["hex"].as_str().expect("hex");
            let bytes = hex::decode(hex).expect("hex decode");
            let decoded = decode_key(&bytes).expect("decode fixture key");
            let re = encode_key(
                &decoded
                    .iter()
                    .map(|(tag, payload)| (tag, payload.as_slice()))
                    .collect::<Vec<_>>(),
            )
            .expect("re-encode");
            assert_eq!(re, bytes, "round-trip mismatch for {hex}");
        }
    }

    #[test]
    fn round_trip_text_key() {
        let enc = encode_key(&[(&KeyComponent::Utf8Text, b"order:A")]).unwrap();
        let dec = decode_key(&enc).unwrap();
        assert_eq!(dec.len(), 1);
        assert_eq!(dec[0].1, b"order:A");
    }
}
