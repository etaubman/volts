use crate::{scan::ingress_scan, FrameError, DEFAULT_LIMITS};
use serde::de::{Deserialize, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

/// Parse exactly one native JSON control message. Unlike the legacy JSON
/// decoder, reject repeated keys at any depth before interpreting the message.
/// The caller supplies its effective frame budget after negotiation.
pub fn parse_control(input: &str, max_bytes: usize) -> Result<Value, FrameError> {
    if input.len() > max_bytes.min(DEFAULT_LIMITS.max_frame_bytes)
        || ingress_scan(input).max_depth > DEFAULT_LIMITS.max_nesting
    {
        return Err(FrameError::TooLarge);
    }
    let Unique(value) = serde_json::from_str(input).map_err(|_| FrameError::Json)?;
    if value.get("op").and_then(Value::as_str).is_none() {
        return Err(FrameError::MissingOp);
    }
    Ok(value)
}

struct Unique(Value);
struct UniqueVisitor;

impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        de.deserialize_any(UniqueVisitor)
    }
}

impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = Unique;

    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("a JSON value with distinct object keys")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Unique, M::Error> {
        let mut object = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if object.contains_key(&key) {
                return Err(M::Error::custom("duplicate native control field"));
            }
            object.insert(key, map.next_value::<Unique>()?.0);
        }
        Ok(Unique(Value::Object(object)))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Unique, S::Error> {
        let mut array = Vec::new();
        while let Some(Unique(v)) = seq.next_element()? {
            array.push(v);
        }
        Ok(Unique(Value::Array(array)))
    }

    fn visit_str<E>(self, v: &str) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_bool<E>(self, v: bool) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_unit<E>(self) -> Result<Unique, E> {
        Ok(Unique(Value::Null))
    }
}
