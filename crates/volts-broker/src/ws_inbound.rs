//! Fast-path decode for simple inbound WebSocket **text** payloads (flat `PUBLISH`
//! frames). Falls back to [`volts_protocol::decode_message`] for every other shape.

use std::collections::HashMap;

use serde_json::Value;
use volts_protocol::scan::{ingress_scan, IngressScan};
use volts_protocol::ProtocolLimits;
use volts_protocol::{decode_message, Decoded, FrameError, PublishFrame};

/// Decode one complete text frame from a WebSocket `TEXT` message.
pub fn decode_inbound_message(limits: &ProtocolLimits, text: &str) -> Result<Decoded, FrameError> {
    limits
        .check_frame_size(text.len())
        .map_err(|_| FrameError::TooLarge)?;
    let scan = ingress_scan(text);
    if scan.max_depth > limits.limits.max_nesting {
        return Err(FrameError::TooLarge);
    }
    if flat_candidate(scan) {
        if let Some(frame) = try_parse_flat_publish(text) {
            return Ok(Decoded::Publish(Box::new(frame)));
        }
    }
    decode_message(limits, text)
}

#[inline]
fn flat_candidate(scan: IngressScan) -> bool {
    scan.publish_literal && scan.max_depth == 1
}

/// Hand-rolled parse for a single-level JSON object whose values are JSON scalars
/// only (no nested objects or arrays). Any backslash inside a string forces fallback.
fn try_parse_flat_publish(text: &str) -> Option<PublishFrame> {
    let mut p = Parser::new(text);
    let fields = p.parse_flat_object()?;
    if fields.get("op")?.as_str()? != "PUBLISH" {
        return None;
    }
    let mut object = serde_json::Map::new();
    for (k, v) in fields {
        object.insert(k, v.into_value()?);
    }
    serde_json::from_value(Value::Object(object)).ok()
}

#[derive(Debug, Clone)]
enum FieldValue {
    String(String),
    Number(serde_json::Number),
    Bool(bool),
    Null,
}

impl FieldValue {
    fn as_str(&self) -> Option<&str> {
        match self {
            FieldValue::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    fn into_value(self) -> Option<Value> {
        Some(match self {
            FieldValue::String(s) => Value::String(s),
            FieldValue::Number(n) => Value::Number(n),
            FieldValue::Bool(b) => Value::Bool(b),
            FieldValue::Null => Value::Null,
        })
    }
}

struct Parser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    i: usize,
}

impl<'a> Parser<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            bytes: text.as_bytes(),
            i: 0,
        }
    }

    fn parse_flat_object(&mut self) -> Option<HashMap<String, FieldValue>> {
        self.skip_ws();
        self.expect_byte(b'{')?;
        self.skip_ws();
        let mut out = HashMap::new();
        if self.peek_byte()? == b'}' {
            self.i += 1;
            self.skip_ws();
            self.ensure_end()?;
            return Some(out);
        }
        loop {
            let key = self.parse_string()?;
            if out.contains_key(&key) {
                return None;
            }
            self.skip_ws();
            self.expect_byte(b':')?;
            self.skip_ws();
            let value = self.parse_flat_value()?;
            out.insert(key, value);
            self.skip_ws();
            match self.peek_byte()? {
                b',' => {
                    self.i += 1;
                    self.skip_ws();
                }
                b'}' => {
                    self.i += 1;
                    self.skip_ws();
                    break;
                }
                _ => return None,
            }
        }
        self.ensure_end()?;
        Some(out)
    }

    fn parse_flat_value(&mut self) -> Option<FieldValue> {
        match self.peek_byte()? {
            b'"' => self.parse_string().map(FieldValue::String),
            b'n' => {
                self.expect_literal("null")?;
                Some(FieldValue::Null)
            }
            b't' => {
                self.expect_literal("true")?;
                Some(FieldValue::Bool(true))
            }
            b'f' => {
                self.expect_literal("false")?;
                Some(FieldValue::Bool(false))
            }
            b'-' | b'0'..=b'9' => self.parse_number().map(FieldValue::Number),
            b'{' | b'[' => None,
            _ => None,
        }
    }

    fn parse_string(&mut self) -> Option<String> {
        self.expect_byte(b'"')?;
        let start = self.i;
        while self.i < self.bytes.len() {
            match self.bytes[self.i] {
                b'"' => {
                    let raw = &self.text[start..self.i];
                    self.i += 1;
                    return Some(raw.to_string());
                }
                b'\\' => return None,
                b if b < 0x20 => return None,
                _ => self.i += 1,
            }
        }
        None
    }

    fn parse_number(&mut self) -> Option<serde_json::Number> {
        let start = self.i;
        if self.bytes[self.i] == b'-' {
            self.i += 1;
        }
        if self.i >= self.bytes.len() {
            return None;
        }
        if self.bytes[self.i] == b'0' {
            self.i += 1;
        } else if self.bytes[self.i].is_ascii_digit() {
            while self.i < self.bytes.len() && self.bytes[self.i].is_ascii_digit() {
                self.i += 1;
            }
        } else {
            return None;
        }
        if self.i < self.bytes.len() && self.bytes[self.i] == b'.' {
            self.i += 1;
            if self.i >= self.bytes.len() || !self.bytes[self.i].is_ascii_digit() {
                return None;
            }
            while self.i < self.bytes.len() && self.bytes[self.i].is_ascii_digit() {
                self.i += 1;
            }
        }
        if self.i < self.bytes.len() && (self.bytes[self.i] == b'e' || self.bytes[self.i] == b'E') {
            self.i += 1;
            if self.i < self.bytes.len()
                && (self.bytes[self.i] == b'+' || self.bytes[self.i] == b'-')
            {
                self.i += 1;
            }
            if self.i >= self.bytes.len() || !self.bytes[self.i].is_ascii_digit() {
                return None;
            }
            while self.i < self.bytes.len() && self.bytes[self.i].is_ascii_digit() {
                self.i += 1;
            }
        }
        let slice = &self.text[start..self.i];
        slice.parse().ok()
    }

    fn skip_ws(&mut self) {
        while self.i < self.bytes.len() && is_json_whitespace(self.bytes[self.i]) {
            self.i += 1;
        }
    }

    fn peek_byte(&self) -> Option<u8> {
        self.bytes.get(self.i).copied()
    }

    fn expect_byte(&mut self, want: u8) -> Option<()> {
        if self.peek_byte()? == want {
            self.i += 1;
            Some(())
        } else {
            None
        }
    }

    fn expect_literal(&mut self, lit: &str) -> Option<()> {
        if self.text[self.i..].starts_with(lit) {
            self.i += lit.len();
            Some(())
        } else {
            None
        }
    }

    fn ensure_end(&self) -> Option<()> {
        (self.i == self.bytes.len()).then_some(())
    }
}

#[inline]
fn is_json_whitespace(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_protocol::parse_command_owned;

    fn reference_decode(limits: &ProtocolLimits, text: &str) -> Result<Decoded, FrameError> {
        decode_message(limits, text)
    }

    fn decoded_eq(a: &Result<Decoded, FrameError>, b: &Result<Decoded, FrameError>) {
        match (a, b) {
            (Ok(Decoded::Publish(x)), Ok(Decoded::Publish(y))) => {
                assert_eq!(x.as_ref(), y.as_ref());
            }
            (Ok(Decoded::Value(x)), Ok(Decoded::Value(y))) => assert_eq!(x, y),
            (Err(e1), Err(e2)) => assert_eq!(e1, e2),
            (a, b) => panic!("mismatch {a:?} vs {b:?}"),
        }
    }

    #[test]
    fn flat_candidate_is_only_a_routing_hint() {
        let flat = r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}"#;
        let nested = r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"nested":1}}"#;
        let flat_scan = ingress_scan(flat);
        let nested_scan = ingress_scan(nested);
        assert!(flat_scan.publish_literal);
        assert_eq!(flat_scan.max_depth, 1);
        assert!(flat_candidate(flat_scan));
        assert!(nested_scan.publish_literal);
        assert!(nested_scan.max_depth > 1);
        assert!(!flat_candidate(nested_scan));
    }

    #[test]
    fn nested_publish_preserves_limits_and_reference() {
        let limits = ProtocolLimits::default();
        let samples = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"nested":1}}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":[1,2]}"#,
            r#"{"op":"PUBLISH","rid":"r\"x","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","key":"dup"}"#,
            r#"{"op":"PUBLISH","rid":"r"#,
            r#"{"rid":"PUBLISH"}"#,
        ];
        let mut tight = limits;
        tight.limits.max_frame_bytes = 64;
        for text in &samples {
            decoded_eq(
                &decode_inbound_message(&limits, text),
                &reference_decode(&limits, text),
            );
            if text.len() <= tight.limits.max_frame_bytes {
                decoded_eq(
                    &decode_inbound_message(&tight, text),
                    &reference_decode(&tight, text),
                );
            }
        }
        let deep = format!("{}{}", "[".repeat(limits.limits.max_nesting + 2), "]");
        decoded_eq(
            &decode_inbound_message(&limits, &deep),
            &reference_decode(&limits, &deep),
        );
    }

    #[test]
    fn fast_path_taken_for_flat_publish() {
        let text = r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}"#;
        assert!(try_parse_flat_publish(text).is_some());
        let limits = ProtocolLimits::default();
        decoded_eq(
            &decode_inbound_message(&limits, text),
            &reference_decode(&limits, text),
        );
    }

    #[test]
    fn differential_corpus_matches_reference_decoder() {
        let limits = ProtocolLimits::default();
        let corpus = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"plain"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","delete":true,"expectedVersion":"9"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerId":"p","producerSeq":7}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":"18446744073709551615"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","expiration":null}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","extra":"ignored","tail":false}"#,
            r#"{"rid":"r","op":"PUBLISH","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r\"x","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"nested":1}}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":[1,2]}"#,
            r#"{"op":"PUBLISH","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","key":"dup"}"#,
            r#"{"op":"PING","rid":"r"}"#,
            r#"{"op":"SUBSCRIBE","rid":"PUBLISH","sid":"s","topic":"t"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"oversized","extra":"\u6587"}"#,
            r#"{"op":"PUBLISH","rid":"r"#,
            r#"{"rid":"PUBLISH"}"#,
        ];
        for text in &corpus {
            decoded_eq(
                &decode_inbound_message(&limits, text),
                &reference_decode(&limits, text),
            );
        }
        let deep = format!("{}{}", "[".repeat(100), "]".repeat(100));
        decoded_eq(
            &decode_inbound_message(&limits, &deep),
            &reference_decode(&limits, &deep),
        );
    }

    #[test]
    fn command_parity_on_edge_publish_frames() {
        let limits = ProtocolLimits::default();
        let samples = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"emoji":"\u2764\ufe0f"}}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
        ];
        for text in &samples {
            let a = command_from_decoded(&decode_inbound_message(&limits, text));
            let b = command_from_decoded(&reference_decode(&limits, text));
            assert_eq!(a.as_ref().map(|_| "ok"), b.as_ref().map(|_| "ok"), "{text}");
            if let (Ok(ca), Ok(cb)) = (a, b) {
                assert_eq!(
                    serde_json::to_value(&ca).unwrap(),
                    serde_json::to_value(&cb).unwrap()
                );
            }
        }
    }

    fn command_from_decoded(
        decoded: &Result<Decoded, FrameError>,
    ) -> Result<volts_protocol::Command, FrameError> {
        match decoded {
            Ok(Decoded::Publish(p)) => {
                let expiration = p.expiration.clone().filter(|v| !v.is_null());
                let value = serde_json::json!({
                    "op": "PUBLISH",
                    "rid": p.rid,
                    "topic": p.topic,
                    "key": p.key,
                    "data": p.data,
                    "delete": p.delete,
                    "expectedVersion": p.expected_version,
                    "producerId": p.producer_id,
                    "producerSeq": p.producer_seq,
                    "expiration": expiration,
                });
                parse_command_owned(value)
            }
            Ok(Decoded::Value(v)) => parse_command_owned(v.clone()),
            Err(e) => Err(match e {
                FrameError::Utf8 => FrameError::Utf8,
                FrameError::Json => FrameError::Json,
                FrameError::TooLarge => FrameError::TooLarge,
                FrameError::MissingOp => FrameError::MissingOp,
                FrameError::UnsupportedOp => FrameError::UnsupportedOp,
            }),
        }
    }

    #[test]
    fn flat_parser_delete_publish_suffix_parity() {
        let limits = ProtocolLimits::default();
        let base = r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","delete":true}"#;
        let suffixes = [" ", "\n\t\r", "x", " {}", " 0", "\u{000c}"];
        for suffix in suffixes {
            let text = format!("{base}{suffix}");
            decoded_eq(
                &decode_inbound_message(&limits, &text),
                &reference_decode(&limits, &text),
            );
        }
        let leading_ff = format!("\u{000c}{base}");
        decoded_eq(
            &decode_inbound_message(&limits, &leading_ff),
            &reference_decode(&limits, &leading_ff),
        );
        let internal_ff = r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","delete":true}"#
            .replace("\"rid\"", "\u{000c}\"rid\"");
        decoded_eq(
            &decode_inbound_message(&limits, &internal_ff),
            &reference_decode(&limits, &internal_ff),
        );
    }

    #[test]
    fn flat_parser_empty_object_trailing_parity() {
        let limits = ProtocolLimits::default();
        let suffixes = [" ", "\n\t\r", "x", " {}", " 0", "\u{000c}"];
        for suffix in suffixes {
            let text = format!("{{}}{suffix}");
            decoded_eq(
                &decode_inbound_message(&limits, &text),
                &reference_decode(&limits, &text),
            );
        }
        let leading_ff = "\u{000c}{}".to_string();
        decoded_eq(
            &decode_inbound_message(&limits, &leading_ff),
            &reference_decode(&limits, &leading_ff),
        );
    }

    #[test]
    fn flat_parser_boundary_and_edge_parity() {
        let limits = ProtocolLimits::default();
        let cases = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","key":"dup"}"#,
            r#"{"op":"PUBLISH","rid":"r\"x","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","extra":1,"tail":false}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":1.2}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"nested":1}}"#,
        ];
        for text in cases {
            decoded_eq(
                &decode_inbound_message(&limits, text),
                &reference_decode(&limits, text),
            );
        }
        let mut tight = limits;
        tight.limits.max_frame_bytes = 48;
        let near_limit = format!(
            r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"{}"}}"#,
            "a".repeat(20)
        );
        decoded_eq(
            &decode_inbound_message(&tight, &near_limit),
            &reference_decode(&tight, &near_limit),
        );
        let deep = format!(
            "{}{}",
            "{".repeat(limits.limits.max_nesting + 1),
            "}".repeat(limits.limits.max_nesting + 1)
        );
        decoded_eq(
            &decode_inbound_message(&limits, &deep),
            &reference_decode(&limits, &deep),
        );
    }

    #[test]
    fn fuzzish_random_utf8_matches_reference() {
        let limits = ProtocolLimits::default();
        let mut x = 0x9e37_79b9_u64;
        for _ in 0..4_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let len = (x as usize % 8_000) + 1;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                x ^= x << 5;
                bytes.push((x >> 32) as u8);
            }
            if let Ok(text) = std::str::from_utf8(&bytes) {
                decoded_eq(
                    &decode_inbound_message(&limits, text),
                    &reference_decode(&limits, text),
                );
            }
        }
    }
}
