use serde::{Deserialize, Serialize};
use serde_json::Value;
use volts_types::{ErrorCode, VoltsError};

use crate::limits::ProtocolLimits;
use crate::scan::ingress_scan;

/// Typed fields used by the common command handlers. A session may handle
/// additional operations and inspect fields such as bookmarks or tokens
/// directly on the original JSON object before consuming it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Command {
    Hello {
        rid: String,
        versions: Vec<u32>,
        #[serde(default)]
        client: Option<String>,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    Ping {
        rid: String,
    },
    Close {
        rid: String,
        #[serde(default)]
        reason: Option<String>,
    },
    Publish {
        rid: String,
        topic: String,
        key: String,
        #[serde(default)]
        data: Option<Value>,
        #[serde(default)]
        delete: Option<bool>,
        #[serde(default, rename = "ifAbsent", skip_serializing_if = "Option::is_none")]
        if_absent: Option<bool>,
        #[serde(default, rename = "expectedVersion")]
        expected_version: Option<String>,
        /// Stable producer id for retry-safe publishing; sent with `producerSeq`.
        #[serde(
            default,
            rename = "producerId",
            skip_serializing_if = "Option::is_none"
        )]
        producer_id: Option<String>,
        /// Per-producer sequence of this logical write, unchanged on retries (number or
        /// decimal string).
        #[serde(
            default,
            rename = "producerSeq",
            deserialize_with = "seq_from_number_or_string",
            skip_serializing_if = "Option::is_none"
        )]
        producer_seq: Option<u64>,
        #[serde(default)]
        receipt: Option<String>,
    },
    Patch {
        rid: String,
        topic: String,
        key: String,
        #[serde(rename = "baseVersion")]
        base_version: String,
        #[serde(default)]
        ops: Vec<Value>,
        #[serde(default, rename = "expectedVersion")]
        expected_version: Option<String>,
    },
    Subscribe {
        rid: String,
        sid: String,
        topic: String,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        r#where: Option<String>,
        #[serde(default)]
        select: Option<Vec<String>>,
    },
    Unsubscribe {
        rid: String,
        sid: String,
        epoch: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireMessage {
    #[serde(flatten)]
    pub body: Value,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FrameError {
    #[error("invalid UTF-8")]
    Utf8,
    #[error("invalid JSON")]
    Json,
    #[error("frame too large")]
    TooLarge,
    #[error("missing op")]
    MissingOp,
    #[error("unsupported op")]
    UnsupportedOp,
}

/// Validate one complete JSON message up to the operation name. A valid
/// result can contain a session-specific operation outside [`Command`].
/// The frame budget applies to the original bytes, including whitespace.
pub fn decode_frame(limits: &ProtocolLimits, bytes: &[u8]) -> Result<Value, FrameError> {
    limits
        .check_frame_size(bytes.len())
        .map_err(|_| FrameError::TooLarge)?;
    let text = std::str::from_utf8(bytes).map_err(|_| FrameError::Utf8)?;
    check_text(limits, text)?;
    decode_value(text)
}

fn check_text(limits: &ProtocolLimits, text: &str) -> Result<(), FrameError> {
    limits
        .check_frame_size(text.len())
        .map_err(|_| FrameError::TooLarge)?;
    if ingress_scan(text).max_depth > limits.limits.max_nesting {
        return Err(FrameError::TooLarge);
    }
    Ok(())
}

fn decode_value(text: &str) -> Result<Value, FrameError> {
    let value: Value = serde_json::from_str(text).map_err(|_| FrameError::Json)?;
    if value.get("op").and_then(|v| v.as_str()).is_none() {
        return Err(FrameError::MissingOp);
    }
    Ok(value)
}

/// The fields of a `PUBLISH` frame, as [`Command::Publish`] reads them, plus its
/// `expiration`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PublishFrame {
    op: String,
    pub rid: String,
    pub topic: String,
    pub key: String,
    #[serde(default)]
    pub data: Option<Value>,
    #[serde(default)]
    pub delete: Option<bool>,
    #[serde(default, rename = "expectedVersion")]
    pub expected_version: Option<String>,
    #[serde(default, rename = "ifAbsent")]
    pub if_absent: Option<bool>,
    #[serde(default, rename = "producerId")]
    pub producer_id: Option<String>,
    #[serde(
        default,
        rename = "producerSeq",
        deserialize_with = "seq_from_number_or_string"
    )]
    pub producer_seq: Option<u64>,
    #[serde(default)]
    pub expiration: Option<Value>,
    /// Producer's requested receipt. Parsing this string provides no
    /// storage guarantee. The publish reply reports achieved progress.
    #[serde(default)]
    pub receipt: Option<String>,
}

/// A decoded text frame: a `PUBLISH` read straight into its fields, or any frame as JSON.
#[derive(Debug)]
pub enum Decoded {
    Publish(Box<PublishFrame>),
    Value(Value),
}

/// One ingress scan of a text frame, reusable for routing hints and decode.
pub struct ScannedText<'a> {
    text: &'a str,
    scan: crate::scan::IngressScan,
}

impl<'a> ScannedText<'a> {
    pub fn new(limits: &ProtocolLimits, text: &'a str) -> Result<Self, FrameError> {
        limits
            .check_frame_size(text.len())
            .map_err(|_| FrameError::TooLarge)?;
        let scan = ingress_scan(text);
        if scan.max_depth > limits.limits.max_nesting {
            return Err(FrameError::TooLarge);
        }
        Ok(Self { text, scan })
    }

    pub fn hint(&self) -> crate::scan::IngressScan {
        self.scan
    }

    pub fn decode(self) -> Result<Decoded, FrameError> {
        // The literal is only a cheap hint. A document can contain the word
        // PUBLISH in its data, and an escaped operation can miss this fast path.
        if self.scan.publish_literal {
            if let Ok(p) = serde_json::from_str::<PublishFrame>(self.text) {
                if p.op == "PUBLISH" {
                    return Ok(Decoded::Publish(Box::new(p)));
                }
            }
        }
        decode_value(self.text).map(Decoded::Value)
    }
}

/// [`decode_frame`] for text, reading a `PUBLISH` straight into a [`PublishFrame`] instead
/// of a `Value` tree that [`parse_command_owned`] then copies through serde's buffered
/// tagged-enum pass. A `PUBLISH` the typed read refuses (a missing or mistyped field, a
/// duplicate key) is decoded as JSON, so it is answered exactly as before.
pub fn decode_message(limits: &ProtocolLimits, text: &str) -> Result<Decoded, FrameError> {
    ScannedText::new(limits, text)?.decode()
}

pub fn encode_frame(value: &Value) -> Result<String, VoltsError> {
    serde_json::to_string(value).map_err(|e| VoltsError::Coded {
        code: ErrorCode::InvalidFrame,
        message: e.to_string(),
        retryable: false,
    })
}

/// Parse a borrowed frame by cloning its JSON tree. Unknown operations and
/// invalid field shapes both map to [`FrameError::UnsupportedOp`].
pub fn parse_command(value: &Value) -> Result<Command, FrameError> {
    serde_json::from_value(value.clone()).map_err(|_| FrameError::UnsupportedOp)
}

/// Parse `expectedVersion` the same on fast (`PublishFrame`) and generic (`Command`) paths.
pub fn parse_expected_version(raw: Option<&str>) -> Result<Option<u64>, &'static str> {
    match raw {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Err("expectedVersion must be a non-negative integer"),
        Some(s) => s
            .trim()
            .parse::<u64>()
            .map(Some)
            .map_err(|_| "expectedVersion must be a non-negative integer"),
    }
}

/// Parse `baseVersion` on `PATCH` the same way as conditional publish guards.
pub fn parse_base_version(raw: &str) -> Result<u64, &'static str> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("baseVersion must be a non-negative integer");
    }
    s.parse::<u64>()
        .map_err(|_| "baseVersion must be a non-negative integer")
}

/// Decimal strings preserve the full producer sequence for clients whose
/// native JSON numbers cannot represent every unsigned 64-bit value.
fn seq_from_number_or_string<'de, D>(d: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match Option::<Value>::deserialize(d)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_u64()
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("producerSeq must be a non-negative integer")),
        Some(Value::String(s)) => s
            .parse()
            .map(Some)
            .map_err(|_| serde::de::Error::custom("producerSeq must be a decimal integer")),
        Some(_) => Err(serde::de::Error::custom(
            "producerSeq must be a number or string",
        )),
    }
}

/// Consume a decoded frame, moving large data values into [`Command`].
/// Read session-specific fields that the enum omits before calling this.
pub fn parse_command_owned(value: Value) -> Result<Command, FrameError> {
    serde_json::from_value(value).map_err(|_| FrameError::UnsupportedOp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_carries_an_optional_producer_identity() {
        let parse = |v: Value| parse_command_owned(v).unwrap();
        let base = serde_json::json!({"op": "PUBLISH", "rid": "r", "topic": "t", "key": "k"});
        let Command::Publish {
            producer_id,
            producer_seq,
            ..
        } = parse(base.clone())
        else {
            panic!("publish");
        };
        assert_eq!((producer_id, producer_seq), (None, None));
        for seq in [serde_json::json!(7), serde_json::json!("7")] {
            let mut v = base.clone();
            v["producerId"] = serde_json::json!("p");
            v["producerSeq"] = seq;
            let Command::Publish {
                producer_id,
                producer_seq,
                ..
            } = parse(v)
            else {
                panic!("publish");
            };
            assert_eq!((producer_id.as_deref(), producer_seq), (Some("p"), Some(7)));
        }
        let mut bad = base;
        bad["producerSeq"] = serde_json::json!(-1);
        assert!(parse_command_owned(bad).is_err());
    }

    #[test]
    fn typed_publish_reads_what_the_command_reads() {
        let limits = ProtocolLimits::default();
        let typed = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"px":1.5,"n":[1,{"a":null}]}}"#,
            r#"{"rid":"r\"1","key":"k","op":"PUBLISH","topic":"","delete":true,"expectedVersion":"4"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":null,"producerId":"p","producerSeq":"9","expiration":2.5,"extra":[1]}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerId":"p","producerSeq":9,"expiration":null}"#,
        ];
        for text in typed {
            let Ok(Decoded::Publish(p)) = decode_message(&limits, text) else {
                panic!("typed read refused {text}");
            };
            let value = decode_frame(&limits, text.as_bytes()).unwrap();
            let expiration = value.get("expiration").cloned().filter(|v| !v.is_null());
            let Ok(Command::Publish {
                rid,
                topic,
                key,
                data,
                delete,
                expected_version,
                producer_id,
                producer_seq,
                receipt: _,
                if_absent: _,
            }) = parse_command_owned(value)
            else {
                panic!("command refused {text}");
            };
            assert_eq!(
                (rid, topic, key, data, delete, expected_version),
                (p.rid, p.topic, p.key, p.data, p.delete, p.expected_version),
                "{text}"
            );
            assert_eq!((producer_id, producer_seq), (p.producer_id, p.producer_seq));
            assert_eq!(expiration, p.expiration, "{text}");
        }
        let untyped = [
            r#"{"op":"PUBLISH","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","key":"k2"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
            r#"{"op":"SUBSCRIBE","rid":"PUBLISH","sid":"s","topic":"t","key":"k"}"#,
            r#"{"op":"PING","rid":"r","topic":"t","key":"k","data":"PUBLISH"}"#,
        ];
        for text in untyped {
            let Ok(Decoded::Value(v)) = decode_message(&limits, text) else {
                panic!("typed read accepted {text}");
            };
            assert_eq!(v, decode_frame(&limits, text.as_bytes()).unwrap());
        }
        assert_eq!(
            decode_message(&limits, r#"{"op":"PUBLISH","rid":"r""#).unwrap_err(),
            FrameError::Json
        );
        assert_eq!(
            decode_message(&limits, r#"{"rid":"PUBLISH"}"#).unwrap_err(),
            FrameError::MissingOp
        );
        let deep = format!("{}{}", "[".repeat(100), "]".repeat(100));
        assert_eq!(
            decode_message(&limits, &deep).unwrap_err(),
            decode_frame(&limits, deep.as_bytes()).unwrap_err()
        );
    }

    #[test]
    fn version_field_parsers_accept_omit_valid_and_reject_blank_or_malformed() {
        assert_eq!(parse_expected_version(None), Ok(None));
        assert_eq!(parse_expected_version(Some("42")), Ok(Some(42)));
        assert_eq!(parse_expected_version(Some(" 7 ")), Ok(Some(7)));
        for bad in ["", "   ", "not-a-number", "-1", "3.5"] {
            assert_eq!(
                parse_expected_version(Some(bad)),
                Err("expectedVersion must be a non-negative integer"),
                "{bad}"
            );
        }

        assert_eq!(parse_base_version("0"), Ok(0));
        assert_eq!(parse_base_version(" 15 "), Ok(15));
        for bad in ["", "   ", "x", "-2", "1.0"] {
            assert_eq!(
                parse_base_version(bad),
                Err("baseVersion must be a non-negative integer"),
                "{bad}"
            );
        }
    }

    #[test]
    fn rejects_oversized_before_parse() {
        let limits = ProtocolLimits::default();
        let huge = vec![b'a'; 2_000_000];
        assert_eq!(decode_frame(&limits, &huge), Err(FrameError::TooLarge));
    }

    fn command_eq_from_text(limits: &ProtocolLimits, text: &str) -> Result<Command, FrameError> {
        match decode_message(limits, text)? {
            Decoded::Publish(p) => {
                let expiration = p.expiration.clone().filter(|v| !v.is_null());
                let value = serde_json::json!({
                    "op": p.op,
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
            Decoded::Value(v) => parse_command_owned(v),
        }
    }

    #[test]
    fn publish_fast_path_matches_generic_on_malformed_and_edge_frames() {
        let limits = ProtocolLimits::default();
        let samples = [
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"emoji":"\u2764\ufe0f","nested":{"a":[1,{"b":null}]}}}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"oversized","extra":"\u6587"}"#,
            r#"{"op":"PUBLISH","topic":"t","key":"k"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":-1}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","key":"dup"}"#,
            r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"layers":[{"i":1},{"i":2}]}}"#,
            r#"{"op":"SUBSCRIBE","rid":"PUBLISH","sid":"s","topic":"t"}"#,
        ];
        for text in &samples {
            let typed = command_eq_from_text(&limits, text);
            let generic = decode_frame(&limits, text.as_bytes()).and_then(parse_command_owned);
            assert_eq!(
                typed.as_ref().map(|_| "ok"),
                generic.as_ref().map(|_| "ok"),
                "parity mismatch for {text}"
            );
            if let (Ok(a), Ok(b)) = (typed, generic) {
                assert_eq!(
                    serde_json::to_value(&a).unwrap(),
                    serde_json::to_value(&b).unwrap()
                );
            }
        }
    }
}
