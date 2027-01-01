use serde_json::{json, Value};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteIdentity {
    pub producer_id: String,
    pub producer_seq: u64,
    pub topic: String,
    pub key: String,
    pub body: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteClass {
    DurableSuccess { offset: u64, duplicate: bool },
    Insufficient { achieved: String },
    Rejected,
    ReceivedOnly,
    Unknown,
    Conflict,
    OutcomeUnknown,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WriterError {
    #[error("strict floor missing from WELCOME")]
    MissingFloor,
    #[error("endpoint floor {0} is weaker than DURABLE")]
    WeakFloor(String),
    #[error("write is not a durable success")]
    NotDurable,
}

pub fn handshake_strict(welcome: &Value) -> Result<(), WriterError> {
    let floor = welcome
        .pointer("/extensions/strict_receipt/floor")
        .and_then(Value::as_str);
    match floor {
        Some("DURABLE") => Ok(()),
        Some(other) => Err(WriterError::WeakFloor(other.to_string())),
        None => Err(WriterError::MissingFloor),
    }
}

pub fn classify_write(frame: &Value) -> WriteClass {
    match frame.get("op").and_then(Value::as_str) {
        Some("RECEIVED") => WriteClass::ReceivedOnly,
        Some("ERROR") => match frame.get("code").and_then(Value::as_str) {
            Some("SEQUENCE_CONFLICT") => WriteClass::Conflict,
            Some("OUTCOME_UNKNOWN") => WriteClass::OutcomeUnknown,
            _ => WriteClass::Unknown,
        },
        Some("ACK") => {
            let level = frame.get("level").and_then(Value::as_str).unwrap_or("");
            let achieved = frame
                .get("achieved")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if level == "REJECTED" || level == "UNCHANGED" {
                return WriteClass::Rejected;
            }
            if level != "APPLIED" {
                return WriteClass::Unknown;
            }
            if achieved != "DURABLE" {
                return WriteClass::Insufficient { achieved };
            }
            let offset = frame
                .get("offset")
                .and_then(Value::as_str)
                .and_then(|text| text.parse().ok())
                .unwrap_or(0);
            WriteClass::DurableSuccess {
                offset,
                duplicate: frame.get("duplicate") == Some(&Value::Bool(true)),
            }
        }
        _ => WriteClass::Unknown,
    }
}

pub fn durable_success(frame: &Value) -> Result<u64, WriterError> {
    match classify_write(frame) {
        WriteClass::DurableSuccess { offset, .. } => Ok(offset),
        _ => Err(WriterError::NotDurable),
    }
}

pub fn retry_frame(identity: &WriteIdentity, rid: &str) -> Value {
    json!({
        "op": "PUBLISH",
        "rid": rid,
        "topic": identity.topic,
        "key": identity.key,
        "data": identity.body,
        "producerId": identity.producer_id,
        "producerSeq": identity.producer_seq.to_string(),
        "receipt": "DURABLE"
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_echo_without_floor_is_rejected() {
        let welcome = json!({
            "op": "WELCOME",
            "capabilities": ["strict_receipt"]
        });
        assert_eq!(handshake_strict(&welcome), Err(WriterError::MissingFloor));
    }

    #[test]
    fn weaker_floor_refuses_writes() {
        let welcome = json!({
            "op": "WELCOME",
            "extensions": {"strict_receipt": {"version": 1, "floor": "WRITTEN"}}
        });
        assert_eq!(
            handshake_strict(&welcome),
            Err(WriterError::WeakFloor("WRITTEN".into()))
        );
    }

    #[test]
    fn durable_floor_is_accepted() {
        let welcome = json!({
            "op": "WELCOME",
            "extensions": {"strict_receipt": {"version": 1, "floor": "DURABLE"}}
        });
        handshake_strict(&welcome).unwrap();
    }

    #[test]
    fn echo_missing_achieved_rejected_and_received_are_not_durable() {
        assert!(durable_success(&json!({"op":"ACK","level":"APPLIED","offset":"1"})).is_err());
        assert!(matches!(
            classify_write(
                &json!({"op":"ACK","level":"APPLIED","offset":"1","achieved":"WRITTEN"})
            ),
            WriteClass::Insufficient { .. }
        ));
        assert_eq!(
            classify_write(&json!({"op":"ACK","level":"REJECTED","offset":"9"})),
            WriteClass::Rejected
        );
        assert_eq!(
            classify_write(&json!({"op":"RECEIVED","rid":"batch"})),
            WriteClass::ReceivedOnly
        );
        assert_eq!(
            durable_success(&json!({
                "op":"ACK","level":"APPLIED","offset":"4","achieved":"DURABLE"
            }))
            .unwrap(),
            4
        );
    }

    #[test]
    fn retry_keeps_producer_tuple_and_bytes() {
        let identity = WriteIdentity {
            producer_id: "connect-f03".into(),
            producer_seq: 7,
            topic: "orders.copy".into(),
            key: "o-1".into(),
            body: json!({"qty": 10}),
        };
        let first = retry_frame(&identity, "a");
        let second = retry_frame(&identity, "b");
        assert_eq!(first["producerId"], second["producerId"]);
        assert_eq!(first["producerSeq"], second["producerSeq"]);
        assert_eq!(first["data"], second["data"]);
        assert_ne!(first["rid"], second["rid"]);
    }

    #[test]
    fn conflict_and_unknown_halt_the_lane() {
        assert_eq!(
            classify_write(&json!({"op":"ERROR","code":"SEQUENCE_CONFLICT"})),
            WriteClass::Conflict
        );
        assert_eq!(
            classify_write(&json!({"op":"ERROR","code":"OUTCOME_UNKNOWN"})),
            WriteClass::OutcomeUnknown
        );
    }
}
