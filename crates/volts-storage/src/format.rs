//! R2 on-disk format (little-endian, CRC32C). See `spec/v1/storage-r2.json`.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use volts_model::{OrderRow, StateMutation};

pub const MAGIC_SEGMENT: [u8; 4] = *b"VLOG";
pub const MAGIC_SNAPSHOT: [u8; 4] = *b"VSNP";
pub const FORMAT_VERSION: u32 = 1;
/// Previous on-disk format generation still accepted for upgrade (F11).
pub const FORMAT_VERSION_PREVIOUS: u32 = 1;

pub const DEFAULT_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;
pub const DEFAULT_SEEK_EVERY: u32 = 1024;
pub const DEFAULT_GROUP_COMMIT_BYTES: u64 = 1024 * 1024;

pub fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// Frame one payload with a little-endian 32-bit byte count and CRC32C.
/// The checksum covers only the payload. The caller must keep the payload
/// length within the range of the length field.
pub fn wrap_record(payload: &[u8]) -> Vec<u8> {
    let crc = crc32c(payload);
    let mut out = Vec::with_capacity(4 + payload.len() + 4);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// Borrow the first complete, checksummed payload. Trailing bytes may
/// belong to the next record. Advance by the payload length plus eight
/// bytes for the length and checksum fields.
pub fn unwrap_record(frame: &[u8]) -> Result<&[u8], FormatError> {
    if frame.len() < 8 {
        return Err(FormatError::Truncated);
    }
    let len = u32::from_le_bytes(frame[0..4].try_into().unwrap()) as usize;
    if frame.len() < 4 + len + 4 {
        return Err(FormatError::Truncated);
    }
    let payload = &frame[4..4 + len];
    let got = u32::from_le_bytes(frame[4 + len..4 + len + 4].try_into().unwrap());
    if crc32c(payload) != got {
        return Err(FormatError::Checksum);
    }
    Ok(payload)
}

#[derive(Debug, thiserror::Error)]
pub enum FormatError {
    #[error("truncated record")]
    Truncated,
    #[error("checksum mismatch")]
    Checksum,
    #[error("invalid magic")]
    Magic,
    #[error("unsupported format version")]
    Version,
    #[error("{0}")]
    Other(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentHeader {
    pub magic: [u8; 4],
    pub format_version: u32,
    pub generation: [u8; 16],
    pub partition: u32,
    pub first_offset: u64,
    pub created_ns: u64,
    pub header_crc: u32,
}

impl SegmentHeader {
    /// Produce the 48-byte header. Compute the CRC with the final four
    /// bytes zeroed, regardless of the value held in `header_crc`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.magic);
        body.extend_from_slice(&self.format_version.to_le_bytes());
        body.extend_from_slice(&self.generation);
        body.extend_from_slice(&self.partition.to_le_bytes());
        body.extend_from_slice(&self.first_offset.to_le_bytes());
        body.extend_from_slice(&self.created_ns.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        let crc = crc32c(&body);
        let mut out = body;
        let n = out.len();
        out[n - 4..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Verify the first 48 bytes, including the header checksum. Compare
    /// the returned generation and partition with the expected identity
    /// when deciding whether this segment belongs to a particular history.
    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        if buf.len() < 44 {
            return Err(FormatError::Truncated);
        }
        let magic: [u8; 4] = buf[0..4].try_into().unwrap();
        if magic != MAGIC_SEGMENT {
            return Err(FormatError::Magic);
        }
        let format_version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if format_version != FORMAT_VERSION {
            return Err(FormatError::Version);
        }
        let generation: [u8; 16] = buf[8..24].try_into().unwrap();
        let partition = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let first_offset = u64::from_le_bytes(buf[28..36].try_into().unwrap());
        let created_ns = u64::from_le_bytes(buf[36..44].try_into().unwrap());
        if buf.len() < 48 {
            return Err(FormatError::Truncated);
        }
        let header_crc = u32::from_le_bytes(buf[44..48].try_into().unwrap());
        let mut check = buf[..48].to_vec();
        check[44..48].copy_from_slice(&0u32.to_le_bytes());
        if crc32c(&check) != header_crc {
            return Err(FormatError::Checksum);
        }
        Ok(Self {
            magic,
            format_version,
            generation,
            partition,
            first_offset,
            created_ns,
            header_crc,
        })
    }
}

/// One journaled decision. Recovery applies only [`JournalOutcome::Applied`].
///
/// Keep `offset` and `ingest_ns` first in the compact JSON representation.
/// Range scans and time lookups can then inspect the prefix without parsing
/// the document. Mirror changes in [`EntryHead`] and [`JournalEntryRaw`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JournalEntry {
    pub offset: u64,
    pub ingest_ns: u64,
    pub event_ns: u64,
    pub producer_id: String,
    pub producer_seq: u64,
    pub request_digest: String,
    pub mutation: StateMutation,
    pub outcome: JournalOutcome,
    /// Full message document as delivered to subscribers, or for a removal the document
    /// it removed (absent in pre-payload journals).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    /// The key's version before this entry (`0` when absent; missing in older journals).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_version: Option<u64>,
    /// Wall-clock SOW expiration deadline (Unix ns) set by this write, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expire_at_ns: Option<u64>,
}

/// [`JournalEntry`] decoded with its payload left as the journaled JSON text, for readers
/// that only keep the text.
#[derive(Deserialize)]
pub struct JournalEntryRaw<'a> {
    offset: u64,
    ingest_ns: u64,
    event_ns: u64,
    producer_id: String,
    producer_seq: u64,
    request_digest: String,
    mutation: StateMutation,
    outcome: JournalOutcome,
    #[serde(default, borrow)]
    payload: Option<&'a RawValue>,
    #[serde(default)]
    prev_version: Option<u64>,
    #[serde(default)]
    expire_at_ns: Option<u64>,
}

impl<'a> JournalEntryRaw<'a> {
    /// The entry without its payload, and the payload text (`None` when absent or null).
    pub fn split(self) -> (JournalEntry, Option<&'a str>) {
        let entry = JournalEntry {
            offset: self.offset,
            ingest_ns: self.ingest_ns,
            event_ns: self.event_ns,
            producer_id: self.producer_id,
            producer_seq: self.producer_seq,
            request_digest: self.request_digest,
            mutation: self.mutation,
            outcome: self.outcome,
            payload: None,
            prev_version: self.prev_version,
            expire_at_ns: self.expire_at_ns,
        };
        (entry, self.payload.map(|p| p.get()))
    }
}

/// Compact JSON text this process encoded or has already parsed, which the journal copies
/// into a record without checking it again.
#[derive(Debug, Clone)]
pub struct EncodedJson(Arc<str>);

impl EncodedJson {
    /// Take text from outside, refusing it unless it is one JSON value.
    pub fn parse(text: Arc<str>) -> serde_json::Result<Self> {
        serde_json::from_str::<&RawValue>(&text)?;
        Ok(Self(text))
    }

    pub fn encode(value: &impl Serialize) -> serde_json::Result<Self> {
        Ok(Self(serde_json::to_string(value)?.into()))
    }

    /// Text the caller serialized or parsed itself. Anything else corrupts the record it
    /// ends up in.
    pub fn already_checked(text: Arc<str>) -> Self {
        debug_assert!(
            serde_json::from_str::<&RawValue>(&text).is_ok(),
            "not JSON: {text}"
        );
        Self(text)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Borrowed form of [`JournalEntry`] that encodes to the same bytes, with the payload
/// already encoded as compact JSON (the document the broker serialized for fanout), so the
/// hot path journals an entry without cloning or re-encoding its document.
pub struct JournalEntryRef<'a> {
    pub head: EntryHead<'a>,
    pub payload: Option<&'a EncodedJson>,
    pub prev_version: Option<u64>,
    pub expire_at_ns: Option<u64>,
}

/// The fields every entry has, in journal order.
#[derive(Serialize)]
pub struct EntryHead<'a> {
    pub offset: u64,
    pub ingest_ns: u64,
    pub event_ns: u64,
    pub producer_id: &'a str,
    pub producer_seq: u64,
    pub request_digest: &'a str,
    pub mutation: &'a StateMutation,
    pub outcome: &'a JournalOutcome,
}

impl JournalEntryRef<'_> {
    /// Append one JSON object to an existing record buffer. On failure the
    /// caller must discard any bytes written since the start of this entry.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> serde_json::Result<()> {
        serde_json::to_writer(&mut *out, &self.head)?;
        // EntryHead always encodes as a nonempty object. Reopen it at the
        // final brace so an already checked document can be copied verbatim.
        out.pop();
        if let Some(doc) = self.payload {
            out.extend_from_slice(b",\"payload\":");
            out.extend_from_slice(doc.as_str().as_bytes());
        }
        for (name, n) in [
            (",\"prev_version\":", self.prev_version),
            (",\"expire_at_ns\":", self.expire_at_ns),
        ] {
            if let Some(n) = n {
                out.extend_from_slice(name.as_bytes());
                serde_json::to_writer(&mut *out, &n)?;
            }
        }
        out.push(b'}');
        Ok(())
    }
}

/// Optional per-entry data journaled alongside a mutation.
#[derive(Debug, Clone, Default)]
pub struct EntryExtras {
    pub payload: Option<serde_json::Value>,
    /// The payload already serialized as compact JSON, checked before it is journaled;
    /// used instead of `payload` when set.
    pub payload_json: Option<Arc<str>>,
    /// The payload in a form that needs no check; used instead of both when set.
    pub encoded: Option<EncodedJson>,
    pub prev_version: Option<u64>,
    pub expire_at_ns: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JournalOutcome {
    Applied { row: Option<OrderRow> },
    NoOp,
    Rejected { code: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub format_version: u32,
    pub active_generation: String,
    pub partition: u32,
    pub committed_offset: u64,
    pub retention_floor: u64,
    pub checkpoint_path: Option<String>,
    pub checkpoint_offset: u64,
    pub segments: Vec<SegmentRef>,
    pub state_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentRef {
    pub path: String,
    pub first_offset: u64,
    pub last_offset: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotFooter {
    pub cut_offset: u64,
    pub row_count: u64,
    pub digest: String,
    /// CRC32C of the on-disk JSON body bytes. Zero in older snapshots (not verified).
    #[serde(default)]
    pub body_crc: u32,
    pub footer_crc: u32,
}

/// Golden vector for format conformance (issue #18).
pub fn golden_segment_header_bytes() -> Vec<u8> {
    let gen = [0x11u8; 16];
    let hdr = SegmentHeader {
        magic: MAGIC_SEGMENT,
        format_version: FORMAT_VERSION,
        generation: gen,
        partition: 0,
        first_offset: 1,
        created_ns: 1_700_000_000_000_000_000,
        header_crc: 0,
    };
    hdr.encode()
}

pub fn supports_upgrade(from_version: u32, to_version: u32) -> bool {
    from_version == FORMAT_VERSION_PREVIOUS
        && to_version == FORMAT_VERSION
        && from_version <= to_version
}

pub fn downgrade_allowed(from_version: u32, to_version: u32) -> Result<(), FormatError> {
    if to_version < from_version {
        return Err(FormatError::Version);
    }
    Ok(())
}

pub fn golden_wrapped_empty_entry() -> Vec<u8> {
    let entry = JournalEntry {
        offset: 1,
        ingest_ns: 100,
        event_ns: 99,
        producer_id: "p-golden".into(),
        producer_seq: 1,
        request_digest: "d0".into(),
        mutation: StateMutation::Replace(OrderRow {
            key: "K0".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(0),
        }),
        outcome: JournalOutcome::Applied { row: None },
        payload: None,
        prev_version: None,
        expire_at_ns: None,
    };
    let payload = serde_json::to_vec(&entry).unwrap();
    wrap_record(&payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_entry_encodes_to_the_owned_entry_bytes() {
        let doc = serde_json::json!({"orderId": "K0", "px": 1.25, "tags": ["a", "b"]});
        let encoded = EncodedJson::encode(&doc).unwrap();
        for (payload, prev_version, expire_at_ns) in [
            (Some(doc), Some(4), Some(5)),
            (None, Some(4), None),
            (None, None, Some(5)),
            (None, None, None),
        ] {
            let owned = JournalEntry {
                offset: 9,
                ingest_ns: 1,
                event_ns: 2,
                producer_id: "broker".into(),
                producer_seq: 3,
                request_digest: String::new(),
                mutation: StateMutation::Delete { key: "K0".into() },
                outcome: JournalOutcome::Applied { row: None },
                payload,
                prev_version,
                expire_at_ns,
            };
            let borrowed = JournalEntryRef {
                head: EntryHead {
                    offset: 9,
                    ingest_ns: 1,
                    event_ns: 2,
                    producer_id: "broker",
                    producer_seq: 3,
                    request_digest: "",
                    mutation: &owned.mutation,
                    outcome: &owned.outcome,
                },
                payload: owned.payload.is_some().then_some(&encoded),
                prev_version,
                expire_at_ns,
            };
            let mut bytes = b"before".to_vec();
            borrowed.encode_into(&mut bytes).unwrap();
            assert_eq!(bytes[6..], serde_json::to_vec(&owned).unwrap());
            let back: JournalEntry = serde_json::from_slice(&bytes[6..]).unwrap();
            assert_eq!(back, owned);
        }
    }

    #[test]
    fn text_from_outside_must_be_one_json_value() {
        for bad in ["", "{", "{} {}", "{\"a\":1}}", "nul"] {
            assert!(EncodedJson::parse(bad.into()).is_err(), "{bad}");
        }
        let text = "{\"a\":[1,null]}";
        assert_eq!(EncodedJson::parse(text.into()).unwrap().as_str(), text);
    }
}
