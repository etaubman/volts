//! R2 on-disk format (little-endian, CRC32C). See `spec/v1/storage-r2.json`.

use serde::{Deserialize, Serialize};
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

pub fn wrap_record(payload: &[u8]) -> Vec<u8> {
    let crc = crc32c(payload);
    let mut out = Vec::with_capacity(4 + payload.len() + 4);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JournalEntry {
    pub offset: u64,
    pub ingest_ns: u64,
    pub event_ns: u64,
    pub producer_id: String,
    pub producer_seq: u64,
    pub request_digest: String,
    pub mutation: StateMutation,
    pub outcome: JournalOutcome,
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
    };
    let payload = serde_json::to_vec(&entry).unwrap();
    wrap_record(&payload)
}
