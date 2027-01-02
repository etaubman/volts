//! Checked WebSocket envelopes for explicitly negotiated broker codecs.
//!
//! The body is opaque here. Validate it with the descriptor bound to the
//! connection-local topic handle before admission. Never treat successful
//! structural parsing of a legacy frame as authorization for native data.
//! The layout and wire vectors live in `spec/sbe/v1`.

use crate::binary::{split_frame, walk_extensions, write_header};
use crate::{BinaryError, CommandCode, FrameHeader};

mod control;
pub use control::parse_control;

pub const SBE_SUBPROTOCOL: &str = "flux.sbe.v1";
pub const PROTOBUF_SUBPROTOCOL: &str = "flux.protobuf.v1";
const METADATA: u16 = 0x8051;
const MAX_EXTENSIONS: usize = 1024;
const MAX_NAME: usize = 256;
const PUBLISH_META: usize = 24;
const DELIVERY_META: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Floor {
    Applied = 0,
    Written = 1,
    Durable = 2,
}

impl Floor {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "APPLIED",
            Self::Written => "WRITTEN",
            Self::Durable => "DURABLE",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Change {
    Snapshot = 1,
    Upsert = 2,
    Delete = 3,
    FilterExit = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Publish<'a> {
    pub topic_handle: u32,
    /// Matches the decimal string `rid` in a receipt.
    pub correlation: u64,
    pub expected_version: Option<u64>,
    pub producer: Option<(&'a str, u64)>,
    pub floor: Floor,
    pub key: &'a str,
    /// Empty for a delete. The explicit mutation byte must agree.
    pub payload: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivery<'a> {
    pub topic_handle: u32,
    pub sub_handle: u32,
    pub offset: u64,
    pub version: u64,
    pub dseq: u64,
    pub epoch: u64,
    pub change: Change,
    pub key: &'a str,
    /// Empty for Delete and FilterExit.
    pub payload: &'a [u8],
}

fn check(valid: bool) -> Result<(), BinaryError> {
    valid.then_some(()).ok_or(BinaryError::InvalidLength)
}

fn valid_name(name: &str) -> bool {
    (1..=MAX_NAME).contains(&name.len()) && !name.chars().any(char::is_control)
}

fn text(bytes: &[u8]) -> Result<&str, BinaryError> {
    std::str::from_utf8(bytes).map_err(|_| BinaryError::InvalidLength)
}

/// Require one complete frame. The optional extension scan is bounded by
/// the entire block limit, including each four-byte tag and length pair.
fn envelope(
    bytes: &[u8],
    max_frame: usize,
    command: CommandCode,
) -> Result<(FrameHeader, &[u8], &[u8]), BinaryError> {
    check(bytes.len() <= max_frame)?;
    let parts = split_frame(bytes, max_frame)?;
    let h = parts.header;
    if h.command != command as u8 {
        return Err(BinaryError::UnknownCommand);
    }
    check(h.total_len as usize == bytes.len() && h.flags == 0 && h.ingest_ns == 0)?;
    check(parts.extensions.len() <= MAX_EXTENSIONS)?;
    let mut meta = None;
    walk_extensions(parts.extensions, |ty, value| {
        if ty == METADATA {
            if meta.replace(value).is_some() {
                return Err(BinaryError::DuplicateExtension);
            }
        } else if ty & 0x8000 != 0 {
            return Err(BinaryError::RequiredExtension);
        }
        Ok(())
    })?;
    let meta = meta.ok_or(BinaryError::RequiredExtension)?;
    if meta.first() != Some(&1) {
        return Err(BinaryError::UnsupportedVersion);
    }
    Ok((h, meta, parts.payload))
}

/// Parse a single publication or deletion from an authenticated client.
pub fn decode_publish(bytes: &[u8], max_frame: usize) -> Result<Publish<'_>, BinaryError> {
    let (h, meta, payload) = envelope(bytes, max_frame, CommandCode::Publish)?;
    check(h.sub_handle == 0 && h.source_offset == 0)?;
    let (fixed, names) = meta
        .split_first_chunk::<PUBLISH_META>()
        .ok_or(BinaryError::TooShort)?;
    check(fixed[1] == u8::from(payload.is_empty()))?;
    let floor = match fixed[2] {
        0 => Floor::Applied,
        1 => Floor::Written,
        2 => Floor::Durable,
        _ => return Err(BinaryError::InvalidLength),
    };
    let version = u64::from_be_bytes(fixed[8..16].try_into().unwrap());
    let expected_version = match fixed[3] {
        0 if version == 0 => None,
        1 => Some(version),
        _ => return Err(BinaryError::InvalidLength),
    };
    let key_len = u16::from_be_bytes([fixed[4], fixed[5]]) as usize;
    let id_len = u16::from_be_bytes([fixed[6], fixed[7]]) as usize;
    check(key_len + id_len == names.len())?;
    let (key, id) = names.split_at(key_len);
    let seq = u64::from_be_bytes(fixed[16..24].try_into().unwrap());
    let producer = if id.is_empty() {
        check(seq == 0)?;
        None
    } else {
        Some((text(id)?, seq))
    };
    let row = Publish {
        topic_handle: h.topic_handle,
        correlation: h.correlation,
        expected_version,
        producer,
        floor,
        key: text(key)?,
        payload,
    };
    row.validate()?;
    Ok(row)
}

/// Parse one row or removal from the server. Match both handles and epoch
/// to the local binding and validate the sequence before applying it.
pub fn decode_delivery(bytes: &[u8], max_frame: usize) -> Result<Delivery<'_>, BinaryError> {
    let (h, meta, payload) = envelope(bytes, max_frame, CommandCode::Rows)?;
    let (fixed, key) = meta
        .split_first_chunk::<DELIVERY_META>()
        .ok_or(BinaryError::TooShort)?;
    check(u16::from_be_bytes([fixed[2], fixed[3]]) as usize == key.len())?;
    let change = match fixed[1] {
        1 => Change::Snapshot,
        2 => Change::Upsert,
        3 => Change::Delete,
        4 => Change::FilterExit,
        _ => return Err(BinaryError::InvalidLength),
    };
    let row = Delivery {
        topic_handle: h.topic_handle,
        sub_handle: h.sub_handle,
        offset: h.source_offset,
        dseq: h.correlation,
        version: u64::from_be_bytes(fixed[4..12].try_into().unwrap()),
        epoch: u64::from_be_bytes(fixed[12..20].try_into().unwrap()),
        change,
        key: text(key)?,
        payload,
    };
    row.validate()?;
    Ok(row)
}

impl Publish<'_> {
    pub(crate) fn validate(&self) -> Result<(), BinaryError> {
        check(self.topic_handle != 0 && self.correlation != 0 && valid_name(self.key))?;
        if let Some((id, seq)) = self.producer {
            check(valid_name(id) && seq != 0)?;
        }
        Ok(())
    }

    pub fn encode(&self, max_frame: usize) -> Result<Vec<u8>, BinaryError> {
        let mut bytes = Vec::new();
        self.encode_into(&mut bytes, max_frame)?;
        Ok(bytes)
    }

    /// Replace a caller-owned buffer. Bounds are checked before reserving.
    pub fn encode_into(&self, out: &mut Vec<u8>, max_frame: usize) -> Result<(), BinaryError> {
        self.validate()?;
        let (id, seq) = self.producer.unwrap_or(("", 0));
        let len = PUBLISH_META + self.key.len() + id.len();
        write_header(
            out,
            max_frame,
            CommandCode::Publish,
            0,
            self.topic_handle,
            0,
            0,
            0,
            self.correlation,
            4 + len,
            self.payload.len(),
        )?;
        out.extend_from_slice(&METADATA.to_be_bytes());
        out.extend_from_slice(&(len as u16).to_be_bytes());
        out.extend_from_slice(&[
            1,
            u8::from(self.payload.is_empty()),
            self.floor as u8,
            u8::from(self.expected_version.is_some()),
        ]);
        out.extend_from_slice(&(self.key.len() as u16).to_be_bytes());
        out.extend_from_slice(&(id.len() as u16).to_be_bytes());
        out.extend_from_slice(&self.expected_version.unwrap_or(0).to_be_bytes());
        out.extend_from_slice(&seq.to_be_bytes());
        out.extend_from_slice(self.key.as_bytes());
        out.extend_from_slice(id.as_bytes());
        out.extend_from_slice(self.payload);
        Ok(())
    }
}

impl Delivery<'_> {
    pub(crate) fn validate(&self) -> Result<(), BinaryError> {
        check(
            self.topic_handle != 0
                && self.sub_handle != 0
                && self.offset != 0
                && self.dseq != 0
                && self.version != 0
                && self.epoch != 0
                && valid_name(self.key),
        )?;
        check(matches!(self.change, Change::Delete | Change::FilterExit) == self.payload.is_empty())
    }

    pub fn encode(&self, max_frame: usize) -> Result<Vec<u8>, BinaryError> {
        let mut bytes = Vec::new();
        self.encode_into(&mut bytes, max_frame)?;
        Ok(bytes)
    }

    /// Replace a caller-owned buffer. Bounds are checked before reserving.
    pub fn encode_into(&self, out: &mut Vec<u8>, max_frame: usize) -> Result<(), BinaryError> {
        self.validate()?;
        let len = DELIVERY_META + self.key.len();
        write_header(
            out,
            max_frame,
            CommandCode::Rows,
            0,
            self.topic_handle,
            self.sub_handle,
            self.offset,
            0,
            self.dseq,
            4 + len,
            self.payload.len(),
        )?;
        out.extend_from_slice(&METADATA.to_be_bytes());
        out.extend_from_slice(&(len as u16).to_be_bytes());
        out.extend_from_slice(&[1, self.change as u8]);
        out.extend_from_slice(&(self.key.len() as u16).to_be_bytes());
        out.extend_from_slice(&self.version.to_be_bytes());
        out.extend_from_slice(&self.epoch.to_be_bytes());
        out.extend_from_slice(self.key.as_bytes());
        out.extend_from_slice(self.payload);
        Ok(())
    }
}
