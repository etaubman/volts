//! The fixed SBE profile from the VOLTS Performance 05–15 reference kit.
//!
//! Scope this module to an explicit `volts.sbe.v1` selection. Its required
//! extension, receipt codes and delivery trailer differ from `flux.sbe.v1`.
//! Business validation and authorization belong to the bound topic.

use crate::binary::{split_frame, walk_extensions, write_header};
use crate::native::{Change, Delivery, Floor, Publish};
use crate::{BinaryError, CommandCode, FrameHeader};

pub const SUBPROTOCOL: &str = "volts.sbe.v1";
pub const CAPABILITY: &str = "sbe_fixed_v1";
const METADATA: u16 = 0x8001;
const MAX_EXTENSIONS: usize = 4096;
const MAX_TLVS: usize = 16;
const MAX_PRODUCER: usize = 128;
const PREFIX: usize = 6;
const TRAILER: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivered<'a> {
    pub row: Delivery<'a>,
    /// Zero denotes an absent predecessor.
    pub previous_version: u64,
    /// Zero denotes an unavailable authoritative timestamp.
    pub ingest_ns: u64,
}

fn check(ok: bool) -> Result<(), BinaryError> {
    ok.then_some(()).ok_or(BinaryError::InvalidLength)
}

struct Envelope<'a> {
    header: FrameHeader,
    kind: u8,
    floor: u8,
    reason: u8,
    options: u8,
    key: &'a str,
    trailer: &'a [u8],
    body: &'a [u8],
}

fn name(bytes: &[u8]) -> Result<&str, BinaryError> {
    std::str::from_utf8(bytes).map_err(|_| BinaryError::InvalidLength)
}

fn envelope(bytes: &[u8], max: usize, command: CommandCode) -> Result<Envelope<'_>, BinaryError> {
    check(bytes.len() <= max)?;
    let parts = split_frame(bytes, max)?;
    let h = parts.header;
    if h.command != command as u8 {
        return Err(BinaryError::UnknownCommand);
    }
    check(h.total_len as usize == bytes.len() && h.flags == 0)?;
    check(parts.extensions.len() <= MAX_EXTENSIONS)?;
    let mut meta = None;
    let mut count = 0;
    walk_extensions(parts.extensions, |tag, field| {
        count += 1;
        check(count <= MAX_TLVS)?;
        if tag == METADATA {
            if meta.replace(field).is_some() {
                return Err(BinaryError::DuplicateExtension);
            }
        } else if tag & 0x8000 != 0 {
            return Err(BinaryError::RequiredExtension);
        }
        Ok(())
    })?;
    let (prefix, tail) = meta
        .ok_or(BinaryError::RequiredExtension)?
        .split_first_chunk::<PREFIX>()
        .ok_or(BinaryError::TooShort)?;
    let len = u16::from_be_bytes([prefix[4], prefix[5]]) as usize;
    let (key, trailer) = tail.split_at_checked(len).ok_or(BinaryError::TooShort)?;
    Ok(Envelope {
        header: h,
        kind: prefix[0],
        floor: prefix[1],
        reason: prefix[2],
        options: prefix[3],
        key: name(key)?,
        trailer,
        body: parts.payload,
    })
}

/// Decode exactly one client frame. Before admission validate the SBE body
/// against its bound template and check that its business key equals `key`.
pub fn decode_publish(bytes: &[u8], max: usize) -> Result<Publish<'_>, BinaryError> {
    let env = envelope(bytes, max, CommandCode::Publish)?;
    let h = env.header;
    check(h.sub_handle == 0 && h.source_offset == 0 && h.ingest_ns == 0)?;
    check(env.kind == if env.body.is_empty() { 2 } else { 1 })?;
    check(env.reason == 0 && env.options & !3 == 0)?;
    let floor = match env.floor {
        0 => Floor::Applied,
        1 => Floor::Durable,
        _ => return Err(BinaryError::InvalidLength),
    };
    let mut rest = env.trailer;
    let expected_version = if env.options & 1 != 0 {
        let (guard, tail) = rest.split_first_chunk::<8>().ok_or(BinaryError::TooShort)?;
        rest = tail;
        Some(u64::from_be_bytes(*guard))
    } else {
        None
    };
    let producer = if env.options & 2 != 0 {
        let (len, tail) = rest.split_first_chunk::<2>().ok_or(BinaryError::TooShort)?;
        let n = u16::from_be_bytes(*len) as usize;
        check((1..=MAX_PRODUCER).contains(&n))?;
        let (id, tail) = tail.split_at_checked(n).ok_or(BinaryError::TooShort)?;
        let (seq, tail) = tail.split_first_chunk::<8>().ok_or(BinaryError::TooShort)?;
        rest = tail;
        Some((name(id)?, u64::from_be_bytes(*seq)))
    } else {
        None
    };
    check(rest.is_empty())?;
    let publish = Publish {
        topic_handle: h.topic_handle,
        correlation: h.correlation,
        expected_version,
        producer,
        floor,
        key: env.key,
        payload: env.body,
    };
    publish.validate()?;
    Ok(publish)
}

/// Decode exactly one server frame. A caller must still match the binding,
/// epoch and expected delivery sequence before applying the row.
pub fn decode_delivery(bytes: &[u8], max: usize) -> Result<Delivered<'_>, BinaryError> {
    let env = envelope(bytes, max, CommandCode::Rows)?;
    let h = env.header;
    check(h.correlation == 0 && env.options == 0 && env.floor == 0)?;
    let change = match (env.kind, env.reason) {
        (3, 0) => Change::Snapshot,
        (4, 0) => Change::Upsert,
        (5, 1) => Change::Delete,
        (5, 2) => Change::FilterExit,
        _ => return Err(BinaryError::InvalidLength),
    };
    check(env.trailer.len() == TRAILER)?;
    let epoch = u32::from_be_bytes(env.trailer[..4].try_into().unwrap());
    let dseq = u64::from_be_bytes(env.trailer[4..12].try_into().unwrap());
    let previous_version = u64::from_be_bytes(env.trailer[12..].try_into().unwrap());
    check(previous_version < h.source_offset)?;
    let row = Delivery {
        topic_handle: h.topic_handle,
        sub_handle: h.sub_handle,
        offset: h.source_offset,
        version: h.source_offset,
        epoch: epoch.into(),
        dseq,
        change,
        key: env.key,
        payload: env.body,
    };
    row.validate()?;
    Ok(Delivered {
        row,
        previous_version,
        ingest_ns: h.ingest_ns,
    })
}

fn prefix(out: &mut Vec<u8>, len: usize, fields: [u8; 4], key: &str) {
    out.extend_from_slice(&METADATA.to_be_bytes());
    out.extend_from_slice(&(len as u16).to_be_bytes());
    out.extend_from_slice(&fields);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(key.as_bytes());
}

pub fn encode_publish(p: &Publish<'_>, max: usize) -> Result<Vec<u8>, BinaryError> {
    let mut out = Vec::new();
    encode_publish_into(&mut out, p, max)?;
    Ok(out)
}

/// Replace the destination after validating the complete length.
pub fn encode_publish_into(
    out: &mut Vec<u8>,
    p: &Publish<'_>,
    max: usize,
) -> Result<(), BinaryError> {
    p.validate()?;
    let floor = match p.floor {
        Floor::Applied => 0,
        Floor::Durable => 1,
        Floor::Written => return Err(BinaryError::InvalidLength),
    };
    let mut len = PREFIX + p.key.len();
    let mut options = 0;
    if p.expected_version.is_some() {
        len += 8;
        options |= 1;
    }
    if let Some((id, _)) = p.producer {
        check(id.len() <= MAX_PRODUCER)?;
        len += 2 + id.len() + 8;
        options |= 2;
    }
    write_header(
        out,
        max,
        CommandCode::Publish,
        0,
        p.topic_handle,
        0,
        0,
        0,
        p.correlation,
        4 + len,
        p.payload.len(),
    )?;
    let kind = if p.payload.is_empty() { 2 } else { 1 };
    prefix(out, len, [kind, floor, 0, options], p.key);
    if let Some(guard) = p.expected_version {
        out.extend_from_slice(&guard.to_be_bytes());
    }
    if let Some((id, seq)) = p.producer {
        out.extend_from_slice(&(id.len() as u16).to_be_bytes());
        out.extend_from_slice(id.as_bytes());
        out.extend_from_slice(&seq.to_be_bytes());
    }
    out.extend_from_slice(p.payload);
    Ok(())
}

/// The caller must supply the actual previous version from owner history.
/// Offset subtraction cannot recover that value for interleaved keys.
pub fn encode_delivery(
    row: &Delivery<'_>,
    previous_version: u64,
    ingest_ns: u64,
    max: usize,
) -> Result<Vec<u8>, BinaryError> {
    let mut out = Vec::new();
    encode_delivery_into(&mut out, row, previous_version, ingest_ns, max)?;
    Ok(out)
}

pub fn encode_delivery_into(
    out: &mut Vec<u8>,
    row: &Delivery<'_>,
    previous_version: u64,
    ingest_ns: u64,
    max: usize,
) -> Result<(), BinaryError> {
    row.validate()?;
    check(row.offset == row.version && previous_version < row.version)?;
    let epoch = u32::try_from(row.epoch).map_err(|_| BinaryError::Overflow)?;
    let (kind, reason) = match row.change {
        Change::Snapshot => (3, 0),
        Change::Upsert => (4, 0),
        Change::Delete => (5, 1),
        Change::FilterExit => (5, 2),
    };
    let len = PREFIX + row.key.len() + TRAILER;
    write_header(
        out,
        max,
        CommandCode::Rows,
        0,
        row.topic_handle,
        row.sub_handle,
        row.offset,
        ingest_ns,
        0,
        4 + len,
        row.payload.len(),
    )?;
    prefix(out, len, [kind, 0, reason, 0], row.key);
    out.extend_from_slice(&epoch.to_be_bytes());
    out.extend_from_slice(&row.dseq.to_be_bytes());
    out.extend_from_slice(&previous_version.to_be_bytes());
    out.extend_from_slice(row.payload);
    Ok(())
}
