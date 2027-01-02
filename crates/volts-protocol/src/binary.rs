//! `flux.bin.v1` length-prefixed framing (40-byte header, network order).

pub const BINARY_SUBPROTOCOL: &str = "flux.bin.v1";
/// Fixed header size in bytes. An additional four-byte extension length is mandatory.
pub const HEADER_LEN: usize = 40;
pub const MAJOR_VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandCode {
    Hello = 1,
    Welcome = 2,
    Publish = 10,
    Ack = 11,
    Rows = 20,
    Error = 127,
}

impl CommandCode {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Hello),
            2 => Some(Self::Welcome),
            10 => Some(Self::Publish),
            11 => Some(Self::Ack),
            20 => Some(Self::Rows),
            127 => Some(Self::Error),
            _ => None,
        }
    }
}

/// Fields decoded from the first 40 bytes in network byte order. Keep
/// `source_offset`, `ingest_ns` and `correlation` as full-width integers
/// across language bindings, even when the payload uses JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameHeader {
    pub total_len: u32,
    pub major: u8,
    pub command: u8,
    pub flags: u16,
    pub topic_handle: u32,
    pub sub_handle: u32,
    pub source_offset: u64,
    pub ingest_ns: u64,
    pub correlation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedFrame {
    pub header: FrameHeader,
    pub extensions: Vec<ExtensionField>,
    pub payload: Vec<u8>,
}

/// One extension encoded as a 16-bit type, 16-bit byte length and value.
/// The encoder permits only one field with the high type bit set in a
/// frame. The decoder preserves the raw type for the consuming layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionField {
    pub ty: u16,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeNeed {
    MoreBytes(usize),
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum BinaryError {
    #[error("frame too short")]
    TooShort,
    #[error("frame length invalid")]
    InvalidLength,
    #[error("unsupported version")]
    UnsupportedVersion,
    #[error("unknown command")]
    UnknownCommand,
    #[error("extension required but unknown")]
    RequiredExtension,
    #[error("duplicate singleton extension")]
    DuplicateExtension,
    #[error("payload length overflow")]
    Overflow,
}

/// Result of inspecting the first frame in a byte stream.
///
/// On `Need`, retain the existing prefix and append more data. The byte
/// count is the additional amount required for the next decoding step.
/// On `Complete`, consume exactly `frame.header.total_len` bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeOutcome {
    Complete(DecodedFrame),
    Need(DecodeNeed),
    Error(BinaryError),
}

/// Encode one binary frame. Even frames without extensions carry a zero
/// extension length, so their payload starts at byte 44.
///
/// Returns [`BinaryError::Overflow`] if an extension value exceeds the
/// 16-bit length field or the complete frame exceeds the 32-bit size.
#[allow(clippy::too_many_arguments)]
pub fn encode_frame(
    command: CommandCode,
    flags: u16,
    topic_handle: u32,
    sub_handle: u32,
    source_offset: u64,
    ingest_ns: u64,
    correlation: u64,
    extensions: &[ExtensionField],
    payload: &[u8],
) -> Result<Vec<u8>, BinaryError> {
    let mut out = Vec::new();
    encode_into(
        &mut out,
        command,
        flags,
        topic_handle,
        sub_handle,
        source_offset,
        ingest_ns,
        correlation,
        extensions,
        payload,
    )?;
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_into(
    out: &mut Vec<u8>,
    command: CommandCode,
    flags: u16,
    topic_handle: u32,
    sub_handle: u32,
    source_offset: u64,
    ingest_ns: u64,
    correlation: u64,
    extensions: &[ExtensionField],
    payload: &[u8],
) -> Result<usize, BinaryError> {
    let mut singleton = false;
    let mut ext_len = 0usize;
    for ext in extensions {
        if ext.ty & 0x8000 != 0 {
            if singleton {
                return Err(BinaryError::DuplicateExtension);
            }
            singleton = true;
        }
        let len = u16::try_from(ext.value.len()).map_err(|_| BinaryError::Overflow)?;
        ext_len = ext_len
            .checked_add(4 + usize::from(len))
            .ok_or(BinaryError::Overflow)?;
    }
    write_header(
        out,
        u32::MAX as usize,
        command,
        flags,
        topic_handle,
        sub_handle,
        source_offset,
        ingest_ns,
        correlation,
        ext_len,
        payload.len(),
    )?;
    for ext in extensions {
        out.extend_from_slice(&ext.ty.to_be_bytes());
        out.extend_from_slice(&(ext.value.len() as u16).to_be_bytes());
        out.extend_from_slice(&ext.value);
    }
    out.extend_from_slice(payload);
    Ok(out.len())
}

/// Check size before touching the destination. The caller appends exactly
/// `ext_len` bytes of TLVs and `payload_len` bytes of body.
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_header(
    out: &mut Vec<u8>,
    max_frame: usize,
    command: CommandCode,
    flags: u16,
    topic_handle: u32,
    sub_handle: u32,
    source_offset: u64,
    ingest_ns: u64,
    correlation: u64,
    ext_len: usize,
    payload_len: usize,
) -> Result<(), BinaryError> {
    let total = (HEADER_LEN + 4)
        .checked_add(ext_len)
        .and_then(|n| n.checked_add(payload_len))
        .filter(|&n| n <= max_frame && n <= u32::MAX as usize)
        .ok_or(BinaryError::Overflow)?;
    out.clear();
    out.try_reserve_exact(total)
        .map_err(|_| BinaryError::Overflow)?;
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.push(MAJOR_VERSION);
    out.push(command as u8);
    out.extend_from_slice(&flags.to_be_bytes());
    out.extend_from_slice(&topic_handle.to_be_bytes());
    out.extend_from_slice(&sub_handle.to_be_bytes());
    out.extend_from_slice(&source_offset.to_be_bytes());
    out.extend_from_slice(&ingest_ns.to_be_bytes());
    out.extend_from_slice(&correlation.to_be_bytes());
    out.extend_from_slice(&(ext_len as u32).to_be_bytes());
    Ok(())
}

pub(crate) struct Parts<'a> {
    pub header: FrameHeader,
    pub extensions: &'a [u8],
    pub payload: &'a [u8],
}

pub(crate) fn split_frame(buffer: &[u8], max_frame: usize) -> Result<Parts<'_>, BinaryError> {
    if buffer.len() < HEADER_LEN {
        return Err(BinaryError::TooShort);
    }
    let total = u32::from_be_bytes(buffer[..4].try_into().unwrap()) as usize;
    if total < HEADER_LEN || total > max_frame || total > buffer.len() {
        return Err(BinaryError::InvalidLength);
    }
    let major = buffer[4];
    if major != MAJOR_VERSION {
        return Err(BinaryError::UnsupportedVersion);
    }
    if total < HEADER_LEN + 4 {
        return Err(BinaryError::TooShort);
    }
    let ext_len =
        u32::from_be_bytes(buffer[HEADER_LEN..HEADER_LEN + 4].try_into().unwrap()) as usize;
    let (extensions, payload) = buffer[HEADER_LEN + 4..total]
        .split_at_checked(ext_len)
        .ok_or(BinaryError::InvalidLength)?;
    let header = FrameHeader {
        total_len: total as u32,
        major,
        command: buffer[5],
        flags: u16::from_be_bytes(buffer[6..8].try_into().unwrap()),
        topic_handle: u32::from_be_bytes(buffer[8..12].try_into().unwrap()),
        sub_handle: u32::from_be_bytes(buffer[12..16].try_into().unwrap()),
        source_offset: u64::from_be_bytes(buffer[16..24].try_into().unwrap()),
        ingest_ns: u64::from_be_bytes(buffer[24..32].try_into().unwrap()),
        correlation: u64::from_be_bytes(buffer[32..40].try_into().unwrap()),
    };
    Ok(Parts {
        header,
        extensions,
        payload,
    })
}

pub(crate) fn walk_extensions<'a>(
    mut bytes: &'a [u8],
    mut visit: impl FnMut(u16, &'a [u8]) -> Result<(), BinaryError>,
) -> Result<(), BinaryError> {
    while !bytes.is_empty() {
        let (header, rest) = bytes
            .split_first_chunk::<4>()
            .ok_or(BinaryError::TooShort)?;
        let ty = u16::from_be_bytes([header[0], header[1]]);
        let len = u16::from_be_bytes([header[2], header[3]]) as usize;
        let (value, tail) = rest.split_at_checked(len).ok_or(BinaryError::TooShort)?;
        visit(ty, value)?;
        bytes = tail;
    }
    Ok(())
}

/// Decode the first binary frame and leave trailing bytes to the caller.
/// The result owns its extension values and payload. This layer checks
/// structural boundaries, version and command. A protocol consumer still
/// decides which extension types and payloads it supports.
///
/// ```
/// use volts_protocol::{decode_binary_frame, golden_welcome_frame, DecodeOutcome};
///
/// let frame = golden_welcome_frame();
/// assert!(matches!(decode_binary_frame(&frame[..12]), DecodeOutcome::Need(_)));
/// let DecodeOutcome::Complete(decoded) = decode_binary_frame(&frame) else {
///     panic!("expected a complete welcome frame");
/// };
/// assert_eq!(decoded.header.total_len as usize, frame.len());
/// assert_eq!(decoded.header.ingest_ns, 9_007_199_254_740_993);
/// ```
pub fn decode_frame(buffer: &[u8]) -> DecodeOutcome {
    if buffer.len() < HEADER_LEN {
        return DecodeOutcome::Need(DecodeNeed::MoreBytes(HEADER_LEN - buffer.len()));
    }
    let total = u32::from_be_bytes(buffer[0..4].try_into().unwrap()) as usize;
    if total < HEADER_LEN {
        return DecodeOutcome::Error(BinaryError::InvalidLength);
    }
    if buffer.len() < total {
        return DecodeOutcome::Need(DecodeNeed::MoreBytes(total - buffer.len()));
    }
    // Preserve the legacy version/command error order even for malformed TLVs.
    if buffer[4] != MAJOR_VERSION {
        return DecodeOutcome::Error(BinaryError::UnsupportedVersion);
    }
    if CommandCode::from_u8(buffer[5]).is_none() {
        return DecodeOutcome::Error(BinaryError::UnknownCommand);
    }
    let parts = match split_frame(buffer, u32::MAX as usize) {
        Ok(parts) => parts,
        Err(e) => return DecodeOutcome::Error(e),
    };
    let mut extensions = Vec::new();
    if let Err(e) = walk_extensions(parts.extensions, |ty, value| {
        extensions.push(ExtensionField {
            ty,
            value: value.to_vec(),
        });
        Ok(())
    }) {
        return DecodeOutcome::Error(e);
    }
    DecodeOutcome::Complete(DecodedFrame {
        header: parts.header,
        extensions,
        payload: parts.payload.to_vec(),
    })
}

/// Inspect a stream prefix under a transport cap. Reject an oversize
/// declaration as soon as its four bytes arrive, before requesting a
/// potentially unbounded reservation. The cap applies to the first frame
/// even when the buffer contains multiple complete frames.
pub fn decode_bounded(buffer: &[u8], max_frame: usize) -> DecodeOutcome {
    if max_frame < HEADER_LEN + 4
        || buffer
            .first_chunk::<4>()
            .is_some_and(|n| u32::from_be_bytes(*n) as usize > max_frame)
    {
        return DecodeOutcome::Error(BinaryError::InvalidLength);
    }
    decode_frame(buffer)
}

/// Build the cross-language WELCOME fixture. Its ingest time is one above
/// 2^53 to expose accidental conversion through floating-point numbers.
pub fn golden_welcome_frame() -> Vec<u8> {
    let payload = br#"{"op":"WELCOME","version":1,"sessionId":"bin-fixture","limits":{"maxFrameBytes":1048576}}"#;
    encode_frame(
        CommandCode::Welcome,
        0,
        1,
        0,
        0,
        9_007_199_254_740_993,
        42,
        &[],
        payload,
    )
    .expect("golden frame")
}
