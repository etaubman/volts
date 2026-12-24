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
    let ext_bytes = extensions_encoded(extensions)?;
    let total = HEADER_LEN
        .checked_add(ext_bytes.len())
        .and_then(|n| n.checked_add(payload.len()))
        .ok_or(BinaryError::Overflow)?;
    if total > u32::MAX as usize {
        return Err(BinaryError::Overflow);
    }
    let mut out = vec![0u8; total];
    out[0..4].copy_from_slice(&(total as u32).to_be_bytes());
    out[4] = MAJOR_VERSION;
    out[5] = command as u8;
    out[6..8].copy_from_slice(&flags.to_be_bytes());
    out[8..12].copy_from_slice(&topic_handle.to_be_bytes());
    out[12..16].copy_from_slice(&sub_handle.to_be_bytes());
    out[16..24].copy_from_slice(&source_offset.to_be_bytes());
    out[24..32].copy_from_slice(&ingest_ns.to_be_bytes());
    out[32..40].copy_from_slice(&correlation.to_be_bytes());
    out[HEADER_LEN..HEADER_LEN + ext_bytes.len()].copy_from_slice(&ext_bytes);
    out[HEADER_LEN + ext_bytes.len()..].copy_from_slice(payload);
    Ok(out)
}

pub(crate) fn extensions_encoded(extensions: &[ExtensionField]) -> Result<Vec<u8>, BinaryError> {
    let mut seen_singleton = false;
    let mut out = Vec::new();
    let ext_len_pos = out.len();
    out.extend_from_slice(&0u32.to_be_bytes());
    for ext in extensions {
        if ext.ty & 0x8000 != 0 {
            if seen_singleton {
                return Err(BinaryError::DuplicateExtension);
            }
            seen_singleton = true;
        }
        out.extend_from_slice(&ext.ty.to_be_bytes());
        let len = u16::try_from(ext.value.len()).map_err(|_| BinaryError::Overflow)?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&ext.value);
    }
    let ext_len = (out.len() - ext_len_pos - 4) as u32;
    out[ext_len_pos..ext_len_pos + 4].copy_from_slice(&ext_len.to_be_bytes());
    Ok(out)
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
    let major = buffer[4];
    if major != MAJOR_VERSION {
        return DecodeOutcome::Error(BinaryError::UnsupportedVersion);
    }
    let command = buffer[5];
    if CommandCode::from_u8(command).is_none() {
        return DecodeOutcome::Error(BinaryError::UnknownCommand);
    }
    let flags = u16::from_be_bytes(buffer[6..8].try_into().unwrap());
    let header = FrameHeader {
        total_len: total as u32,
        major,
        command,
        flags,
        topic_handle: u32::from_be_bytes(buffer[8..12].try_into().unwrap()),
        sub_handle: u32::from_be_bytes(buffer[12..16].try_into().unwrap()),
        source_offset: u64::from_be_bytes(buffer[16..24].try_into().unwrap()),
        ingest_ns: u64::from_be_bytes(buffer[24..32].try_into().unwrap()),
        correlation: u64::from_be_bytes(buffer[32..40].try_into().unwrap()),
    };
    let mut pos = HEADER_LEN;
    if pos + 4 > total {
        return DecodeOutcome::Error(BinaryError::TooShort);
    }
    let ext_total = u32::from_be_bytes(buffer[pos..pos + 4].try_into().unwrap()) as usize;
    pos += 4;
    if pos + ext_total > total {
        return DecodeOutcome::Error(BinaryError::InvalidLength);
    }
    let mut extensions = Vec::new();
    // Each field must fit inside the declared extension block. Checking
    // only the frame end would let a bad length consume payload bytes.
    let ext_end = pos + ext_total;
    while pos < ext_end {
        if pos + 4 > ext_end {
            return DecodeOutcome::Error(BinaryError::TooShort);
        }
        let ty = u16::from_be_bytes(buffer[pos..pos + 2].try_into().unwrap());
        let len = u16::from_be_bytes(buffer[pos + 2..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > ext_end {
            return DecodeOutcome::Error(BinaryError::TooShort);
        }
        let value = buffer[pos..pos + len].to_vec();
        pos += len;
        extensions.push(ExtensionField { ty, value });
    }
    let payload = buffer[pos..total].to_vec();
    DecodeOutcome::Complete(DecodedFrame {
        header,
        extensions,
        payload,
    })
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
