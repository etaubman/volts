//! Zero-copy friendly encode/decode helpers for `flux.bin.v1` (Wave 9).

use crate::binary::{
    extensions_encoded, BinaryError, CommandCode, ExtensionField, HEADER_LEN, MAJOR_VERSION,
};

/// Reusable destination for encoded frames. Each successful call replaces
/// the previous bytes while retaining capacity for the next frame. The
/// extensions are encoded separately before resizing the destination.
#[derive(Debug, Default)]
pub struct ReusableFrameBuffer {
    inner: Vec<u8>,
}

impl ReusableFrameBuffer {
    pub fn with_capacity(payload_hint: usize) -> Self {
        Self {
            inner: Vec::with_capacity(HEADER_LEN + payload_hint + 64),
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.inner
    }

    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub fn clear(&mut self) {
        self.inner.clear();
    }

    /// Encode a frame into `self`, reusing capacity from prior calls.
    #[allow(clippy::too_many_arguments)]
    pub fn encode_frame(
        &mut self,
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
        let ext_bytes = extensions_encoded(extensions)?;
        let total = HEADER_LEN
            .checked_add(ext_bytes.len())
            .and_then(|n| n.checked_add(payload.len()))
            .ok_or(BinaryError::Overflow)?;
        if total > u32::MAX as usize {
            return Err(BinaryError::Overflow);
        }
        self.inner.resize(total, 0);
        self.inner[0..4].copy_from_slice(&(total as u32).to_be_bytes());
        self.inner[4] = MAJOR_VERSION;
        self.inner[5] = command as u8;
        self.inner[6..8].copy_from_slice(&flags.to_be_bytes());
        self.inner[8..12].copy_from_slice(&topic_handle.to_be_bytes());
        self.inner[12..16].copy_from_slice(&sub_handle.to_be_bytes());
        self.inner[16..24].copy_from_slice(&source_offset.to_be_bytes());
        self.inner[24..32].copy_from_slice(&ingest_ns.to_be_bytes());
        self.inner[32..40].copy_from_slice(&correlation.to_be_bytes());
        self.inner[HEADER_LEN..HEADER_LEN + ext_bytes.len()].copy_from_slice(&ext_bytes);
        self.inner[HEADER_LEN + ext_bytes.len()..].copy_from_slice(payload);
        Ok(total)
    }
}

/// Parsed view of a complete frame without copying the payload bytes.
#[derive(Debug, Clone, Copy)]
pub struct BorrowedFrame<'a> {
    pub total_len: usize,
    pub command: u8,
    pub topic_handle: u32,
    pub payload: &'a [u8],
}

/// Borrow a payload from an already framed buffer. This path skips the
/// extension block by length and passes the command byte through unchanged.
/// Use [`crate::decode_binary_frame`] to validate a new stream or inspect
/// individual extension boundaries.
///
/// # Panics
///
/// The caller must supply the four-byte extension length after the fixed
/// header. A buffer of 40 to 43 bytes can panic if it passes the initial
/// checks. Keep at least 44 bytes available before calling this function.
pub fn parse_borrowed(buffer: &[u8]) -> Result<BorrowedFrame<'_>, BinaryError> {
    if buffer.len() < HEADER_LEN {
        return Err(BinaryError::TooShort);
    }
    let total = u32::from_be_bytes(buffer[0..4].try_into().unwrap()) as usize;
    if total < HEADER_LEN || buffer.len() < total {
        return Err(BinaryError::InvalidLength);
    }
    if buffer[4] != MAJOR_VERSION {
        return Err(BinaryError::UnsupportedVersion);
    }
    let ext_total =
        u32::from_be_bytes(buffer[HEADER_LEN..HEADER_LEN + 4].try_into().unwrap()) as usize;
    let payload_off = HEADER_LEN + 4 + ext_total;
    if payload_off > total {
        return Err(BinaryError::InvalidLength);
    }
    Ok(BorrowedFrame {
        total_len: total,
        command: buffer[5],
        topic_handle: u32::from_be_bytes(buffer[8..12].try_into().unwrap()),
        payload: &buffer[payload_off..total],
    })
}
