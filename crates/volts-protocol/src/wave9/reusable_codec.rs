//! Zero-copy friendly encode/decode helpers for `flux.bin.v1` (Wave 9).

use crate::binary::{
    encode_into, split_frame, BinaryError, CommandCode, ExtensionField, HEADER_LEN,
};

/// Reusable destination for encoded frames. Each successful call replaces
/// the previous bytes while retaining capacity for the next frame. The
/// extension block is written directly into the same allocation.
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
        encode_into(
            &mut self.inner,
            command,
            flags,
            topic_handle,
            sub_handle,
            source_offset,
            ingest_ns,
            correlation,
            extensions,
            payload,
        )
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
pub fn parse_borrowed(buffer: &[u8]) -> Result<BorrowedFrame<'_>, BinaryError> {
    let parts = split_frame(buffer, u32::MAX as usize)?;
    Ok(BorrowedFrame {
        total_len: parts.header.total_len as usize,
        command: parts.header.command,
        topic_handle: parts.header.topic_handle,
        payload: parts.payload,
    })
}
