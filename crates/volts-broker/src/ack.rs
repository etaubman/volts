//! The engine's answer to a write, kept typed until the session writes it.

use serde_json::{json, Value};
use volts_storage::ReceiptLevel;

/// Outcome of the mutation, independent of how far the journal has synced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckLevel {
    /// Committed at the ack's offset.
    Applied,
    /// A version condition did not hold; nothing changed.
    Rejected,
    /// There was nothing to change.
    Unchanged,
}

impl AckLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            AckLevel::Applied => "APPLIED",
            AckLevel::Rejected => "REJECTED",
            AckLevel::Unchanged => "UNCHANGED",
        }
    }
}

/// Receipt for one write. Check `level` before interpreting `offset` as a
/// commit, then use `achieved` to decide if the local persistence requirement
/// has been met. Subscriber delivery has a separate lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ack {
    pub level: AckLevel,
    /// Where the write was applied, or the topic's committed offset if it was not.
    pub offset: u64,
    /// A retry of a producer write applied earlier, at `offset`.
    pub duplicate: bool,
    /// How durable the write at `offset` is so far; `Applied` when nothing was written.
    pub achieved: ReceiptLevel,
}

impl Ack {
    pub(crate) fn new(level: AckLevel, offset: u64, achieved: ReceiptLevel) -> Self {
        Self {
            level,
            offset,
            duplicate: false,
            achieved,
        }
    }

    pub(crate) fn duplicate_of(offset: u64, achieved: ReceiptLevel) -> Self {
        Self {
            duplicate: true,
            ..Self::new(AckLevel::Applied, offset, achieved)
        }
    }

    /// Return the commit offset for a new write or a recognized retry.
    /// A failed condition can carry a nonzero topic head without applying a write.
    pub fn applied_offset(&self) -> Option<u64> {
        (self.level == AckLevel::Applied).then_some(self.offset)
    }

    /// Encode offsets as decimal strings to preserve all 64 bits in JSON clients.
    pub fn to_value(self, rid: &str) -> Value {
        let mut v = json!({
            "op": "ACK",
            "rid": rid,
            "level": self.level.as_str(),
            "achieved": self.achieved.wire_name(),
            "offset": self.offset.to_string(),
        });
        if self.duplicate {
            v["duplicate"] = json!(true);
        }
        v
    }

    /// Request ids that can be embedded without JSON escaping (typical publish `rid`s).
    pub(crate) fn rid_fits_unescaped(rid: &str) -> bool {
        !rid.is_empty()
            && rid
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    }

    /// Exact UTF-8 length of [`Self::write_json`] when `rid` satisfies [`Self::rid_fits_unescaped`].
    pub(crate) fn plain_json_len(self, rid: &str) -> usize {
        debug_assert!(Self::rid_fits_unescaped(rid));
        const PREFIX: &[u8] = b"{\"achieved\":\"";
        const AFTER_ACHIEVED: &[u8] = b"\",";
        const DUPLICATE: &[u8] = b"\"duplicate\":true,";
        const BEFORE_LEVEL: &[u8] = b"\"level\":\"";
        const BEFORE_OFFSET: &[u8] = b"\",\"offset\":\"";
        const BEFORE_RID: &[u8] = b"\",\"op\":\"ACK\",\"rid\":";
        const QUOTED_RID_OVERHEAD: usize = 2;

        let offset_len = itoa::Buffer::new().format(self.offset).len();
        PREFIX.len()
            + self.achieved.wire_name().len()
            + AFTER_ACHIEVED.len()
            + if self.duplicate { DUPLICATE.len() } else { 0 }
            + BEFORE_LEVEL.len()
            + self.level.as_str().len()
            + BEFORE_OFFSET.len()
            + offset_len
            + BEFORE_RID.len()
            + QUOTED_RID_OVERHEAD
            + rid.len()
            + 1
    }

    /// Append the `ACK` frame for request `rid`: the bytes of [`Self::to_value`] encoded.
    pub(crate) fn write_json(self, rid: &str, out: &mut Vec<u8>) {
        out.extend_from_slice(b"{\"achieved\":\"");
        out.extend_from_slice(self.achieved.wire_name().as_bytes());
        out.extend_from_slice(b"\",");
        if self.duplicate {
            out.extend_from_slice(b"\"duplicate\":true,");
        }
        out.extend_from_slice(b"\"level\":\"");
        out.extend_from_slice(self.level.as_str().as_bytes());
        out.extend_from_slice(b"\",\"offset\":\"");
        out.extend_from_slice(itoa::Buffer::new().format(self.offset).as_bytes());
        out.extend_from_slice(b"\",\"op\":\"ACK\",\"rid\":");
        if Self::rid_fits_unescaped(rid) {
            out.push(b'"');
            out.extend_from_slice(rid.as_bytes());
            out.push(b'"');
        } else {
            let _ = serde_json::to_writer(&mut *out, rid);
        }
        out.push(b'}');
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn written_bytes_are_the_encoded_value() {
        let rids = [
            "",
            "42",
            "quote\" back\\slash /",
            "tab\t nl\n nul\u{0} esc\u{1b} del\u{7f}",
            "h\u{e9}llo \u{65e5}\u{672c} \u{1f680} \u{2028}",
        ];
        let levels = [AckLevel::Applied, AckLevel::Rejected, AckLevel::Unchanged];
        let mut out = Vec::new();
        for rid in rids {
            for offset in [0, 1, u64::MAX] {
                let duplicate = Ack::duplicate_of(offset, ReceiptLevel::Durable);
                for ack in levels
                    .map(|l| Ack::new(l, offset, ReceiptLevel::Written))
                    .into_iter()
                    .chain([duplicate])
                {
                    out.clear();
                    ack.write_json(rid, &mut out);
                    let value = serde_json::to_vec(&ack.to_value(rid)).unwrap();
                    assert_eq!(out, value);
                    if Ack::rid_fits_unescaped(rid) {
                        assert_eq!(ack.plain_json_len(rid), out.len());
                    }
                }
            }
        }
    }
}
