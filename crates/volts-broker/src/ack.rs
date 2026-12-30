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

    /// Borrow the RID and stack-local digits for exactly one frame.
    pub(crate) fn prepare_json<'a>(
        self,
        rid: &'a str,
        digits: &'a mut itoa::Buffer,
    ) -> AckJson<'a> {
        AckJson {
            rid,
            plain: Self::rid_fits_unescaped(rid),
            offset: digits.format(self.offset),
            achieved: self.achieved.wire_name(),
            level: self.level.as_str(),
            duplicate: self.duplicate,
        }
    }
}

pub(crate) struct AckJson<'a> {
    rid: &'a str,
    plain: bool,
    offset: &'a str,
    achieved: &'static str,
    level: &'static str,
    duplicate: bool,
}

impl AckJson<'_> {
    const PREFIX: &'static [u8] = b"{\"achieved\":\"";
    const AFTER_ACHIEVED: &'static [u8] = b"\",";
    const DUPLICATE: &'static [u8] = b"\"duplicate\":true,";
    const BEFORE_LEVEL: &'static [u8] = b"\"level\":\"";
    const BEFORE_OFFSET: &'static [u8] = b"\",\"offset\":\"";
    const BEFORE_RID: &'static [u8] = b"\",\"op\":\"ACK\",\"rid\":";

    /// Escaped RIDs go through the session's scratch buffer to get their encoded length.
    pub(crate) fn plain_len(&self) -> Option<usize> {
        if !self.plain {
            return None;
        }
        Some(
            Self::PREFIX.len()
                + self.achieved.len()
                + Self::AFTER_ACHIEVED.len()
                + if self.duplicate {
                    Self::DUPLICATE.len()
                } else {
                    0
                }
                + Self::BEFORE_LEVEL.len()
                + self.level.len()
                + Self::BEFORE_OFFSET.len()
                + self.offset.len()
                + Self::BEFORE_RID.len()
                + self.rid.len()
                + 3,
        ) // RID quotes and the closing brace
    }

    /// Match the field order and escaping of the encoded Ack::to_value.
    pub(crate) fn write_json(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(Self::PREFIX);
        out.extend_from_slice(self.achieved.as_bytes());
        out.extend_from_slice(Self::AFTER_ACHIEVED);
        if self.duplicate {
            out.extend_from_slice(Self::DUPLICATE);
        }
        out.extend_from_slice(Self::BEFORE_LEVEL);
        out.extend_from_slice(self.level.as_bytes());
        out.extend_from_slice(Self::BEFORE_OFFSET);
        out.extend_from_slice(self.offset.as_bytes());
        out.extend_from_slice(Self::BEFORE_RID);
        if self.plain {
            out.push(b'"');
            out.extend_from_slice(self.rid.as_bytes());
            out.push(b'"');
        } else {
            let _ = serde_json::to_writer(&mut *out, self.rid);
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
            "a_Z-0.9",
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
                    let mut digits = itoa::Buffer::new();
                    let prepared = ack.prepare_json(rid, &mut digits);
                    prepared.write_json(&mut out);
                    let value = serde_json::to_vec(&ack.to_value(rid)).unwrap();
                    assert_eq!(out, value);
                    assert_eq!(
                        prepared.plain_len(),
                        Ack::rid_fits_unescaped(rid).then_some(out.len())
                    );
                }
            }
        }
    }
}
