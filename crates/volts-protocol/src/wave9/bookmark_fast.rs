//! Fast bookmark / replay offset parsing for RESUME handshakes (Wave 9).

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FastBookmark {
    Epoch,
    Now,
    After(u64),
}

impl FastBookmark {
    /// Recognize the common symbolic and decimal bookmarks. Zero maps to
    /// the start of history. Fall back to the session's full parser for
    /// named, time-based or structured bookmarks.
    pub fn parse_ascii(s: &str) -> Option<Self> {
        let s = s.trim();
        if s.eq_ignore_ascii_case("EPOCH") {
            return Some(Self::Epoch);
        }
        if s.eq_ignore_ascii_case("NOW") {
            return Some(Self::Now);
        }
        s.parse::<u64>()
            .ok()
            .map(|n| if n == 0 { Self::Epoch } else { Self::After(n) })
    }

    /// Return the exclusive lower bound for replay at this committed head.
    /// A requested offset beyond the head resolves to the head, so compare
    /// with the original request separately when checking for lost history.
    pub fn replay_start(self, committed: u64) -> u64 {
        match self {
            Self::Epoch => 0,
            Self::Now => committed,
            Self::After(n) => n.min(committed),
        }
    }
}

#[derive(Debug, Default)]
pub struct ReplayFramingScratch {
    pub line: String,
}

impl ReplayFramingScratch {
    pub fn reset_bookmark_line(&mut self, bookmark: FastBookmark, committed: u64) {
        self.line.clear();
        use std::fmt::Write;
        let off = bookmark.replay_start(committed);
        let _ = write!(self.line, "\"bookmark\":{{\"0\":\"{off}\"}}");
    }
}
