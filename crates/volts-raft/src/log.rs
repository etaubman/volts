use crate::types::{Command, LogEntry, Term};

/// A contiguous sequence of entries with absolute, one-based log indices.
/// After snapshot installation the first retained entry marks the cut.
/// Its original index and term let a follower match the next append even
/// though the preceding entries have been discarded.
#[derive(Debug, Clone, Default)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
    pub(crate) snapshot_index: u64,
}

impl RaftLog {
    pub fn last_index(&self) -> u64 {
        self.entries.last().map_or(0, |entry| entry.index)
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    /// Term zero at index zero is the implicit predecessor of a new log.
    /// Other indices outside the retained range have no known term.
    pub fn term_at(&self, index: u64) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.entry_at(index).map(|e| e.term)
    }

    /// Borrow one retained entry by absolute index without cloning its suffix.
    pub fn entry_at(&self, index: u64) -> Option<&LogEntry> {
        let pos = index.checked_sub(self.entries.first()?.index)?;
        self.entries
            .get(usize::try_from(pos).ok()?)
            .filter(|e| e.index == index)
    }

    /// Assign consecutive indices after the current tail. The returned
    /// proposals still need replication before they can be committed.
    pub fn append(&mut self, term: Term, cmds: Vec<Command>) -> Vec<LogEntry> {
        let mut out = Vec::with_capacity(cmds.len());
        for cmd in cmds {
            let idx = self.last_index() + 1;
            let entry = LogEntry {
                term,
                index: idx,
                command: cmd,
            };
            self.entries.push(entry.clone());
            out.push(entry);
        }
        out
    }

    /// Discard the entry at `from_index` and every later entry. The node
    /// must check the commit boundary before truncating a conflicting suffix.
    pub fn truncate_suffix(&mut self, from_index: u64) {
        let keep = self.entries.partition_point(|e| e.index < from_index);
        self.entries.truncate(keep);
        if keep == 0 {
            self.snapshot_index = 0;
        }
    }

    /// Clone retained entries starting at the inclusive absolute index.
    /// A start before the retained range includes the snapshot marker.
    pub fn entries_from(&self, start: u64) -> Vec<LogEntry> {
        let pos = self.entries.partition_point(|e| e.index < start);
        self.entries[pos..].to_vec()
    }

    /// Visit all retained entries through the inclusive upper bound.
    /// This log stores no application cursor. A caller invoking the method
    /// repeatedly must skip previously applied entries itself.
    pub fn committed_apply<F>(&self, up_to: u64, mut apply: F)
    where
        F: FnMut(&LogEntry),
    {
        for e in &self.entries {
            if e.index <= up_to {
                apply(e);
            }
        }
    }

    /// Replace the entire log with a no-op marker at the snapshot cut.
    /// A cut of zero resets the log to empty. The caller installs the
    /// matching application state and updates its commit position.
    pub fn install_snapshot_truncate(
        &mut self,
        last_included_index: u64,
        last_included_term: Term,
    ) {
        self.entries.clear();
        self.snapshot_index = last_included_index;
        if last_included_index > 0 {
            self.entries.push(LogEntry {
                term: last_included_term,
                index: last_included_index,
                command: Command::Noop,
            });
        }
    }
}
