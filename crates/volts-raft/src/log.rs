use crate::types::{Command, LogEntry, Term};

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

    pub fn term_at(&self, index: u64) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        // A snapshot keeps its original index as the first entry.
        let pos = index.checked_sub(self.entries.first()?.index)?;
        self.entries.get(usize::try_from(pos).ok()?).map(|e| e.term)
    }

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

    pub fn truncate_suffix(&mut self, from_index: u64) {
        let keep = self.entries.partition_point(|e| e.index < from_index);
        self.entries.truncate(keep);
        if keep == 0 {
            self.snapshot_index = 0;
        }
    }

    pub fn entries_from(&self, start: u64) -> Vec<LogEntry> {
        let pos = self.entries.partition_point(|e| e.index < start);
        self.entries[pos..].to_vec()
    }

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
