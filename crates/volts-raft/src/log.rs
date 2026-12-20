use crate::types::{Command, LogEntry, Term};

#[derive(Debug, Clone, Default)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
}

impl RaftLog {
    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    pub fn term_at(&self, index: u64) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.entries.get((index - 1) as usize).map(|e| e.term)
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
        if from_index == 0 {
            self.entries.clear();
            return;
        }
        let keep = (from_index - 1) as usize;
        if keep < self.entries.len() {
            self.entries.truncate(keep);
        }
    }

    pub fn entries_from(&self, start: u64) -> Vec<LogEntry> {
        if start == 0 {
            return self.entries.clone();
        }
        self.entries
            .iter()
            .skip((start.saturating_sub(1)) as usize)
            .cloned()
            .collect()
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
        if last_included_index > 0 {
            self.entries.push(LogEntry {
                term: last_included_term,
                index: last_included_index,
                command: Command::Noop,
            });
        }
    }
}
