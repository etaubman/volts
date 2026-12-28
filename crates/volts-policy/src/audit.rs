use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub seq: u64,
    pub epoch: u64,
    pub actor: String,
    pub action: String,
    pub reason: String,
    pub redacted_detail: String,
    pub prev_hash: String,
    pub entry_hash: String,
}

/// Immutable prefix of the log at a point in time, plus a tail still open for appends.
#[derive(Debug, Clone)]
pub struct AuditCut {
    chunks: Vec<Arc<[AuditEntry]>>,
    tail: Vec<AuditEntry>,
}

impl AuditCut {
    pub fn entries(&self) -> Vec<AuditEntry> {
        let mut out = Vec::with_capacity(self.len());
        for chunk in &self.chunks {
            out.extend_from_slice(chunk);
        }
        out.extend_from_slice(&self.tail);
        out
    }

    pub fn len(&self) -> usize {
        self.chunks.iter().map(|c| c.len()).sum::<usize>() + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn verify_chain(&self) -> bool {
        verify_entries(&self.entries())
    }
}

#[derive(Debug, Default)]
pub struct AuditLog {
    chunks: Vec<Arc<[AuditEntry]>>,
    tail: Vec<AuditEntry>,
    tail_hash: String,
}

const CHUNK_SIZE: usize = 256;

impl AuditLog {
    /// Append an event to the in-memory chain. Supply safe metadata only.
    /// The detail substitution covers the literal substring `secret` and leaves
    /// other fields intact. Omit bearer values and raw request bodies.
    pub fn append(
        &mut self,
        epoch: u64,
        actor: &str,
        action: &str,
        reason: &str,
        detail: &str,
    ) -> &AuditEntry {
        let seq = (self.len() as u64).saturating_add(1);
        let redacted = detail.replace("secret", "[REDACTED]");
        let body = format!(
            "{seq}|{epoch}|{actor}|{action}|{reason}|{redacted}|{}",
            self.tail_hash
        );
        let hash = hex::encode(Sha256::digest(body.as_bytes()));
        let entry = AuditEntry {
            seq,
            epoch,
            actor: actor.into(),
            action: action.into(),
            reason: reason.into(),
            redacted_detail: redacted,
            prev_hash: self.tail_hash.clone(),
            entry_hash: hash.clone(),
        };
        self.tail_hash = hash;
        if self.tail.len() >= CHUNK_SIZE {
            let frozen: Arc<[AuditEntry]> = self.tail.drain(..).collect::<Vec<_>>().into();
            self.chunks.push(frozen);
        }
        self.tail.push(entry);
        self.tail.last().expect("just pushed")
    }

    pub fn verify_chain(&self) -> bool {
        self.cut().verify_chain()
    }

    /// Capture chunk references and the open tail without cloning frozen chunks.
    pub fn cut(&self) -> AuditCut {
        AuditCut {
            chunks: self.chunks.clone(),
            tail: self.tail.clone(),
        }
    }

    pub fn entries(&self) -> Vec<AuditEntry> {
        self.cut().entries()
    }

    pub fn len(&self) -> usize {
        self.chunks.iter().map(|c| c.len()).sum::<usize>() + self.tail.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Rebuild the log from entries that verify against the last accepted
    /// hash. Invalid entries are skipped. Compare the restored length with
    /// the supplied count when recovery requires a complete history.
    pub fn restore(entries: Vec<AuditEntry>) -> Self {
        let mut log = Self::default();
        for e in entries {
            if !e.entry_hash.is_empty() && log.verify_chain_for_append(&e) {
                log.tail_hash = e.entry_hash.clone();
                if log.tail.len() >= CHUNK_SIZE {
                    let frozen: Arc<[AuditEntry]> = log.tail.drain(..).collect::<Vec<_>>().into();
                    log.chunks.push(frozen);
                }
                log.tail.push(e);
            }
        }
        log
    }

    fn verify_chain_for_append(&self, e: &AuditEntry) -> bool {
        if e.prev_hash != self.tail_hash {
            return false;
        }
        let body = format!(
            "{}|{}|{}|{}|{}|{}|{}",
            e.seq, e.epoch, e.actor, e.action, e.reason, e.redacted_detail, e.prev_hash
        );
        hex::encode(Sha256::digest(body.as_bytes())) == e.entry_hash
    }
}

fn verify_entries(entries: &[AuditEntry]) -> bool {
    let mut prev = String::new();
    for e in entries {
        if e.prev_hash != prev {
            return false;
        }
        let body = format!(
            "{}|{}|{}|{}|{}|{}|{}",
            e.seq, e.epoch, e.actor, e.action, e.reason, e.redacted_detail, e.prev_hash
        );
        let expect = hex::encode(Sha256::digest(body.as_bytes()));
        if expect != e.entry_hash {
            return false;
        }
        prev = e.entry_hash.clone();
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunked_log_matches_flat_verification() {
        let mut log = AuditLog::default();
        for i in 0..600 {
            log.append(1, "actor", "act", "reason", &format!("detail-{i}"));
        }
        assert!(log.chunks.len() >= 2);
        assert_eq!(log.len(), 600);
        let cut = log.cut();
        assert!(cut.verify_chain());
        assert_eq!(cut.entries().len(), 600);
        assert_eq!(log.entries().len(), 600);
    }

    #[test]
    fn tampered_entry_fails_cut_verification() {
        let mut log = AuditLog::default();
        for _ in 0..3 {
            log.append(1, "a", "b", "c", "ok");
        }
        let mut cut = log.cut();
        cut.tail[1].actor = "intruder".into();
        assert!(!cut.verify_chain());
    }
}
