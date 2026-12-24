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

#[derive(Debug, Default)]
pub struct AuditLog {
    entries: Vec<AuditEntry>,
    tail_hash: String,
}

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
        let seq = self.entries.len() as u64 + 1;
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
        self.entries.push(entry);
        self.entries.last().expect("just pushed")
    }

    pub fn verify_chain(&self) -> bool {
        let mut prev = String::new();
        for e in &self.entries {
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

    pub fn entries(&self) -> &[AuditEntry] {
        &self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Rebuild the log from entries that verify against the last accepted
    /// hash. Invalid entries are skipped. Compare the restored length with
    /// the supplied count when recovery requires a complete history.
    pub fn restore(entries: Vec<AuditEntry>) -> Self {
        let mut log = Self::default();
        for e in entries {
            if !e.entry_hash.is_empty() && log.verify_chain_for_append(&e) {
                log.tail_hash = e.entry_hash.clone();
                log.entries.push(e);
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
