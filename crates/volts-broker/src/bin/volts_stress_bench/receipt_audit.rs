//! Local ramp extension. Each publisher starts a new ID namespace on a fresh socket.

pub(crate) fn strict_requested() -> bool {
    match std::env::var("VOLTS_BENCH_STRICT").as_deref() {
        Ok("1") => true,
        Ok("0" | "") | Err(_) => false,
        _ => panic!("VOLTS_BENCH_STRICT must be 0 or 1"),
    }
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReceiptAudit {
    pub strict: bool,
    pub applied: u64,
    pub written: u64,
    pub durable: u64,
    pub duplicate_id: u64,
    pub invalid_id: u64,
    pub malformed: u64,
    pub invalid_receipt: u64,
    pub broker_errors: u64,
    pub probe_errors: u64,
}

#[derive(serde::Deserialize)]
struct Reply<'a> {
    op: &'a str,
    #[serde(borrow)]
    rid: Option<&'a str>,
    #[serde(borrow)]
    level: Option<&'a str>,
    #[serde(borrow)]
    achieved: Option<&'a str>,
    #[serde(borrow)]
    offset: Option<&'a str>,
    #[serde(default)]
    duplicate: bool,
}

impl ReceiptAudit {
    pub fn valid(&self) -> u64 {
        self.applied + self.written + self.durable
    }

    pub fn merge(&mut self, other: Self) {
        self.strict |= other.strict;
        self.applied += other.applied;
        self.written += other.written;
        self.durable += other.durable;
        self.duplicate_id += other.duplicate_id;
        self.invalid_id += other.invalid_id;
        self.malformed += other.malformed;
        self.invalid_receipt += other.invalid_receipt;
        self.broker_errors += other.broker_errors;
        self.probe_errors += other.probe_errors;
    }

    // Ok(None) means a control frame. Err indicates a reply that cannot return credit.
    pub fn accept(
        &mut self,
        text: &str,
        issued: u64,
        seen: &mut Vec<u64>,
    ) -> Result<Option<(u64, bool)>, ()> {
        let Ok(reply) = serde_json::from_str::<Reply<'_>>(text) else {
            self.malformed += 1;
            return Err(());
        };
        if !matches!(reply.op, "ACK" | "ERROR") {
            return Ok(None);
        }
        let id = reply.rid.unwrap_or_default();
        let Some(n) = id.parse::<u64>().ok().filter(|&n| {
            n < issued && (id == "0" || matches!(id.as_bytes().first(), Some(b'1'..=b'9')))
        }) else {
            self.invalid_id += 1;
            return Err(());
        };
        let word = (n / 64) as usize;
        let mask = 1u64 << (n % 64);
        if seen.len() <= word {
            seen.resize(word + 1, 0);
        }
        if seen[word] & mask != 0 {
            self.duplicate_id += 1;
            return Err(());
        }
        seen[word] |= mask;
        if reply.op == "ERROR" {
            self.broker_errors += 1;
            return Ok(Some((n, false)));
        }
        let offset_ok = reply
            .offset
            .and_then(|s| s.parse::<u64>().ok())
            .is_some_and(|o| o > 0);
        if reply.level != Some("APPLIED")
            || reply.duplicate
            || !offset_ok
            || (self.strict && reply.achieved != Some("DURABLE"))
        {
            self.invalid_receipt += 1;
            return Ok(Some((n, false)));
        }
        match reply.achieved {
            Some("APPLIED") => self.applied += 1,
            Some("WRITTEN") => self.written += 1,
            Some("DURABLE") => self.durable += 1,
            _ => {
                self.invalid_receipt += 1;
                return Ok(Some((n, false)));
            }
        }
        Ok(Some((n, true)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_rejects_weak_receipts_duplicate_ids_and_unknown_ids() {
        let mut audit = ReceiptAudit {
            strict: true,
            ..Default::default()
        };
        let mut seen = Vec::new();
        let msg = r#"{"op":"ACK","rid":"1","level":"APPLIED","offset":"8","achieved":"DURABLE"}"#;
        assert!(audit.accept(msg, 1, &mut seen).is_err());
        assert_eq!(audit.accept(msg, 2, &mut seen), Ok(Some((1, true))));
        assert!(audit.accept(msg, 2, &mut seen).is_err());
        let weak = msg.replace("\"1\"", "\"0\"").replace("DURABLE", "WRITTEN");
        assert_eq!(audit.accept(&weak, 2, &mut seen), Ok(Some((0, false))));
        assert_eq!(audit.valid(), 1);
        assert_eq!(
            (audit.invalid_id, audit.duplicate_id, audit.invalid_receipt),
            (1, 1, 1)
        );
    }
}
