//! Single-partition commit under the engine's exclusive owner guard.
use super::*;
use sha2::{Digest, Sha256};

pub(crate) struct Transaction {
    pub id: String,
    pub producer: String,
    pub sequence: u64,
    pub entries: Vec<PreparedWrite>,
    pub digest: String,
}

impl Transaction {
    pub(crate) fn identity(req: &Value) -> String {
        let identity = json!(["txn1", req["topic"], req["txnId"], req["entries"]]);
        format!("txn1:{}", hex::encode(Sha256::digest(identity.to_string())))
    }

    fn result(&self, cut: u64, duplicate: bool) -> Value {
        let start = cut - self.entries.len() as u64 + 1;
        let rows = self
            .entries
            .iter()
            .zip(start..)
            .map(|(entry, offset)| {
                let key = entry.mutation.key().unwrap();
                json!({"key":key,"version":offset.to_string(),"offset":offset.to_string()})
            })
            .collect::<Vec<_>>();
        json!({"outcome":"applied","entries":rows,"achieved":"DURABLE","duplicate":duplicate})
    }
}

type Fault = &'static str;
type Result<T> = std::result::Result<T, Fault>;

impl Engine {
    /// A live reader can stage this closed range before advancing its public cut.
    pub(crate) fn transaction_at(&self, offset: u64) -> Option<(u64, u64, Arc<str>)> {
        let (&end, (start, id)) = self.transaction_spans.range(offset..).next()?;
        (*start <= offset).then(|| (*start, end, id.clone()))
    }

    fn stage_transaction_row(
        &self,
        write: &PreparedWrite,
        offset: u64,
        committed_at: u64,
    ) -> Result<StagedCommit> {
        #[cfg(not(feature = "native-codecs"))]
        let Input::Json(mutation) = &write.mutation;
        #[cfg(feature = "native-codecs")]
        let Input::Json(mutation) = &write.mutation
        else {
            return Err("UNSUPPORTED");
        };
        #[cfg(feature = "native-codecs")]
        if self.native.is_some() {
            return Err("UNSUPPORTED");
        }
        let key: Arc<str> = Arc::from(mutation.key().ok_or("BAD_SCHEMA")?);
        let prev_version = self.state.version_of(&key).unwrap_or_default();
        let prepared = self
            .state
            .inner()
            .try_prepare(mutation)
            .ok()
            .flatten()
            .ok_or("VERSION_CONFLICT")?;
        let prev = self.payloads.get(&key).cloned();
        let slot_hint = prev.as_ref().and_then(|doc| doc.slot_hint);
        let (new_doc, prior, trade) = if let PreparedMutation::Replace(row) = &prepared {
            let (doc, prior) = if let Some(doc) = self
                .registered_image(mutation, write.data.as_ref())
                .map_err(|_| "BAD_SCHEMA")?
            {
                (doc, prev.map_or(Prior::Absent, Prior::Whole))
            } else {
                doc::merge(&key, row, prev, write.data.clone())
            };
            let trade = (self.views_active
                || self.view_build.as_ref().is_some_and(|b| b.has_passed(&key)))
            .then(|| trade_from_publish(&key, &doc.value, row));
            (Some(doc), prior, trade)
        } else {
            (None, prev.map_or(Prior::Absent, Prior::Whole), None)
        };
        let entry_text = match (&new_doc, &prior) {
            (Some(doc), _) => Some(doc.text.clone()),
            (None, Prior::Whole(doc)) => Some(doc.text.clone()),
            _ => None,
        };
        Ok(StagedCommit {
            offset,
            mutation: mutation.clone(),
            prepared,
            key,
            new_doc,
            slot_hint,
            prior,
            prev_version,
            trade,
            entry_text,
            committed_at,
            expiration: None,
        })
    }

    pub(crate) fn transact(&mut self, tx: Transaction) -> Result<Value> {
        self.commit_transaction(tx, None)
    }

    /// Rebuild the complete decision before appending anything. An ordinary
    /// replication batch must never be used to install a transaction prefix.
    pub(crate) fn install_replica_transaction(&mut self, entries: Vec<JournalEntry>) -> Result<()> {
        let first = entries.first().ok_or("BAD_SCHEMA")?;
        let last = entries.last().ok_or("BAD_SCHEMA")?;
        if entries.len() > 64 || first.offset.checked_sub(1) != Some(self.committed_offset()) {
            return Err("SEQUENCE_GAP");
        }
        let producer = last
            .producer_id
            .strip_prefix(CLIENT_PRODUCER_PREFIX)
            .filter(|v| !v.is_empty())
            .ok_or("BAD_SCHEMA")?
            .to_owned();
        let digest = last.request_digest.clone();
        if !digest
            .strip_prefix("txn1:")
            .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
            || last.producer_seq == 0
            || producer.len() > 128
        {
            return Err("BAD_SCHEMA");
        }
        let mut keys = std::collections::HashSet::new();
        let mut writes = Vec::with_capacity(entries.len());
        for entry in &entries {
            if !keys.insert(entry.mutation.key().ok_or("BAD_SCHEMA")?)
                || matches!(
                    entry.mutation,
                    StateMutation::Expire { .. } | StateMutation::Evict { .. }
                )
            {
                return Err("BAD_SCHEMA");
            }
            let data = match &entry.mutation {
                StateMutation::Replace(_) | StateMutation::ReplaceIf { .. } => {
                    entry.payload.clone()
                }
                _ => None,
            };
            writes.push(PreparedWrite {
                mutation: Input::Json(entry.mutation.clone()),
                data,
                if_absent: false,
                expiration: None,
                encoded: None,
            });
        }
        // The final member owns the retry digest. Earlier members can retain
        // the application identifier without allocating another producer slot.
        let id = first
            .request_digest
            .strip_prefix(&digest)
            .and_then(|tail| tail.strip_prefix(':'))
            .unwrap_or(&digest)
            .to_owned();
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        {
            return Err("BAD_SCHEMA");
        }
        let tx = Transaction {
            id,
            producer,
            sequence: last.producer_seq,
            entries: writes,
            digest,
        };
        let reply = self.commit_transaction(tx, Some(&entries))?;
        if reply["outcome"] != "applied" || reply["duplicate"] != false {
            return Err("SEQUENCE_CONFLICT");
        }
        Ok(())
    }

    fn commit_transaction(
        &mut self,
        tx: Transaction,
        incoming: Option<&[JournalEntry]>,
    ) -> Result<Value> {
        if self.follower != incoming.is_some()
            || self.wal_batch
            || !self.pending_wal_installs.is_empty()
        {
            return Err("BUSY");
        }
        let lane = self.durable.clone().ok_or("UNSUPPORTED_RECEIPT")?;
        let count = tx.entries.len();
        if !(1..=64).contains(&count) {
            return Err("BAD_SCHEMA");
        }
        let last_key = tx.entries[count - 1].mutation.key().ok_or("BAD_SCHEMA")?;
        match self
            .producers
            .check(&tx.producer, tx.sequence, last_key, &tx.digest)
        {
            ProducerCheck::Duplicate(last) => {
                if lane.wal_sync_stats().synced_through < last {
                    return Err("OUTCOME_UNKNOWN");
                }
                let mut result = tx.result(last, true);
                result["cut"] = self.transaction_cut(last);
                return Ok(result);
            }
            ProducerCheck::Conflict(_) => return Err("SEQUENCE_CONFLICT"),
            ProducerCheck::OutcomeUnknown => return Err("OUTCOME_UNKNOWN"),
            ProducerCheck::New => {}
        }
        let base = self.committed_offset();
        let end = base
            .checked_add(count as u64)
            .filter(|o| *o < u64::MAX)
            .ok_or("LIMIT_EXCEEDED")?;
        let now = incoming.map_or_else(DurableLane::now_ns, |rows| rows[0].ingest_ns);
        let mut decisions = Vec::with_capacity(count);
        let mut records = Vec::with_capacity(count);
        let mut size = self.sow_len();
        let mut bytes = 0;
        for (index, write) in tx.entries.iter().enumerate() {
            let offset = base + 1 + index as u64;
            let decision = match self.stage_transaction_row(write, offset, now) {
                Ok(entry) => entry,
                Err(code) => {
                    return Ok(
                        json!({"outcome":"aborted","index":index,"code":code,"duplicate":false}),
                    )
                }
            };
            if self.state.row(&decision.key).is_some() {
                size -= 1;
            }
            size += usize::from(decision.new_doc.is_some());
            bytes += decision.entry_text.as_ref().map_or(0, |d| d.len());
            if bytes > 4 * 1024 * 1024 {
                return Err("TOO_LARGE");
            }
            // A single deduplication decision at the final offset is restored
            // by the existing producer window on replay and checkpoint install.
            let producer_id = if offset == end {
                format!("{CLIENT_PRODUCER_PREFIX}{}", tx.producer)
            } else {
                "txn".into()
            };
            let payload = decision
                .entry_text
                .as_ref()
                .map(|d| serde_json::from_str(d))
                .transpose()
                .map_err(|_| "BAD_SCHEMA")?;
            records.push(JournalEntry {
                offset,
                ingest_ns: now,
                event_ns: now,
                producer_id,
                producer_seq: tx.sequence,
                request_digest: if offset == end || tx.id == tx.digest {
                    tx.digest.clone()
                } else {
                    format!("{}:{}", tx.digest, tx.id)
                },
                mutation: decision.mutation.clone(),
                outcome: JournalOutcome::Applied { row: None },
                payload,
                prev_version: Some(decision.prev_version),
                expire_at_ns: None,
            });
            decisions.push(decision);
        }
        if incoming.is_some_and(|source| source != records) {
            return Err("REPLICA_DIVERGED");
        }
        if size > self.sow_max_keys {
            return Err("BUSY");
        }
        {
            let mut partition = crate::sync::lock_unpoisoned(&lane.partition);
            if partition.wal_sync_stats().in_flight {
                return Err("BUSY");
            }
            let installed = partition.append_transaction(&records);
            lane.note_append(&partition);
            let progress = partition.wal_receipt_progress();
            lane.publish_receipt_progress(progress.version);
            if installed.is_err() || partition.wal_sync_stats().synced_through < end {
                return Err("OUTCOME_UNKNOWN");
            }
            lane.note_written(&partition);
        }
        // Distinct keys were all prepared against the same cut. Installation
        // uses the same infallible index and delivery path as ordinary commits.
        self.transaction_spans
            .insert(end, (base + 1, Arc::from(tx.id.as_str())));
        self.commit_wake.begin_transaction();
        for decision in decisions {
            self.payloads.remove(&decision.key);
            self.install_decision(decision, None);
        }
        self.commit_wake
            .end_transaction(&self.generation, self.committed_offset());
        self.producers
            .record(&tx.producer, tx.sequence, end, last_key, &tx.digest);
        let mut result = tx.result(end, false);
        result["cut"] = self.transaction_cut(end);
        Ok(result)
    }

    fn transaction_cut(&self, offset: u64) -> Value {
        json!({"topic":self.topic_name,"generation":self.generation,"partition":"0","offset":offset.to_string()})
    }
}
