use super::*;
use crate::engine::{transaction::Transaction, PreparedWrite};
use serde::Deserialize;
use std::collections::HashSet;

pub(super) const CAP: &str = "dx_txn_v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Envelope {
    op: String,
    rid: String,
    topic: String,
    producer_id: String,
    producer_seq: String,
    txn_id: String,
    receipt: String,
    entries: Vec<Item>,
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Item {
    Put {
        key: String,
        data: Value,
        expected_version: Option<String>,
    },
    Patch {
        key: String,
        base_version: String,
        ops: Vec<PatchOp>,
        expected_version: Option<String>,
    },
    Delete {
        key: String,
        expected_version: Option<String>,
    },
}

fn number(digits: &str) -> Result<u64, Fault> {
    ensure(
        !digits.is_empty()
            && digits.len() <= 20
            && digits.bytes().all(|c| c.is_ascii_digit())
            && (digits == "0" || !digits.starts_with('0')),
    )?;
    digits.parse().map_err(|_| BAD)
}

fn expected(raw: Option<String>) -> Result<Option<u64>, Fault> {
    raw.as_deref().map(number).transpose()
}

impl Session {
    pub(super) async fn dx_transaction(&mut self, req: Value, rid: &str) -> Result<(), Fault> {
        ensure(self.state.transactions && self.active)?;
        let topic = string(&req["topic"], 128)?.to_owned();
        self.flush_publish_barrier().await;
        if self.broken {
            return Err("UNAVAILABLE");
        }
        if let Some(denial) = self
            .not_leader(rid)
            .or_else(|| self.replica_write(rid))
            .or_else(|| self.auth_denial(Action::Write, &topic, rid, None))
        {
            self.feed_value(&denial).await;
            return Ok(());
        }
        if self.state.disk_pressure.load(Ordering::Relaxed) {
            return Err("DISK_PRESSURE");
        }
        let revision = self.state.auth.revision();
        let digest = Transaction::identity(&req);
        let frame: Envelope = serde_json::from_value(req).map_err(|_| BAD)?;
        ensure(
            frame.op == "TRANSACT"
                && frame.rid == rid
                && frame.topic == topic
                && (1..=64).contains(&frame.entries.len()),
        )?;
        for id in [&frame.producer_id, &frame.txn_id] {
            ensure(
                !id.is_empty()
                    && id.len() <= 128
                    && id
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c)),
            )?;
        }
        let sequence = number(&frame.producer_seq)?;
        ensure(sequence > 0)?;
        match frame.receipt.as_str() {
            "memory" | "journaled" | "local-durable" => {}
            "replica-written" | "quorum-durable" => return Err("UNSUPPORTED_RECEIPT"),
            _ => return Err(BAD),
        }
        let mut keys = HashSet::new();
        let mut entries = Vec::with_capacity(frame.entries.len());
        for entry in frame.entries {
            let key = match &entry {
                Item::Put { key, .. } | Item::Delete { key, .. } | Item::Patch { key, .. } => key,
            };
            ensure(!key.is_empty() && key.len() <= 256 && keys.insert(key.clone()))?;
            let write = match entry {
                Item::Put {
                    key,
                    data,
                    expected_version,
                } => {
                    ensure(data.is_object())?;
                    self.state
                        .safety
                        .check_document_prepared(&topic, &key, &data)?;
                    PreparedWrite::publish(
                        key,
                        Some(data),
                        false,
                        expected(expected_version)?,
                        None,
                    )
                    .map_err(|_| BAD)?
                }
                Item::Delete {
                    key,
                    expected_version,
                } => PreparedWrite::publish(key, None, true, expected(expected_version)?, None)
                    .map_err(|_| BAD)?,
                Item::Patch {
                    key,
                    base_version,
                    ops,
                    expected_version,
                } => {
                    ensure((1..=128).contains(&ops.len()))?;
                    PreparedWrite::patch(
                        key,
                        number(&base_version)?,
                        ops,
                        expected(expected_version)?,
                    )
                }
            };
            entries.push(write);
        }
        let Some(shared) = self.engine_or_reply(&topic, rid).await else {
            return Ok(());
        };
        let tx = Transaction {
            id: frame.txn_id.clone(),
            producer: frame.producer_id,
            sequence,
            entries,
            digest,
        };
        let mut owner = shared.write_owned().await;
        if self.state.auth.revision() != revision {
            return Err("POLICY_CHANGED");
        }
        let generation = owner.generation.clone();
        // Keep the exclusive owner through fsync and installation. A disconnected
        // caller cannot cancel a journal operation that may have reached disk.
        let mut reply = tokio::task::spawn_blocking(move || owner.transact(tx))
            .await
            .map_err(|_| "OUTCOME_UNKNOWN")??;
        reply["op"] = json!("TXN_RESULT");
        reply["rid"] = json!(rid);
        reply["txnId"] = json!(frame.txn_id);
        reply["topic"] = json!(topic);
        reply["generation"] = json!(generation);
        if let Some(cut) = reply.get_mut("cut") {
            cut["topic"] = json!(topic);
        }
        self.feed_value(&reply).await;
        Ok(())
    }
}
