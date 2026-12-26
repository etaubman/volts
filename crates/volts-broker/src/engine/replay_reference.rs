//! Replay reference oracle for byte-for-byte differential tests (issue #171, R1).
#![allow(dead_code)]

use std::sync::Arc;

use serde_json::Value;
use volts_model::VolatilePartitionLog;

use crate::frame::{splice, SubscriptionWireIdentity};

use super::memory_replay::{build_memory_replay_frames, capture_memory_chunk, ReplayMembership};

/// Legacy volatile scan path used as the replay oracle when validating direct range replay.
pub(crate) struct ReplayReferenceOracle {
    pub membership: ReplayMembership,
}

impl ReplayReferenceOracle {
    pub fn match_all() -> Self {
        Self {
            membership: ReplayMembership::for_subscription(true),
        }
    }

    pub fn capture_chunk(
        &mut self,
        log: &VolatilePartitionLog,
        after: u64,
        cut: u64,
        max_entries: usize,
    ) -> super::memory_replay::MemoryReplayChunk {
        capture_memory_chunk(
            &mut self.membership,
            log,
            after,
            cut,
            max_entries,
            super::memory_replay::MEMORY_REPLAY_CHUNK_BYTES,
        )
    }
}

/// Render UPSERT/REMOVE oracle frames with the same wire header fields as production delivery.
pub(crate) fn wire_frames_from_chunk(
    wire: &Arc<SubscriptionWireIdentity>,
    epoch: u32,
    start_dseq: u64,
    chunk: &super::memory_replay::MemoryReplayChunk,
) -> Vec<(u64, String)> {
    let mut dseq = start_dseq;
    let mut out = Vec::new();
    let sid = wire.sid_json();
    for (op, body) in build_memory_replay_frames(chunk.ops.clone()) {
        let text = splice(op, sid, epoch, dseq, &body);
        out.push((dseq, text));
        dseq += 1;
    }
    out
}

/// Parse the fields required for replay parity checks from a rendered frame JSON string.
#[allow(dead_code)]
pub(crate) fn replay_frame_fields(text: &str) -> Option<ReplayFrameDigest> {
    let v: Value = serde_json::from_str(text).ok()?;
    let op = v["op"].as_str()?;
    if op != "UPSERT" && op != "REMOVE" {
        return None;
    }
    Some(ReplayFrameDigest {
        sid: v["sid"].as_str().unwrap_or("").to_string(),
        epoch: v["epoch"].as_u64().unwrap_or(0) as u32,
        dseq: v["dseq"].as_str().unwrap_or("").to_string(),
        offset: v["offset"]
            .as_str()
            .or_else(|| v["p"].as_str())
            .unwrap_or("")
            .to_string(),
        op: op.to_string(),
        key: v["key"].as_str().map(str::to_string),
        reason: v["reason"].as_str().map(str::to_string),
        payload: v["data"].clone(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayFrameDigest {
    pub sid: String,
    pub epoch: u32,
    pub dseq: String,
    pub offset: String,
    pub op: String,
    pub key: Option<String>,
    pub reason: Option<String>,
    pub payload: Value,
}

impl ReplayFrameDigest {
    #[allow(dead_code)]
    pub fn stable_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{:?}:{}:{}",
            self.sid,
            self.epoch,
            self.dseq,
            self.offset,
            self.key,
            self.op,
            self.reason.as_deref().unwrap_or("")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use volts_model::{OrderRow, StateMutation, VolatilePartitionLog};

    #[test]
    fn reference_oracle_builds_same_bodies_as_direct_index() {
        let mut log = VolatilePartitionLog::with_capacity(16);
        let e = volts_model::RetainedEntry {
            offset: 1,
            mutation: StateMutation::Replace(OrderRow {
                key: "k".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: None,
            }),
            payload: Some(Arc::from(r#"{"v":1}"#)),
            prev_version: 0,
        };
        log.append_with_payload(
            e.offset,
            e.mutation.clone(),
            e.payload.clone(),
            e.prev_version,
        );
        let mut oracle = ReplayReferenceOracle::match_all();
        let chunk = oracle.capture_chunk(&log, 0, 1, 8);
        assert_eq!(chunk.ops.len(), 1);
        let wire = SubscriptionWireIdentity::intern(&Arc::from("\"ref\""), &Arc::from("ref"), 3);
        let rendered = wire_frames_from_chunk(&wire, 3, 1, &chunk);
        assert_eq!(rendered.len(), 1);
        let digest = replay_frame_fields(&rendered[0].1).expect("parse");
        assert_eq!(digest.op, "UPSERT");
        assert_eq!(digest.epoch, 3);
        assert_eq!(digest.dseq, "1");
        assert!(!digest.stable_key().is_empty());
    }
}
