//! Live SOW snapshot + delta framing for AI agent state topics (`snapshot_live` consumers).

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One logical frame in an AI SOW live stream (broker may map these to wire `ROWS` / deltas).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SowStreamFrame {
    SnapshotBegin {
        topic: String,
        row_count: u64,
        snapshot_seq: u64,
    },
    SnapshotRow {
        key: String,
        version: u64,
        payload: Value,
    },
    SnapshotEnd {
        topic: String,
        snapshot_seq: u64,
        resume_offset: u64,
    },
    Delta {
        topic: String,
        offset: u64,
        key: String,
        upsert: bool,
        payload: Option<Value>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowRow {
    pub key: String,
    pub version: u64,
    pub payload: Value,
}

/// Build ordered snapshot frames from the current SOW image.
pub fn build_snapshot_stream(
    topic: &str,
    rows: &[SowRow],
    snapshot_seq: u64,
    resume_offset: u64,
) -> Vec<SowStreamFrame> {
    let mut frames = Vec::with_capacity(rows.len() + 2);
    frames.push(SowStreamFrame::SnapshotBegin {
        topic: topic.to_string(),
        row_count: rows.len() as u64,
        snapshot_seq,
    });
    for row in rows {
        frames.push(SowStreamFrame::SnapshotRow {
            key: row.key.clone(),
            version: row.version,
            payload: row.payload.clone(),
        });
    }
    frames.push(SowStreamFrame::SnapshotEnd {
        topic: topic.to_string(),
        snapshot_seq,
        resume_offset,
    });
    frames
}

/// Hydrated client-side state plus the offset to resume live deltas from.
#[derive(Debug, Default)]
pub struct SowHydratedState {
    pub rows: std::collections::BTreeMap<String, Value>,
    pub resume_offset: u64,
}

/// Apply a live stream frame to an in-memory hydration buffer.
pub fn apply_stream_frame(state: &mut SowHydratedState, frame: &SowStreamFrame) {
    match frame {
        SowStreamFrame::SnapshotBegin { .. } => {
            state.rows.clear();
        }
        SowStreamFrame::SnapshotRow { key, payload, .. } => {
            state.rows.insert(key.clone(), payload.clone());
        }
        SowStreamFrame::SnapshotEnd { resume_offset, .. } => {
            state.resume_offset = *resume_offset;
        }
        SowStreamFrame::Delta {
            key,
            upsert,
            payload,
            offset,
            ..
        } => {
            if *upsert {
                if let Some(p) = payload {
                    state.rows.insert(key.clone(), p.clone());
                }
            } else {
                state.rows.remove(key);
            }
            state.resume_offset = state.resume_offset.max(*offset);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn snapshot_then_delta_hydrates() {
        let rows = vec![SowRow {
            key: "k1".into(),
            version: 1,
            payload: json!({"v": 1}),
        }];
        let frames = build_snapshot_stream("agent.proposals", &rows, 1, 10);
        let mut state = SowHydratedState::default();
        for f in &frames {
            apply_stream_frame(&mut state, f);
        }
        assert_eq!(state.resume_offset, 10);
        assert_eq!(state.rows.get("k1").unwrap()["v"], 1);

        apply_stream_frame(
            &mut state,
            &SowStreamFrame::Delta {
                topic: "agent.proposals".into(),
                offset: 11,
                key: "k1".into(),
                upsert: true,
                payload: Some(json!({"v": 2})),
            },
        );
        assert_eq!(state.rows.get("k1").unwrap()["v"], 2);
    }
}
