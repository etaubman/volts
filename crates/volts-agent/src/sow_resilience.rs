//! SOW snapshot + delta catch-up invariants under replay storms and split-brain reconnect.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::sow_live_stream::{apply_stream_frame, SowHydratedState, SowStreamFrame};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SowResilienceError {
    #[error("duplicate delta offset {0}")]
    DuplicateOffset(u64),
    #[error("non-monotonic delta offset {prev} then {next}")]
    NonMonotonicOffset { prev: u64, next: u64 },
    #[error("snapshot sequence regression {prev} -> {next}")]
    SnapshotRegression { prev: u64, next: u64 },
    #[error("delta before snapshot completed")]
    DeltaBeforeSnapshot,
    #[error("topic mismatch {expected} vs {got}")]
    TopicMismatch { expected: String, got: String },
}

#[derive(Debug, Default)]
pub struct SowCatchUpState {
    hydrated: SowHydratedState,
    last_delta_offset: Option<u64>,
    snapshot_seq: Option<u64>,
    snapshot_open: bool,
    topic: Option<String>,
    pub frames_applied: u64,
    pub frames_dropped_duplicate: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowCatchUpReport {
    pub applied: u64,
    pub dropped_duplicate: u64,
    pub resume_offset: u64,
    pub row_count: usize,
}

/// Apply frames from a reconnect burst; enforces monotonic offsets and snapshot ordering.
pub fn apply_catch_up_frames(
    state: &mut SowCatchUpState,
    frames: &[SowStreamFrame],
) -> Result<SowCatchUpReport, SowResilienceError> {
    for frame in frames {
        match frame {
            SowStreamFrame::SnapshotBegin {
                topic,
                snapshot_seq,
                ..
            } => {
                if let Some(prev) = state.snapshot_seq {
                    if *snapshot_seq < prev {
                        return Err(SowResilienceError::SnapshotRegression {
                            prev,
                            next: *snapshot_seq,
                        });
                    }
                }
                if let Some(expect) = &state.topic {
                    if expect != topic {
                        return Err(SowResilienceError::TopicMismatch {
                            expected: expect.clone(),
                            got: topic.clone(),
                        });
                    }
                } else {
                    state.topic = Some(topic.clone());
                }
                state.snapshot_seq = Some(*snapshot_seq);
                state.snapshot_open = true;
                state.last_delta_offset = None;
            }
            SowStreamFrame::Delta { offset, topic, .. } => {
                if state.snapshot_open {
                    return Err(SowResilienceError::DeltaBeforeSnapshot);
                }
                if let Some(expect) = &state.topic {
                    if expect != topic {
                        return Err(SowResilienceError::TopicMismatch {
                            expected: expect.clone(),
                            got: topic.clone(),
                        });
                    }
                }
                if let Some(prev) = state.last_delta_offset {
                    if *offset == prev {
                        state.frames_dropped_duplicate += 1;
                        continue;
                    }
                    if *offset < prev {
                        return Err(SowResilienceError::NonMonotonicOffset {
                            prev,
                            next: *offset,
                        });
                    }
                }
                state.last_delta_offset = Some(*offset);
            }
            SowStreamFrame::SnapshotEnd { .. } => {
                state.snapshot_open = false;
            }
            _ => {}
        }
        apply_stream_frame(&mut state.hydrated, frame);
        state.frames_applied += 1;
    }
    Ok(SowCatchUpReport {
        applied: state.frames_applied,
        dropped_duplicate: state.frames_dropped_duplicate,
        resume_offset: state.hydrated.resume_offset,
        row_count: state.hydrated.rows.len(),
    })
}

/// Merge two catch-up buffers after split-brain: keep the higher snapshot_seq winner.
pub fn merge_split_brain(left: &SowCatchUpState, right: &SowCatchUpState) -> SowCatchUpState {
    let pick_left = match (left.snapshot_seq, right.snapshot_seq) {
        (Some(a), Some(b)) => a >= b,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => left.hydrated.resume_offset >= right.hydrated.resume_offset,
    };
    if pick_left {
        left.clone_state()
    } else {
        right.clone_state()
    }
}

impl SowCatchUpState {
    fn clone_state(&self) -> Self {
        Self {
            hydrated: SowHydratedState {
                rows: self.hydrated.rows.clone(),
                resume_offset: self.hydrated.resume_offset,
            },
            last_delta_offset: self.last_delta_offset,
            snapshot_seq: self.snapshot_seq,
            snapshot_open: self.snapshot_open,
            topic: self.topic.clone(),
            frames_applied: self.frames_applied,
            frames_dropped_duplicate: self.frames_dropped_duplicate,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sow_live_stream::{build_snapshot_stream, SowRow};
    use serde_json::json;

    #[test]
    fn replay_storm_dedupes_identical_offsets() {
        let rows = vec![SowRow {
            key: "k".into(),
            version: 1,
            payload: json!({}),
        }];
        let mut frames = build_snapshot_stream("agent.proposals", &rows, 1, 5);
        frames.push(SowStreamFrame::Delta {
            topic: "agent.proposals".into(),
            offset: 6,
            key: "k".into(),
            upsert: true,
            payload: Some(json!({"v": 2})),
        });
        frames.push(SowStreamFrame::Delta {
            topic: "agent.proposals".into(),
            offset: 6,
            key: "k".into(),
            upsert: true,
            payload: Some(json!({"v": 3})),
        });
        let mut st = SowCatchUpState::default();
        let report = apply_catch_up_frames(&mut st, &frames).expect("ok");
        assert_eq!(report.dropped_duplicate, 1);
    }

    #[test]
    fn rejects_regressing_snapshot_seq() {
        let rows: Vec<SowRow> = vec![];
        let f1 = build_snapshot_stream("agent.proposals", &rows, 2, 0);
        let f2 = build_snapshot_stream("agent.proposals", &rows, 1, 0);
        let mut st = SowCatchUpState::default();
        apply_catch_up_frames(&mut st, &f1).unwrap();
        assert!(matches!(
            apply_catch_up_frames(&mut st, &f2),
            Err(SowResilienceError::SnapshotRegression { .. })
        ));
    }
}
