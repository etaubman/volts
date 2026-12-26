//! Client-side replay boundary parsing and validation for the stress benchmark.

use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplayBoundaryKind {
    Snapshot,
    Replay,
}

pub(crate) fn boundary_from_subscribe_extra(extra: &Value) -> ReplayBoundaryKind {
    if extra.get("bookmark").is_some() {
        ReplayBoundaryKind::Replay
    } else {
        ReplayBoundaryKind::Snapshot
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedControl {
    pub op: String,
    pub sid: Option<String>,
}

pub(crate) fn parse_control(text: &str) -> Option<ParsedControl> {
    let v: Value = serde_json::from_str(text).ok()?;
    let op = v.get("op")?.as_str()?.to_string();
    let sid = v.get("sid").and_then(|s| s.as_str()).map(str::to_string);
    Some(ParsedControl { op, sid })
}

pub(crate) fn is_heartbeat_op(op: &str) -> bool {
    matches!(op, "PING" | "PONG" | "HEARTBEAT")
}

pub(crate) fn through_cut(text: &str) -> Option<u64> {
    let v: Value = serde_json::from_str(text).ok()?;
    v.pointer("/through/0")
        .and_then(|t| t.as_str())
        .and_then(|s| s.parse().ok())
}

/// Classify one inbound text frame while reading toward the subscribe boundary.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SubscribeFrame {
    /// Not for this subscription (or ignorable control without `sid`).
    Skip,
    Heartbeat,
    Error(String),
    Rows(String),
    ReplayData(String),
    End {
        frame: String,
        cut: u64,
    },
}

pub(crate) fn classify_subscribe_frame(
    boundary: ReplayBoundaryKind,
    sid: &str,
    text: String,
) -> SubscribeFrame {
    let Some(parsed) = parse_control(&text) else {
        return SubscribeFrame::Skip;
    };
    if let Some(frame_sid) = &parsed.sid {
        if frame_sid != sid {
            return SubscribeFrame::Skip;
        }
    } else if is_heartbeat_op(&parsed.op) {
        return SubscribeFrame::Heartbeat;
    } else {
        return SubscribeFrame::Skip;
    }

    match parsed.op.as_str() {
        "ERROR" => SubscribeFrame::Error(text),
        "ROWS" => SubscribeFrame::Rows(text),
        "UPSERT" | "REMOVE" => SubscribeFrame::ReplayData(text),
        "SNAPSHOT_END" => {
            if boundary == ReplayBoundaryKind::Replay {
                SubscribeFrame::Error(
                    "bookmark replay got SNAPSHOT_END instead of REPLAY_END".into(),
                )
            } else {
                let cut = through_cut(&text).unwrap_or(0);
                SubscribeFrame::End { frame: text, cut }
            }
        }
        "REPLAY_END" => {
            let cut = through_cut(&text).unwrap_or(0);
            SubscribeFrame::End { frame: text, cut }
        }
        _ if is_heartbeat_op(&parsed.op) => SubscribeFrame::Heartbeat,
        _ => SubscribeFrame::Skip,
    }
}

/// Validate the terminal `REPLAY_END` frame for bookmark replay verification.
pub(crate) fn validate_replay_end(
    frame_text: &str,
    expected_sid: &str,
    cut: u64,
    expected_count: u64,
    rows_frames: u64,
    pre_end_replay_frames: u64,
    pre_end_entries: u64,
) -> Result<(), String> {
    let v: Value =
        serde_json::from_str(frame_text).map_err(|e| format!("REPLAY_END not valid JSON: {e}"))?;
    let op = v.get("op").and_then(|o| o.as_str()).unwrap_or("");
    if op == "SNAPSHOT_END" {
        return Err("bookmark replay got SNAPSHOT_END instead of REPLAY_END".into());
    }
    if op != "REPLAY_END" {
        return Err(format!("expected REPLAY_END, got op={op:?}"));
    }
    if rows_frames != 0 {
        return Err(format!(
            "REPLAY_END boundary arrived with {rows_frames} ROWS frame(s) (expected 0)"
        ));
    }
    let sid = v.get("sid").and_then(|s| s.as_str()).unwrap_or("");
    if sid != expected_sid {
        return Err(format!(
            "REPLAY_END sid {sid:?} != expected {expected_sid:?}"
        ));
    }
    let through = v
        .pointer("/through/0")
        .and_then(|t| t.as_str())
        .unwrap_or("");
    if through != cut.to_string() {
        return Err(format!(
            "REPLAY_END through[0]={through:?} != expected cut {cut}"
        ));
    }
    let count = v.get("count").and_then(|c| c.as_str()).unwrap_or("");
    if count != expected_count.to_string() {
        return Err(format!(
            "REPLAY_END count={count:?} != expected {expected_count}"
        ));
    }
    if pre_end_replay_frames != expected_count {
        return Err(format!(
            "pre-END replay frames {pre_end_replay_frames} != expected {expected_count}"
        ));
    }
    if pre_end_entries != expected_count {
        return Err(format!(
            "pre-END UPSERT/REMOVE count {pre_end_entries} != expected {expected_count}"
        ));
    }
    Ok(())
}

/// After a validated `REPLAY_END`, classify tail frames (quiescent bookmark replays).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PostEndFrame {
    None,
    Heartbeat,
    Upsert,
    Other(String),
}

pub(crate) fn classify_post_end_frame(text: &str, sid: &str) -> PostEndFrame {
    let Some(parsed) = parse_control(text) else {
        return PostEndFrame::Other("non-JSON text frame".into());
    };
    if let Some(frame_sid) = &parsed.sid {
        if frame_sid != sid {
            return PostEndFrame::None;
        }
    } else if is_heartbeat_op(&parsed.op) {
        return PostEndFrame::Heartbeat;
    } else {
        return PostEndFrame::None;
    }
    if is_heartbeat_op(&parsed.op) {
        PostEndFrame::Heartbeat
    } else if matches!(parsed.op.as_str(), "UPSERT" | "REMOVE") {
        PostEndFrame::Upsert
    } else {
        PostEndFrame::Other(format!("op={}", parsed.op))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn upsert(sid: &str, offset: u64, payload: &str) -> String {
        json!({
            "op": "UPSERT",
            "sid": sid,
            "offset": offset.to_string(),
            "data": payload,
        })
        .to_string()
    }

    fn replay_end(sid: &str, through: u64, count: u64) -> String {
        json!({
            "op": "REPLAY_END",
            "sid": sid,
            "through": {"0": through.to_string()},
            "count": count.to_string(),
            "epoch": 1,
            "dseq": "9",
        })
        .to_string()
    }

    fn snapshot_end(sid: &str, through: u64) -> String {
        json!({
            "op": "SNAPSHOT_END",
            "sid": sid,
            "through": {"0": through.to_string()},
            "rows_frames": "0",
        })
        .to_string()
    }

    #[test]
    fn early_replay_end_then_late_upsert_fails_validation() {
        let sid = "s1";
        let end = replay_end(sid, 2, 1);
        validate_replay_end(&end, sid, 2, 1, 0, 1, 1).expect("valid end");
        let late = upsert(sid, 3, "late");
        assert!(matches!(
            classify_post_end_frame(&late, sid),
            PostEndFrame::Upsert
        ));
    }

    #[test]
    fn wrong_sid_substring_not_accepted() {
        let sid = "catchup";
        let wrong = replay_end("catchup-extra", 2, 1);
        assert_eq!(
            validate_replay_end(&wrong, sid, 2, 1, 0, 1, 1),
            Err("REPLAY_END sid \"catchup-extra\" != expected \"catchup\"".into())
        );
        let frame = classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, wrong);
        assert_eq!(frame, SubscribeFrame::Skip);
    }

    #[test]
    fn snapshot_end_instead_of_replay_fails() {
        let sid = "bm";
        let snap = snapshot_end(sid, 5);
        assert_eq!(
            classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, snap.clone()),
            SubscribeFrame::Error("bookmark replay got SNAPSHOT_END instead of REPLAY_END".into())
        );
        assert!(validate_replay_end(&snap, sid, 5, 0, 0, 0, 0).is_err());
    }

    #[test]
    fn control_strings_inside_payload_do_not_corrupt_boundary() {
        let sid = "s1";
        let poisoned = upsert(
            sid,
            1,
            r#"note":"REPLAY_END","op":"UPSERT","junk":"SNAPSHOT_END"#,
        );
        assert!(matches!(
            classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, poisoned),
            SubscribeFrame::ReplayData(_)
        ));
        let end = replay_end(sid, 1, 1);
        assert!(matches!(
            classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, end),
            SubscribeFrame::End { .. }
        ));
    }

    #[test]
    fn missing_record_and_count_mismatch_fail() {
        let sid = "s1";
        let end = replay_end(sid, 10, 3);
        assert_eq!(
            validate_replay_end(&end, sid, 10, 3, 0, 2, 2),
            Err("pre-END replay frames 2 != expected 3".into())
        );
        assert_eq!(
            validate_replay_end(&end, sid, 10, 3, 0, 3, 2),
            Err("pre-END UPSERT/REMOVE count 2 != expected 3".into())
        );
        assert_eq!(
            validate_replay_end(&end, sid, 9, 3, 0, 3, 3),
            Err("REPLAY_END through[0]=\"10\" != expected cut 9".into())
        );
    }

    #[test]
    fn valid_quiescent_replay_passes() {
        let sid = "bookmark.replay.memory-0";
        let mut frames = 0u64;
        let mut entries = 0u64;
        for o in 1..=3 {
            match classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, upsert(sid, o, "x")) {
                SubscribeFrame::ReplayData(_) => {
                    frames += 1;
                    entries += 1;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        let end = replay_end(sid, 3, 3);
        let SubscribeFrame::End { frame, cut } =
            classify_subscribe_frame(ReplayBoundaryKind::Replay, sid, end)
        else {
            panic!("expected End");
        };
        assert_eq!(cut, 3);
        validate_replay_end(&frame, sid, 3, 3, 0, frames, entries).expect("clean replay");
        assert_eq!(
            classify_post_end_frame(r#"{"op":"PING"}"#, sid),
            PostEndFrame::Heartbeat
        );
    }
}
