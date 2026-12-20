//! Deterministic crash injection via `VOLTS_FAILPOINT`.

use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailPoint {
    BeforeAppend,
    AfterAppend,
    BeforeSync,
    AfterSync,
    BeforePublish,
    AfterPublish,
    BeforeCheckpoint,
    AfterCheckpoint,
    BeforeCheckpointRename,
    AfterCheckpointRename,
    BeforeSegmentRotate,
    AfterSegmentRotate,
}

impl FailPoint {
    pub fn all() -> &'static [FailPoint] {
        &[
            FailPoint::BeforeAppend,
            FailPoint::AfterAppend,
            FailPoint::BeforeSync,
            FailPoint::AfterSync,
            FailPoint::BeforePublish,
            FailPoint::AfterPublish,
            FailPoint::BeforeCheckpoint,
            FailPoint::AfterCheckpoint,
            FailPoint::BeforeCheckpointRename,
            FailPoint::AfterCheckpointRename,
            FailPoint::BeforeSegmentRotate,
            FailPoint::AfterSegmentRotate,
        ]
    }

    pub fn name(self) -> &'static str {
        match self {
            FailPoint::BeforeAppend => "before_append",
            FailPoint::AfterAppend => "after_append",
            FailPoint::BeforeSync => "before_sync",
            FailPoint::AfterSync => "after_sync",
            FailPoint::BeforePublish => "before_publish",
            FailPoint::AfterPublish => "after_publish",
            FailPoint::BeforeCheckpoint => "before_checkpoint",
            FailPoint::AfterCheckpoint => "after_checkpoint",
            FailPoint::BeforeCheckpointRename => "before_checkpoint_rename",
            FailPoint::AfterCheckpointRename => "after_checkpoint_rename",
            FailPoint::BeforeSegmentRotate => "before_segment_rotate",
            FailPoint::AfterSegmentRotate => "after_segment_rotate",
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("failpoint simulated crash at {0:?}")]
pub struct FailPointCrash(pub FailPoint);

static FAILPOINT_ARMED: AtomicBool = AtomicBool::new(false);
static FAILPOINT_NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn arm_failpoint(name: &str) {
    let _ = FAILPOINT_NAME.set(name.to_string());
    FAILPOINT_ARMED.store(true, Ordering::SeqCst);
}

pub fn disarm_failpoint() {
    FAILPOINT_ARMED.store(false, Ordering::SeqCst);
}

pub fn active_failpoint_from_env() -> Option<String> {
    std::env::var("VOLTS_FAILPOINT").ok()
}

pub fn check(point: FailPoint) -> Result<(), FailPointCrash> {
    if !FAILPOINT_ARMED.load(Ordering::SeqCst) {
        if let Ok(env) = std::env::var("VOLTS_FAILPOINT") {
            if env == point.name() {
                return Err(FailPointCrash(point));
            }
        }
        return Ok(());
    }
    if FAILPOINT_NAME.get().is_some_and(|n| n == point.name()) {
        return Err(FailPointCrash(point));
    }
    Ok(())
}
