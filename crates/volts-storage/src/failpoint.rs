//! Deterministic crash injection via `VOLTS_FAILPOINT`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;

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
static ENV_FAILPOINT: RwLock<Option<Option<String>>> = RwLock::new(None);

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

/// Re-read `VOLTS_FAILPOINT` from the environment (tests that mutate it in-process).
pub fn reload_env_failpoint() {
    *ENV_FAILPOINT.write().expect("failpoint env lock") =
        Some(std::env::var("VOLTS_FAILPOINT").ok());
}

fn cached_env_failpoint() -> Option<String> {
    if let Some(inner) = ENV_FAILPOINT.read().expect("failpoint env lock").as_ref() {
        return inner.clone();
    }
    let value = std::env::var("VOLTS_FAILPOINT").ok();
    *ENV_FAILPOINT.write().expect("failpoint env lock") = Some(value.clone());
    value
}

pub fn check(point: FailPoint) -> Result<(), FailPointCrash> {
    if FAILPOINT_ARMED.load(Ordering::SeqCst) {
        if FAILPOINT_NAME.get().is_some_and(|n| n == point.name()) {
            return Err(FailPointCrash(point));
        }
        return Ok(());
    }
    if cached_env_failpoint().as_deref() == Some(point.name()) {
        return Err(FailPointCrash(point));
    }
    Ok(())
}
