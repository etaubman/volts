//! Deterministic crash injection via `VOLTS_FAILPOINT`.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FailPoint {
    BeforeAppend = 0,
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
    BeforeNativeActivation,
    AfterNativeActivation,
    AfterNativeWrite,
    BeforeNativeLedger,
    AfterNativeLedger,
    BeforeNativeAck,
}

impl FailPoint {
    /// The original R2 schedule used by the v17 gate.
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

    /// Extra boundaries reachable only on a native writer.
    pub fn native_only() -> &'static [FailPoint] {
        &[
            FailPoint::BeforeNativeActivation,
            FailPoint::AfterNativeActivation,
            FailPoint::AfterNativeWrite,
            FailPoint::BeforeNativeLedger,
            FailPoint::AfterNativeLedger,
            FailPoint::BeforeNativeAck,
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
            FailPoint::BeforeNativeActivation => "before_native_activation",
            FailPoint::AfterNativeActivation => "after_native_activation",
            FailPoint::AfterNativeWrite => "after_native_write",
            FailPoint::BeforeNativeLedger => "before_native_ledger",
            FailPoint::AfterNativeLedger => "after_native_ledger",
            FailPoint::BeforeNativeAck => "before_native_ack",
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("failpoint simulated crash at {0:?}")]
pub struct FailPointCrash(pub FailPoint);

const UNINITIALIZED: u8 = u8::MAX;
const DISABLED: u8 = u8::MAX - 1;

static FAILPOINT_ARMED: AtomicBool = AtomicBool::new(false);
static FAILPOINT_NAME: OnceLock<String> = OnceLock::new();
static ENV_FAILPOINT: AtomicU8 = AtomicU8::new(UNINITIALIZED);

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

fn read_env_tag() -> u8 {
    let Some(name) = std::env::var("VOLTS_FAILPOINT").ok() else {
        return DISABLED;
    };
    for point in FailPoint::all().iter().chain(FailPoint::native_only()) {
        if point.name() == name {
            return (*point) as u8;
        }
    }
    DISABLED
}

/// Re-read `VOLTS_FAILPOINT` from the environment (tests that mutate it in-process).
pub fn reload_env_failpoint() {
    ENV_FAILPOINT.store(read_env_tag(), Ordering::Release);
}

#[cold]
fn initialize_env_tag() -> u8 {
    let tag = read_env_tag();
    match ENV_FAILPOINT.compare_exchange(UNINITIALIZED, tag, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => tag,
        Err(current) => current,
    }
}

fn cached_env_tag() -> u8 {
    let tag = ENV_FAILPOINT.load(Ordering::Acquire);
    if tag == UNINITIALIZED {
        return initialize_env_tag();
    }
    tag
}

pub fn check(point: FailPoint) -> Result<(), FailPointCrash> {
    #[cfg(test)]
    crate::faults::hit(point.name()).expect("use I/O sites for errors");
    if FAILPOINT_ARMED.load(Ordering::SeqCst) {
        if FAILPOINT_NAME.get().is_some_and(|n| n == point.name()) {
            return Err(FailPointCrash(point));
        }
        return Ok(());
    }
    if cached_env_tag() == point as u8 {
        return Err(FailPointCrash(point));
    }
    Ok(())
}

/// Only the selected partition stops. The parent waits for the marker
/// and kills this disposable process without running shutdown handlers.
#[cfg(feature = "strict-crash-tests")]
pub fn crash_boundary(partition_dir: &std::path::Path, boundary: &str) {
    if std::env::var("VOLTS_TEST_BOUNDARY").as_deref() != Ok(boundary) {
        return;
    }
    let Some(root) = std::env::var_os("VOLTS_TEST_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    if partition_dir != root.join("partition") {
        return;
    }
    std::fs::File::create_new(root.join(boundary)).expect("signal crash boundary");
    loop {
        std::thread::park();
    }
}
