//! Recovery diagnostics and corruption injection for isolated test copies.
//!
//! The injection helpers modify segment files in place. Keep them away
//! from active partitions and the original backup.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;

use crate::format::wrap_record;
use crate::journal::replay_dir;
use volts_model::OwnerStore;

#[derive(Debug, Clone, serde::Serialize)]
pub struct RecoveryReport {
    pub status: String,
    pub committed_offset: u64,
    pub state_digest: String,
    pub torn_tail: bool,
    pub quarantined: bool,
}

/// Summarize a journal replay after `min_off` into an empty store. This
/// diagnostic skips checkpoints and folds scan errors into default stats,
/// so `ok` alone cannot certify a recoverable directory. For normal startup,
/// use [`crate::DurablePartition::open`] and inspect its recovery status.
pub fn recover_partition(dir: &Path, min_off: u64) -> RecoveryReport {
    let mut store = OwnerStore::default();
    let stats = replay_dir(dir, &mut store, min_off)
        .unwrap_or_else(|_| crate::journal::ReplayStats::default());
    let status = if stats.quarantined {
        "quarantined"
    } else if stats.torn_tail {
        "tolerated_torn_tail"
    } else {
        "ok"
    };
    RecoveryReport {
        status: status.into(),
        committed_offset: store.committed_offset(),
        state_digest: store.state_digest(),
        torn_tail: stats.torn_tail,
        quarantined: stats.quarantined,
    }
}

pub fn inject_torn_tail(segment: &Path) -> std::io::Result<()> {
    let mut bytes = std::fs::read(segment)?;
    if bytes.len() > 60 {
        bytes.truncate(bytes.len() - 10);
    }
    std::fs::write(segment, bytes)
}

pub fn inject_interior_bad_checksum(segment: &Path, at: usize) -> std::io::Result<()> {
    let mut bytes = std::fs::read(segment)?;
    if at + 4 < bytes.len() {
        bytes[at] ^= 0xff;
    }
    std::fs::write(segment, bytes)
}

pub fn append_partial_record(segment: &Path) -> std::io::Result<()> {
    let mut file = OpenOptions::new().append(true).open(segment)?;
    // Declared length 8 but missing payload tail + CRC (interrupted write).
    file.write_all(&[0x08, 0x00, 0x00, 0x00, 0xAA, 0xBB, 0xCC, 0xDD])?;
    Ok(())
}

pub fn golden_append_noise(segment: &Path, payload: &[u8]) -> std::io::Result<()> {
    let frame = wrap_record(payload);
    let mut file = OpenOptions::new().append(true).open(segment)?;
    file.write_all(&frame)?;
    Ok(())
}

pub fn append_bad_checksum_frame(segment: &Path) -> std::io::Result<()> {
    let mut frame = wrap_record(b"{\"corrupt\":true}");
    if let Some(b) = frame.last_mut() {
        *b ^= 0xff;
    }
    let mut file = OpenOptions::new().append(true).open(segment)?;
    file.write_all(&frame)?;
    Ok(())
}
