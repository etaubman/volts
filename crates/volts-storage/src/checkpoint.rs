//! Checkpoint serialize, validate, atomic install.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use volts_model::OwnerStore;

use crate::failpoint::{check, FailPoint};
use crate::format::{
    crc32c, FormatError, Manifest, SnapshotFooter, FORMAT_VERSION, MAGIC_SNAPSHOT,
};
use crate::journal::JournalError;
use crate::producer::ProducerLedger;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotBody {
    pub cut_offset: u64,
    pub store: OwnerStore,
    pub producer_high_water: Vec<(String, u64)>,
}

pub fn write_checkpoint(
    dir: &Path,
    store: &OwnerStore,
    ledger: &ProducerLedger,
    cut: u64,
) -> Result<PathBuf, JournalError> {
    check(FailPoint::BeforeCheckpoint)?;
    let tmp = dir.join(format!(".checkpoint-{cut}.tmp"));
    let final_name = format!("checkpoint-{cut}.snap");
    let final_path = dir.join(&final_name);
    let body = SnapshotBody {
        cut_offset: cut,
        store: store.clone(),
        producer_high_water: ledger
            .export_high_water()
            .into_iter()
            .map(|(k, v)| {
                (
                    format!("{}:{}:{}", k.producer_id, k.session_epoch, k.sequence),
                    v,
                )
            })
            .collect(),
    };
    let payload = serde_json::to_vec(&body).map_err(|e| JournalError::Other(e.to_string()))?;
    let digest = store.state_digest();
    let footer = SnapshotFooter {
        cut_offset: cut,
        row_count: store.primary.len() as u64,
        digest: digest.clone(),
        footer_crc: 0,
    };
    let footer_bytes =
        serde_json::to_vec(&footer).map_err(|e| JournalError::Other(e.to_string()))?;
    let footer_crc = crc32c(&footer_bytes);
    let footer = SnapshotFooter {
        footer_crc,
        ..footer
    };
    let footer_buf = serde_json::to_vec(&footer).map_err(|e| JournalError::Other(e.to_string()))?;
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(&MAGIC_SNAPSHOT)?;
    file.write_all(&(FORMAT_VERSION).to_le_bytes())?;
    file.write_all(&(payload.len() as u64).to_le_bytes())?;
    file.write_all(&payload)?;
    file.write_all(&footer_buf)?;
    file.sync_all()?;
    check(FailPoint::AfterCheckpoint)?;
    check(FailPoint::BeforeCheckpointRename)?;
    std::fs::rename(&tmp, &final_path)?;
    let parent = dir.to_path_buf();
    if let Some(p) = parent.parent() {
        File::open(p)?.sync_all().ok();
    }
    check(FailPoint::AfterCheckpointRename)?;
    Ok(final_path)
}

/// Remove older `checkpoint-*.snap` files, keeping the `retain` newest by cut offset.
pub fn prune_checkpoints(dir: &Path, retain: usize) -> Result<(), JournalError> {
    if retain == 0 {
        return Ok(());
    }
    let mut checkpoints: Vec<(u64, PathBuf)> = Vec::new();
    for ent in std::fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name().to_string_lossy().into_owned();
        if let Some(off) = name
            .strip_prefix("checkpoint-")
            .and_then(|s| s.strip_suffix(".snap"))
            .and_then(|s| s.parse().ok())
        {
            checkpoints.push((off, ent.path()));
        }
    }
    checkpoints.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, path) in checkpoints.into_iter().skip(retain) {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

/// Count `checkpoint-*.snap` files in a partition directory (for tests and diagnostics).
pub fn count_checkpoints(dir: &Path) -> std::io::Result<usize> {
    let mut n = 0usize;
    for ent in std::fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name().to_string_lossy().into_owned();
        if name.starts_with("checkpoint-") && name.ends_with(".snap") {
            n += 1;
        }
    }
    Ok(n)
}

fn checkpoint_offset_from_name(name: &str) -> Option<u64> {
    name.strip_prefix("checkpoint-")
        .and_then(|s| s.strip_suffix(".snap"))
        .and_then(|s| s.parse().ok())
}

pub fn load_checkpoint(path: &Path) -> Result<SnapshotBody, JournalError> {
    let mut file = File::open(path)?;
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic)?;
    if magic != MAGIC_SNAPSHOT {
        return Err(FormatError::Magic.into());
    }
    let mut ver = [0u8; 4];
    file.read_exact(&mut ver)?;
    if u32::from_le_bytes(ver) != FORMAT_VERSION {
        return Err(FormatError::Version.into());
    }
    let mut len_buf = [0u8; 8];
    file.read_exact(&mut len_buf)?;
    let len = u64::from_le_bytes(len_buf) as usize;
    let mut payload = vec![0u8; len];
    file.read_exact(&mut payload)?;
    let body: SnapshotBody =
        serde_json::from_slice(&payload).map_err(|e| JournalError::Other(e.to_string()))?;
    Ok(body)
}

pub fn newest_checkpoint(dir: &Path) -> Option<PathBuf> {
    let mut best: Option<(u64, PathBuf)> = None;
    for ent in std::fs::read_dir(dir).ok()? {
        let ent = ent.ok()?;
        let name = ent.file_name().to_string_lossy().into_owned();
        if let Some(off) = checkpoint_offset_from_name(&name) {
            if best.as_ref().is_none_or(|(b, _)| off > *b) {
                best = Some((off, ent.path()));
            }
        }
    }
    best.map(|(_, p)| p)
}

pub fn write_manifest(dir: &Path, manifest: &Manifest) -> Result<(), JournalError> {
    let path = dir.join("manifest.json");
    let tmp = dir.join("manifest.json.tmp");
    let bytes =
        serde_json::to_vec_pretty(manifest).map_err(|e| JournalError::Other(e.to_string()))?;
    std::fs::write(&tmp, &bytes)?;
    File::open(&tmp)?.sync_all()?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

pub fn read_manifest(dir: &Path) -> Result<Manifest, JournalError> {
    let path = dir.join("manifest.json");
    let bytes = std::fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|e| JournalError::Other(e.to_string()))
}
