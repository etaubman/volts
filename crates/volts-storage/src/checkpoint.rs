//! Checkpoint files, their publication order and the partition manifest.
//!
//! Recovery discovers snapshots by final filename and descending cut.
//! A crash between installing a snapshot and refreshing the manifest can
//! therefore leave a recoverable snapshot newer than the manifest.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use volts_model::OwnerStore;

use crate::extras::RowExtras;
use crate::failpoint::{check, FailPoint};
use crate::format::{
    crc32c, FormatError, Manifest, SnapshotFooter, FORMAT_VERSION, MAGIC_SNAPSHOT,
};
use crate::journal::JournalError;
use crate::producer::{ProducerKey, ProducerLedger};

/// State captured at one inclusive cut. The next WAL record needed for
/// state recovery has an offset greater than `cut_offset`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotBody {
    pub cut_offset: u64,
    pub store: OwnerStore,
    pub producer_high_water: Vec<(String, u64)>,
    /// Documents and TTL deadlines at the cut; absent in older checkpoints, which need
    /// the WAL from offset 1 to rebuild them.
    #[serde(default)]
    pub extras: Option<RowExtras>,
}

/// Serializes identically to [`SnapshotBody`] without cloning the store.
#[derive(Serialize)]
struct SnapshotBodyRef<'a> {
    cut_offset: u64,
    store: &'a OwnerStore,
    producer_high_water: Vec<(String, u64)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extras: Option<&'a RowExtras>,
}

/// Install a snapshot without row extras. Keep the WAL needed to rebuild
/// documents and expiration deadlines, or provide those fields explicitly
/// through [`write_checkpoint_with_high_water`].
pub fn write_checkpoint(
    dir: &Path,
    store: &OwnerStore,
    ledger: &ProducerLedger,
    cut: u64,
) -> Result<PathBuf, JournalError> {
    write_checkpoint_with_high_water(dir, store, &ledger.export_high_water(), None, cut)
}

/// Install state and producer progress captured at the same `cut`.
/// The caller must serialize writers for this cut because they share a
/// temporary pathname. A failure after rename can leave the final file
/// visible. Recovery validates candidates before using them.
pub fn write_checkpoint_with_high_water(
    dir: &Path,
    store: &OwnerStore,
    producer_high_water: &[(ProducerKey, u64)],
    extras: Option<&RowExtras>,
    cut: u64,
) -> Result<PathBuf, JournalError> {
    check(FailPoint::BeforeCheckpoint)?;
    let tmp = dir.join(format!(".checkpoint-{cut}.tmp"));
    let final_name = format!("checkpoint-{cut}.snap");
    let final_path = dir.join(&final_name);
    let body = SnapshotBodyRef {
        cut_offset: cut,
        store,
        producer_high_water: producer_high_water
            .iter()
            .map(|(k, v)| {
                (
                    format!("{}:{}:{}", k.producer_id, k.session_epoch, k.sequence),
                    *v,
                )
            })
            .collect(),
        extras,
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
    // Flush the contents while the name still excludes this file from
    // recovery. After rename, sync the directory entry where supported.
    file.sync_all()?;
    check(FailPoint::AfterCheckpoint)?;
    check(FailPoint::BeforeCheckpointRename)?;
    std::fs::rename(&tmp, &final_path)?;
    sync_dir(dir)?;
    check(FailPoint::AfterCheckpointRename)?;
    Ok(final_path)
}

/// Keep the newest `retain` snapshots by cut offset. Zero disables pruning.
/// Selection uses filenames alone, so verify the replacement before pruning.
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

/// Decode one candidate and verify its magic, format version, footer CRC,
/// cut and row count. The CRC covers the serialized footer with its checksum
/// field zeroed. This reader does not recompute the store digest.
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
    let mut footer = Vec::new();
    file.read_to_end(&mut footer)?;
    let footer: SnapshotFooter = serde_json::from_slice(&footer)
        .map_err(|e| JournalError::Other(format!("checkpoint footer: {e}")))?;
    let unsealed = serde_json::to_vec(&SnapshotFooter {
        footer_crc: 0,
        ..footer.clone()
    })
    .map_err(|e| JournalError::Other(e.to_string()))?;
    if crc32c(&unsealed) != footer.footer_crc {
        return Err(FormatError::Checksum.into());
    }
    let body: SnapshotBody =
        serde_json::from_slice(&payload).map_err(|e| JournalError::Other(e.to_string()))?;
    if body.cut_offset != footer.cut_offset || body.store.primary.len() as u64 != footer.row_count {
        return Err(JournalError::Other(format!(
            "checkpoint footer (cut {}, {} rows) does not match its body (cut {}, {} rows)",
            footer.cut_offset,
            footer.row_count,
            body.cut_offset,
            body.store.primary.len()
        )));
    }
    let body_digest = body.store.state_digest();
    if footer.digest != body_digest {
        return Err(JournalError::Other(format!(
            "checkpoint digest mismatch: footer {} != body {}",
            footer.digest, body_digest
        )));
    }
    Ok(body)
}

/// Return the highest cut named on disk. Use [`load_checkpoint`] to validate
/// it, or iterate [`checkpoints_newest_first`] to try older candidates.
pub fn newest_checkpoint(dir: &Path) -> Option<PathBuf> {
    checkpoints_newest_first(dir)
        .into_iter()
        .next()
        .map(|(_, p)| p)
}

/// Installed checkpoints with their cut offsets, newest first.
pub fn checkpoints_newest_first(dir: &Path) -> Vec<(u64, PathBuf)> {
    let mut out: Vec<(u64, PathBuf)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|ent| {
            let name = ent.file_name().to_string_lossy().into_owned();
            checkpoint_offset_from_name(&name).map(|off| (off, ent.path()))
        })
        .collect();
    out.sort_by(|a, b| b.0.cmp(&a.0));
    out
}

pub fn write_manifest(dir: &Path, manifest: &Manifest) -> Result<(), JournalError> {
    let path = dir.join("manifest.json");
    let tmp = dir.join("manifest.json.tmp");
    let bytes =
        serde_json::to_vec_pretty(manifest).map_err(|e| JournalError::Other(e.to_string()))?;
    {
        // Synced through the writing handle: Windows refuses to flush a read-only one.
        let mut f = File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(tmp, path)?;
    sync_dir(dir)?;
    Ok(())
}

/// Flush a directory after a rename on Unix. Other targets skip this step
/// and rely on the filesystem's rename semantics.
pub fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

pub fn read_manifest(dir: &Path) -> Result<Manifest, JournalError> {
    let path = dir.join("manifest.json");
    let bytes = std::fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|e| JournalError::Other(e.to_string()))
}
