//! Checkpoint files, their publication order and the partition manifest.
//!
//! Recovery discovers snapshots by final filename and descending cut.
//! A crash between installing a snapshot and refreshing the manifest can
//! therefore leave a recoverable snapshot newer than the manifest.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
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

const SNAPSHOT_HEADER_BYTES: u64 = 16;
/// Bodies at or below this size use a single allocation on load (lower CPU on small snaps).
const STREAM_LOAD_THRESHOLD: usize = 4 * 1024 * 1024;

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

/// Result of writing a checkpoint file (digest is computed once for the footer).
#[derive(Debug, Clone)]
pub struct WrittenCheckpointFile {
    pub path: PathBuf,
    pub digest: String,
    pub body_crc: u32,
    pub cut: u64,
    pub row_count: u64,
}

struct CrcWriter<W: Write> {
    inner: W,
    crc: u32,
}

impl<W: Write> CrcWriter<W> {
    fn new(inner: W) -> Self {
        Self { inner, crc: 0 }
    }

    fn finish(self) -> (W, u32) {
        (self.inner, self.crc)
    }
}

impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc = crc32c_append(self.crc, &buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

struct CrcReader<R: Read> {
    inner: R,
    crc: u32,
    remaining: u64,
}

impl<R: Read> CrcReader<R> {
    fn new(inner: R, len: u64) -> Self {
        Self {
            inner,
            crc: 0,
            remaining: len,
        }
    }

    fn crc(&self) -> u32 {
        self.crc
    }
}

impl<R: Read> Read for CrcReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let max = self.remaining.min(buf.len() as u64) as usize;
        let n = self.inner.read(&mut buf[..max])?;
        self.crc = crc32c_append(self.crc, &buf[..n]);
        self.remaining -= n as u64;
        Ok(n)
    }
}

fn crc32c_append(prev: u32, data: &[u8]) -> u32 {
    crc32c::crc32c_append(prev, data)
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
        .map(|w| w.path)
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
) -> Result<WrittenCheckpointFile, JournalError> {
    check(FailPoint::BeforeCheckpoint)?;
    let tmp = dir.join(format!(".checkpoint-{cut}.tmp"));
    let final_name = format!("checkpoint-{cut}.snap");
    let final_path = dir.join(&final_name);
    let digest = store.state_digest();
    let row_count = store.primary.len() as u64;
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
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(&MAGIC_SNAPSHOT)?;
    file.write_all(&(FORMAT_VERSION).to_le_bytes())?;
    let body_len_pos = file.stream_position()?;
    file.write_all(&0u64.to_le_bytes())?;
    let mut crc_writer = CrcWriter::new(BufWriter::with_capacity(256 * 1024, &mut file));
    serde_json::to_writer(&mut crc_writer, &body)
        .map_err(|e| JournalError::Other(e.to_string()))?;
    let (mut buf, body_crc) = crc_writer.finish();
    buf.flush()?;
    drop(buf);
    let body_end = file.stream_position()?;
    let body_len = body_end
        .checked_sub(body_len_pos + 8)
        .ok_or_else(|| JournalError::Other("checkpoint body length overflow".into()))?;
    file.seek(SeekFrom::Start(body_len_pos))?;
    file.write_all(&body_len.to_le_bytes())?;
    file.seek(SeekFrom::Start(body_end))?;
    let footer = SnapshotFooter {
        cut_offset: cut,
        row_count,
        digest: digest.clone(),
        body_crc,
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
    file.write_all(&footer_buf)?;
    // Flush the contents while the name still excludes this file from
    // recovery. After rename, sync the directory entry where supported.
    file.sync_all()?;
    check(FailPoint::AfterCheckpoint)?;
    check(FailPoint::BeforeCheckpointRename)?;
    std::fs::rename(&tmp, &final_path)?;
    sync_dir(dir)?;
    check(FailPoint::AfterCheckpointRename)?;
    Ok(WrittenCheckpointFile {
        path: final_path,
        digest,
        body_crc,
        cut,
        row_count,
    })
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

fn read_snapshot_header(file: &mut File) -> Result<(u32, u64), JournalError> {
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic)?;
    if magic != MAGIC_SNAPSHOT {
        return Err(FormatError::Magic.into());
    }
    let mut ver = [0u8; 4];
    file.read_exact(&mut ver)?;
    let ver = u32::from_le_bytes(ver);
    if ver != FORMAT_VERSION {
        return Err(FormatError::Version.into());
    }
    let mut len_buf = [0u8; 8];
    file.read_exact(&mut len_buf)?;
    Ok((ver, u64::from_le_bytes(len_buf)))
}

fn read_snapshot_footer(
    file: &mut File,
    body_start: u64,
    body_len: u64,
) -> Result<Vec<u8>, JournalError> {
    let footer_start = body_start
        .checked_add(body_len)
        .ok_or_else(|| JournalError::Other("checkpoint layout overflow".into()))?;
    let meta = file.metadata()?;
    let file_len = meta.len();
    if file_len < footer_start {
        return Err(FormatError::Truncated.into());
    }
    file.seek(SeekFrom::Start(footer_start))?;
    let footer_len = file_len - footer_start;
    if footer_len == 0 {
        return Err(FormatError::Truncated.into());
    }
    if footer_len > 1 << 20 {
        return Err(JournalError::Other("checkpoint footer too large".into()));
    }
    let mut footer = vec![0u8; footer_len as usize];
    file.read_exact(&mut footer)?;
    Ok(footer)
}

fn validate_snapshot_layout(
    file_len: u64,
    body_len: u64,
    footer_len: u64,
) -> Result<(), JournalError> {
    let need = SNAPSHOT_HEADER_BYTES
        .checked_add(body_len)
        .and_then(|n| n.checked_add(footer_len))
        .ok_or_else(|| JournalError::Other("checkpoint size overflow".into()))?;
    if file_len != need {
        return Err(JournalError::Other(format!(
            "checkpoint size {file_len} does not match header+body+footer ({need})"
        )));
    }
    Ok(())
}

fn decode_footer(footer: &[u8]) -> Result<SnapshotFooter, JournalError> {
    let footer: SnapshotFooter = serde_json::from_slice(footer)
        .map_err(|e| JournalError::Other(format!("checkpoint footer: {e}")))?;
    let unsealed = serde_json::to_vec(&SnapshotFooter {
        footer_crc: 0,
        ..footer.clone()
    })
    .map_err(|e| JournalError::Other(e.to_string()))?;
    if crc32c(&unsealed) != footer.footer_crc {
        return Err(FormatError::Checksum.into());
    }
    Ok(footer)
}

fn validate_body_against_footer(
    body: &SnapshotBody,
    footer: &SnapshotFooter,
) -> Result<(), JournalError> {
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
    Ok(())
}

/// Decode one candidate and verify its magic, format version, footer CRC,
/// cut and row count. The CRC covers the serialized footer with its checksum
/// field zeroed. This reader does not recompute the store digest.
pub fn load_checkpoint(path: &Path) -> Result<SnapshotBody, JournalError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let (_, body_len) = read_snapshot_header(&mut file)?;
    let body_len_usize = usize::try_from(body_len)
        .map_err(|_| JournalError::Other("checkpoint body too large for this host".into()))?;
    let footer_bytes = read_snapshot_footer(&mut file, SNAPSHOT_HEADER_BYTES, body_len)?;
    validate_snapshot_layout(file_len, body_len, footer_bytes.len() as u64)?;
    let footer = decode_footer(&footer_bytes)?;
    file.seek(SeekFrom::Start(SNAPSHOT_HEADER_BYTES))?;
    let body = if body_len_usize <= STREAM_LOAD_THRESHOLD {
        let mut payload = vec![0u8; body_len_usize];
        file.read_exact(&mut payload)?;
        if footer.body_crc != 0 && crc32c(&payload) != footer.body_crc {
            return Err(FormatError::Checksum.into());
        }
        serde_json::from_slice(&payload).map_err(|e| JournalError::Other(e.to_string()))?
    } else {
        let mut crc_reader = CrcReader::new(&mut file, body_len);
        let body: SnapshotBody = serde_json::from_reader(&mut crc_reader)
            .map_err(|e| JournalError::Other(e.to_string()))?;
        if footer.body_crc != 0 && crc_reader.crc() != footer.body_crc {
            return Err(FormatError::Checksum.into());
        }
        body
    };
    validate_body_against_footer(&body, &footer)?;
    Ok(body)
}

/// Reference loader that reads the full body into memory (differential tests).
#[doc(hidden)]
pub fn load_checkpoint_buffered_reference(path: &Path) -> Result<SnapshotBody, JournalError> {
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
    let footer = decode_footer(&footer)?;
    let body: SnapshotBody =
        serde_json::from_slice(&payload).map_err(|e| JournalError::Other(e.to_string()))?;
    validate_body_against_footer(&body, &footer)?;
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
    #[cfg(test)]
    crate::faults::hit("directory")?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;
    use volts_model::{OrderRow, StateMutation};

    fn sample_store(n: usize) -> OwnerStore {
        let mut store = OwnerStore::default();
        for i in 0..n {
            let row = OrderRow {
                key: format!("k{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            };
            store
                .try_prepare(&StateMutation::Replace(row))
                .unwrap()
                .map(|p| store.apply_prepared(i as u64 + 1, p));
        }
        store
    }

    #[test]
    fn streaming_write_reuses_digest_and_body_crc_matches_bytes() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(50);
        let digest = store.state_digest();
        let written = write_checkpoint_with_high_water(dir.path(), &store, &[], None, 50).unwrap();
        assert_eq!(written.digest, digest);
        assert_ne!(written.body_crc, 0);
        let bytes = std::fs::read(&written.path).unwrap();
        let body_start = 16usize;
        let body_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
        assert_eq!(
            crc32c(&bytes[body_start..body_start + body_len]),
            written.body_crc
        );
    }

    #[test]
    fn stream_loader_matches_reference_and_rejects_corrupt_body_crc() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(120);
        let written = write_checkpoint_with_high_water(dir.path(), &store, &[], None, 120).unwrap();
        let got = load_checkpoint(&written.path).unwrap();
        let reference = load_checkpoint_buffered_reference(&written.path).unwrap();
        assert_eq!(got.store.state_digest(), reference.store.state_digest());
        assert_eq!(got.cut_offset, reference.cut_offset);

        let mut bytes = std::fs::read(&written.path).unwrap();
        let body_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
        bytes[16] ^= 0x01;
        let corrupt = dir.path().join("corrupt.snap");
        std::fs::write(&corrupt, &bytes).unwrap();
        assert!(load_checkpoint(&corrupt).is_err());

        let _ = body_len;
    }

    #[test]
    fn load_rejects_truncated_and_trailing_bytes() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(3);
        let written = write_checkpoint_with_high_water(dir.path(), &store, &[], None, 3).unwrap();
        let bytes = std::fs::read(&written.path).unwrap();
        let truncated = dir.path().join("trunc.snap");
        std::fs::write(&truncated, &bytes[..bytes.len() / 2]).unwrap();
        assert!(load_checkpoint(&truncated).is_err());

        let mut extra = bytes.clone();
        extra.push(b'x');
        let trailing = dir.path().join("trail.snap");
        std::fs::write(&trailing, &extra).unwrap();
        assert!(load_checkpoint(&trailing).is_err());
    }

    #[test]
    fn load_rejects_impossible_body_length() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(2);
        let written = write_checkpoint_with_high_water(dir.path(), &store, &[], None, 2).unwrap();
        let mut bytes = std::fs::read(&written.path).unwrap();
        bytes[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        let bad = dir.path().join("huge.snap");
        std::fs::write(&bad, &bytes).unwrap();
        assert!(load_checkpoint(&bad).is_err());
    }

    #[test]
    fn footer_malformed_is_rejected() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(1);
        let written = write_checkpoint_with_high_water(dir.path(), &store, &[], None, 1).unwrap();
        let mut bytes = std::fs::read(&written.path).unwrap();
        let body_len = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
        let footer_off = 16 + body_len;
        bytes[footer_off] ^= 0xff;
        let bad = dir.path().join("bad-footer.snap");
        std::fs::write(&bad, &bytes).unwrap();
        assert!(load_checkpoint(&bad).is_err());
    }

    #[test]
    fn extras_round_trip_with_streaming_writer() {
        let dir = TempDir::new().expect("tmpdir");
        let store = sample_store(4);
        let mut extras = RowExtras::default();
        extras.docs.insert("k0".into(), json!({"a": 1}).to_string());
        let written =
            write_checkpoint_with_high_water(dir.path(), &store, &[], Some(&extras), 4).unwrap();
        let body = load_checkpoint(&written.path).unwrap();
        assert_eq!(body.extras.as_ref().unwrap().docs["k0"], r#"{"a":1}"#);
    }
}
