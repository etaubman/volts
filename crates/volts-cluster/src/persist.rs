//! Durable cluster metadata on disk (atomic replace, same pattern as raft vote state).

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::metadata::{parse_metadata, ClusterMetadata};

pub const CLUSTER_METADATA_FILE: &str = "cluster-metadata.json";

#[derive(Debug, Clone)]
pub struct ClusterMetadataStore {
    path: PathBuf,
}

impl ClusterMetadataStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> io::Result<ClusterMetadata> {
        let bytes = fs::read(&self.path)?;
        parse_metadata(&bytes).map_err(io::Error::other)
    }

    pub fn save(&self, metadata: &ClusterMetadata) -> io::Result<()> {
        save_metadata_atomic(metadata, &self.path)
    }
}

pub fn save_metadata_atomic(metadata: &ClusterMetadata, path: &Path) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "cluster metadata path has no parent directory",
        )
    })?;
    fs::create_dir_all(parent)?;
    let file_name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "cluster metadata path has no file name",
        )
    })?;
    let tmp = parent.join(format!(".{}.tmp", file_name.to_string_lossy()));
    {
        let mut file = File::create(&tmp)?;
        let bytes = serde_json::to_vec(metadata).map_err(io::Error::other)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_parent_dir(parent)
}

#[cfg(unix)]
fn sync_parent_dir(parent: &Path) -> io::Result<()> {
    let dir = File::open(parent)?;
    dir.sync_all()
}

#[cfg(not(unix))]
fn sync_parent_dir(_parent: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::ClusterMetadata;
    use tempfile::tempdir;

    #[test]
    fn cluster_metadata_atomic_round_trip() {
        let dir = tempdir().unwrap();
        let path = dir.path().join(CLUSTER_METADATA_FILE);
        let meta = ClusterMetadata::fresh(vec![1, 2, 3]);
        save_metadata_atomic(&meta, &path).unwrap();
        let store = ClusterMetadataStore::new(&path);
        assert_eq!(store.load().unwrap().epoch(), 1);
    }
}
