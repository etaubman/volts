use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::types::RaftPersistedState;

#[derive(Debug, Clone)]
pub struct FileVoteStore {
    path: PathBuf,
}

impl FileVoteStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> io::Result<RaftPersistedState> {
        RaftPersistedState::load(&self.path)
    }

    pub fn save(&self, state: &RaftPersistedState) -> io::Result<()> {
        state.save_atomic(&self.path)
    }
}

impl RaftPersistedState {
    /// Crash-safe replace: write temp file in the target directory, fsync, rename, fsync parent.
    pub fn save_atomic(&self, path: &Path) -> io::Result<()> {
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "vote state path has no parent directory",
            )
        })?;
        fs::create_dir_all(parent)?;
        let file_name = path.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "vote state path has no file name",
            )
        })?;
        let tmp = parent.join(format!(".{}.tmp", file_name.to_string_lossy()));
        {
            let mut file = File::create(&tmp)?;
            let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, path)?;
        sync_parent_dir(parent)
    }

    pub fn load(path: &Path) -> io::Result<Self> {
        let bytes = fs::read(path)?;
        serde_json::from_slice(&bytes).map_err(io::Error::other)
    }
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
    use tempfile::tempdir;

    #[test]
    fn round_trip_survives_reload() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("vote.json");
        let state = RaftPersistedState {
            current_term: 9,
            voted_for: Some(2),
        };
        state.save_atomic(&path).unwrap();
        assert_eq!(RaftPersistedState::load(&path).unwrap(), state);
    }
}
