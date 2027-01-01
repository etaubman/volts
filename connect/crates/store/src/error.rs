use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Message(String),
    #[error("route is fenced or lease is stale")]
    Fenced,
    #[error("disk quota exhausted")]
    DiskFull,
    #[error("integrity check failed: {0}")]
    Integrity(String),
    #[error("crash injected at {0:?}")]
    Crash(crate::CrashPoint),
    #[error("divergent retry for origin {0}")]
    Divergent(String),
    #[error("backup is older than the recorded generation")]
    StaleBackup,
}
