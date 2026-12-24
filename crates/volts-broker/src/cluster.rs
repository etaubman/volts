//! Local leadership election for processes sharing a filesystem.
//!
//! The exclusive lock is the authority to lead. `leader.json` is a discovery
//! hint and can survive a crashed owner. The separate partition lock protects
//! a single data directory. Neither file transfers journal data between nodes.

use std::fs::{File, OpenOptions};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Last published addresses of the elected process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaderRecord {
    pub node_id: u32,
    pub ws_bind: String,
    pub admin_bind: String,
}

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub cluster_dir: PathBuf,
    pub node_id: u32,
    pub ws_bind: SocketAddr,
    pub admin_bind: SocketAddr,
    /// Only durable nodes should campaign for leadership.
    pub can_campaign: bool,
}

#[derive(Clone)]
pub struct ClusterLeadership {
    inner: Arc<ClusterLeadershipInner>,
}

struct ClusterLeadershipInner {
    cfg: ClusterConfig,
    is_leader: AtomicBool,
    known_leader: parking_lot::RwLock<Option<LeaderRecord>>,
    _lease: parking_lot::Mutex<Option<LeaderLease>>,
}

struct LeaderLease {
    _file: File,
}

impl ClusterLeadership {
    pub fn new(cfg: ClusterConfig) -> Self {
        let inner = ClusterLeadershipInner {
            cfg,
            is_leader: AtomicBool::new(false),
            known_leader: parking_lot::RwLock::new(None),
            _lease: parking_lot::Mutex::new(None),
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.inner.is_leader.load(Ordering::Relaxed)
    }

    /// Return the last observed client URL. Reconnects must tolerate a stale record.
    pub fn leader_ws_url(&self) -> Option<String> {
        let guard = self.inner.known_leader.read();
        guard.as_ref().map(|r| format!("ws://{}/v1/ws", r.ws_bind))
    }

    pub fn status(&self) -> serde_json::Value {
        let leader = self.inner.known_leader.read().clone();
        serde_json::json!({
            "nodeId": self.inner.cfg.node_id,
            "isLeader": self.is_leader(),
            "leader": leader,
        })
    }

    /// Start polling for the lease or another process’s address. The lease
    /// belongs to the shared leadership handle, so stopping the polling task
    /// alone does not relinquish a lock held by other clones.
    pub fn spawn_election_loop(&self) -> tokio::task::JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            let lock_path = this.inner.cfg.cluster_dir.join("leader.lock");
            let meta_path = this.inner.cfg.cluster_dir.join("leader.json");
            let _ = std::fs::create_dir_all(&this.inner.cfg.cluster_dir);
            loop {
                if this.try_become_leader(&lock_path, &meta_path) {
                    this.inner.is_leader.store(true, Ordering::Relaxed);
                } else if let Ok(rec) = read_leader_record(&meta_path) {
                    this.inner.is_leader.store(false, Ordering::Relaxed);
                    *this.inner.known_leader.write() = Some(rec);
                } else {
                    this.inner.is_leader.store(false, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
    }

    fn try_become_leader(&self, lock_path: &Path, meta_path: &Path) -> bool {
        if !self.inner.cfg.can_campaign {
            return false;
        }
        let mut guard = self.inner._lease.lock();
        if guard.is_some() {
            return true;
        }
        let file = match OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(lock_path)
        {
            Ok(f) => f,
            Err(_) => return false,
        };
        if fs2::FileExt::try_lock_exclusive(&file).is_err() {
            return false;
        }
        let rec = LeaderRecord {
            node_id: self.inner.cfg.node_id,
            ws_bind: self.inner.cfg.ws_bind.to_string(),
            admin_bind: self.inner.cfg.admin_bind.to_string(),
        };
        if write_leader_record(meta_path, &rec).is_ok() {
            *self.inner.known_leader.write() = Some(rec);
            *guard = Some(LeaderLease { _file: file });
            true
        } else {
            false
        }
    }
}

fn write_leader_record(path: &Path, rec: &LeaderRecord) -> std::io::Result<()> {
    let data = serde_json::to_vec_pretty(rec).map_err(std::io::Error::other)?;
    std::fs::write(path, data)
}

fn read_leader_record(path: &Path) -> std::io::Result<LeaderRecord> {
    let data = std::fs::read(path)?;
    serde_json::from_slice(&data).map_err(std::io::Error::other)
}

/// Acquire exclusive ownership of the partition for the lifetime of the file.
/// Keep it open through recovery and shutdown persistence. A stale lock file on
/// disk is harmless because ownership follows the open handle.
pub fn acquire_data_dir_lock(data_dir: &Path) -> std::io::Result<File> {
    let _ = std::fs::create_dir_all(data_dir);
    let path = data_dir.join("partition.lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&path)?;
    fs2::FileExt::lock_exclusive(&file)?;
    Ok(file)
}
