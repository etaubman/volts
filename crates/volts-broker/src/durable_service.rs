//! Durable persistence for broker service state (policy, audit, queues, derived streams).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use volts_policy::{
    audit::AuditEntry, AuditLog, AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy,
};
use volts_storage::work_queue::WorkQueueSnapshot;

use crate::service_state::ServiceState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DerivedStreamState {
    pub plan_revision: u64,
    pub source_cursor: u64,
    pub published_watermark: u64,
}

impl Default for DerivedStreamState {
    fn default() -> Self {
        Self {
            plan_revision: 1,
            source_cursor: 0,
            published_watermark: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    pub policy: PolicyBundle,
    pub audit_entries: Vec<AuditEntry>,
    pub queue: WorkQueueSnapshot,
    pub derived: DerivedStreamState,
    pub live_views_checksum: String,
}

impl ServiceSnapshot {
    pub fn default_seed() -> Self {
        let mut tenants = std::collections::BTreeMap::new();
        tenants.insert(
            "tenant-a".into(),
            TenantPolicy {
                tenant: "tenant-a".into(),
                allowed_topics: vec!["orders".into()],
                readable_fields: vec!["region".into(), "status".into(), "filled".into()],
                writable_fields: vec!["region".into(), "status".into()],
                row_predicate: None,
                deny_sort_fields: vec![],
                deny_join: false,
                deny_export: false,
            },
        );
        Self {
            policy: PolicyBundle {
                revision: 1,
                epoch: AuthEpoch(1),
                tenants,
            },
            audit_entries: Vec::new(),
            queue: volts_storage::WorkQueue::new(volts_storage::WorkQueueConfig::default())
                .snapshot(),
            derived: DerivedStreamState::default(),
            live_views_checksum: String::new(),
        }
    }
}

pub fn service_snapshot_path(data_dir: &Path) -> PathBuf {
    data_dir.join("service_snapshot.json")
}

/// Load the service metadata for a data directory. A missing, unreadable or
/// malformed file falls back to the seed state. Topic rows and replay history
/// are recovered independently from the partition.
pub fn load_service_snapshot(data_dir: &Path) -> ServiceSnapshot {
    let path = service_snapshot_path(data_dir);
    if path.exists() {
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(snap) = serde_json::from_slice::<ServiceSnapshot>(&bytes) {
                return snap;
            }
        }
    }
    ServiceSnapshot::default_seed()
}

/// Write a sibling temporary file and rename it into place. Serialize writers
/// to the same path because they share that temporary name. This method does
/// not issue an explicit disk sync.
pub fn persist_service_snapshot(path: &Path, snap: &ServiceSnapshot) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(snap).unwrap())?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

impl ServiceState {
    pub fn from_snapshot(snap: ServiceSnapshot) -> Self {
        Self {
            policy: std::sync::Mutex::new(PolicyStore::new(snap.policy)),
            audit: std::sync::Mutex::new(AuditLog::restore(snap.audit_entries)),
            queue: std::sync::Mutex::new(volts_storage::WorkQueue::restore(
                snap.queue,
                volts_storage::WorkQueueConfig::default(),
            )),
            derived: std::sync::Mutex::new(snap.derived),
            live_views_checksum: std::sync::Mutex::new(snap.live_views_checksum),
        }
    }

    pub fn to_snapshot(&self, live_checksum: &str) -> ServiceSnapshot {
        let policy = crate::sync::lock_unpoisoned(&self.policy).bundle().clone();
        let audit_entries = crate::sync::lock_unpoisoned(&self.audit).entries().to_vec();
        let queue = crate::sync::lock_unpoisoned(&self.queue).snapshot();
        let derived = crate::sync::lock_unpoisoned(&self.derived).clone();
        ServiceSnapshot {
            policy,
            audit_entries,
            queue,
            derived,
            live_views_checksum: live_checksum.into(),
        }
    }
}
