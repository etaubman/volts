//! Durable persistence for broker service state (policy, audit, queues, derived streams).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use volts_policy::{
    audit::AuditEntry, AuditLog, AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy,
};
use volts_storage::work_queue::WorkQueueSnapshot;

use crate::service_state::ServiceState;

/// Immutable summary of broker service metadata used to skip redundant snapshot writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRevisionVector {
    pub policy_revision: u64,
    pub audit_seq: u64,
    pub queue_revision: u64,
    pub derived: DerivedStreamState,
    pub live_views_checksum: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

/// Whether the queue portion of a revision vector is unchanged (B2: detects epoch rollover).
pub fn queue_revision_unchanged(saved: u64, current: u64) -> bool {
    if current < saved {
        return false;
    }
    saved == current
}

/// Compare revision vectors for skip-eligibility; queue epoch uses checked ordering on rollover.
pub fn service_revision_unchanged(
    saved: &ServiceRevisionVector,
    current: &ServiceRevisionVector,
) -> bool {
    queue_revision_unchanged(saved.queue_revision, current.queue_revision)
        && saved.policy_revision == current.policy_revision
        && saved.audit_seq == current.audit_seq
        && saved.derived == current.derived
        && saved.live_views_checksum == current.live_views_checksum
}

impl ServiceSnapshot {
    pub fn revision_vector(&self) -> ServiceRevisionVector {
        ServiceRevisionVector {
            policy_revision: self.policy.revision,
            audit_seq: self.audit_entries.last().map(|e| e.seq).unwrap_or(0),
            queue_revision: self.queue.mutation_epoch,
            derived: self.derived.clone(),
            live_views_checksum: self.live_views_checksum.clone(),
        }
    }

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
    {
        use std::io::Write;
        let bytes = serde_json::to_vec_pretty(snap).unwrap();
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        if let Ok(d) = std::fs::File::open(dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}

fn queue_revision(q: &volts_storage::WorkQueue) -> u64 {
    q.mutation_epoch()
}

impl ServiceState {
    pub fn revision_vector(
        &self,
        live_checksum: &str,
        source_cursor: u64,
    ) -> ServiceRevisionVector {
        let policy = crate::sync::lock_unpoisoned(&self.policy);
        let audit = crate::sync::lock_unpoisoned(&self.audit);
        let queue = crate::sync::lock_unpoisoned(&self.queue);
        let mut derived = crate::sync::lock_unpoisoned(&self.derived).clone();
        derived.source_cursor = source_cursor;
        ServiceRevisionVector {
            policy_revision: policy.revision(),
            audit_seq: audit.entries().last().map(|e| e.seq).unwrap_or(0),
            queue_revision: queue_revision(&queue),
            derived,
            live_views_checksum: live_checksum.to_string(),
        }
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use volts_storage::queue::QueueItem;

    #[test]
    fn service_snapshot_round_trips_in_flight_queue_state() {
        let dir = TempDir::new().unwrap();
        let mut snap = ServiceSnapshot::default_seed();
        snap.queue.stats.enqueued = 2;
        snap.queue.pending.push(QueueItem {
            id: "pending-1".into(),
            queue: "work".into(),
            priority: 1,
            enqueue_offset: 10,
            eligible_at_ns: 100,
            payload_digest: "pd-pending".into(),
            attempts: 0,
        });
        snap.queue.in_flight.push(QueueItem {
            id: "leased-1".into(),
            queue: "work".into(),
            priority: 0,
            enqueue_offset: 11,
            eligible_at_ns: 0,
            payload_digest: "pd-leased".into(),
            attempts: 1,
        });
        snap.queue.leases.push(volts_storage::queue::Lease {
            item_id: "leased-1".into(),
            consumer: "worker".into(),
            epoch: 1,
            nonce: 100,
            leased_at_ns: 50,
        });
        snap.queue.lease_expiry.insert("leased-1".into(), 80);
        snap.queue.attempts.insert("leased-1".into(), 1);

        let path = service_snapshot_path(dir.path());
        persist_service_snapshot(&path, &snap).expect("persist");
        let loaded = load_service_snapshot(dir.path());
        assert_eq!(loaded.queue.pending.len(), 1);
        assert_eq!(loaded.queue.in_flight.len(), 1);
        assert_eq!(loaded.queue.in_flight[0].payload_digest, "pd-leased");
        assert_eq!(loaded.queue.lease_expiry.get("leased-1"), Some(&80));

        let state = ServiceState::from_snapshot(loaded.clone());
        let rev = state.revision_vector("", 0);
        assert_eq!(rev.queue_revision, loaded.queue.mutation_epoch);

        let round_trip = state.to_snapshot("checksum");
        assert_eq!(round_trip.queue.in_flight.len(), 1);
        assert_eq!(round_trip.queue.pending[0].id, "pending-1");
    }
}
