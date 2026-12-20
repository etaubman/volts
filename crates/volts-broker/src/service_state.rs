use std::collections::BTreeMap;
use std::sync::Mutex;

use volts_policy::{AuditLog, AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy};
use volts_storage::{WorkQueue, WorkQueueConfig};

use crate::durable_service::DerivedStreamState;

#[derive(Debug)]
pub struct ServiceState {
    pub policy: Mutex<PolicyStore>,
    pub audit: Mutex<AuditLog>,
    pub queue: Mutex<WorkQueue>,
    pub derived: Mutex<DerivedStreamState>,
    pub live_views_checksum: Mutex<String>,
}

impl Default for ServiceState {
    fn default() -> Self {
        let mut tenants = BTreeMap::new();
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
            policy: Mutex::new(PolicyStore::new(PolicyBundle {
                revision: 1,
                epoch: AuthEpoch(1),
                tenants,
            })),
            audit: Mutex::new(AuditLog::default()),
            queue: Mutex::new(WorkQueue::new(WorkQueueConfig::default())),
            derived: Mutex::new(DerivedStreamState::default()),
            live_views_checksum: Mutex::new(String::new()),
        }
    }
}
