use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use volts_model::OrderRow;

use crate::principal::{Action, Principal, Role};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AuthEpoch(pub u64);

impl AuthEpoch {
    pub fn bump(&mut self) {
        self.0 += 1;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TenantPolicy {
    pub tenant: String,
    pub allowed_topics: Vec<String>,
    pub readable_fields: Vec<String>,
    pub writable_fields: Vec<String>,
    pub row_predicate: Option<String>,
    pub deny_sort_fields: Vec<String>,
    pub deny_join: bool,
    pub deny_export: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyBundle {
    pub revision: u64,
    pub epoch: AuthEpoch,
    pub tenants: BTreeMap<String, TenantPolicy>,
}

impl Default for PolicyBundle {
    fn default() -> Self {
        Self {
            revision: 1,
            epoch: AuthEpoch(1),
            tenants: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Default)]
pub struct PolicyStore {
    bundle: PolicyBundle,
    barrier_epoch: AuthEpoch,
}

impl PolicyStore {
    pub fn new(bundle: PolicyBundle) -> Self {
        let epoch = bundle.epoch;
        Self {
            bundle,
            barrier_epoch: epoch,
        }
    }

    pub fn epoch(&self) -> AuthEpoch {
        self.bundle.epoch
    }

    pub fn revision(&self) -> u64 {
        self.bundle.revision
    }

    pub fn tenant_policy(&self, tenant: &str) -> Option<&TenantPolicy> {
        self.bundle.tenants.get(tenant)
    }

    pub fn bundle(&self) -> &PolicyBundle {
        &self.bundle
    }

    /// Install a bundle only if both the revision and the authorization
    /// epoch advance. A rejected reload leaves the old barrier in effect.
    pub fn reload(&mut self, next: PolicyBundle) -> Result<(), String> {
        if next.revision <= self.bundle.revision {
            return Err(format!(
                "stale revision {} <= {}",
                next.revision, self.bundle.revision
            ));
        }
        if next.epoch.0 <= self.bundle.epoch.0 {
            return Err("auth epoch must increase on reload".into());
        }
        self.barrier_epoch = next.epoch;
        self.bundle = next;
        Ok(())
    }

    pub fn effective_epoch_for_session(&self, bound_epoch: AuthEpoch) -> AuthEpoch {
        if bound_epoch.0 < self.barrier_epoch.0 {
            self.barrier_epoch
        } else {
            bound_epoch
        }
    }

    pub fn authorize_action(&self, principal: &Principal, action: Action, topic: &str) -> bool {
        if principal.is_admin() {
            return true;
        }
        let Some(tp) = self.bundle.tenants.get(&principal.tenant) else {
            return false;
        };
        if !tp.allowed_topics.iter().any(|t| t == topic) {
            return false;
        }
        match action {
            Action::Read | Action::Subscribe | Action::Query => true,
            Action::Write => principal.roles.iter().any(|r| matches!(r, Role::Writer)),
            Action::Export => !tp.deny_export,
            Action::Join => !tp.deny_join,
            Action::Sort => true,
            Action::Admin => false,
            Action::QueueConsume | Action::QueueAck => principal
                .roles
                .iter()
                .any(|r| matches!(r, Role::QueueConsumer)),
        }
    }

    /// Apply tenant visibility to an already authorized order read.
    /// Evaluate the row predicate on the original fields before masking
    /// region, status and filled quantity in the returned copy.
    pub fn redact_row(&self, principal: &Principal, row: &OrderRow) -> Option<OrderRow> {
        let tp = self.bundle.tenants.get(&principal.tenant)?;
        if !self.row_allowed(tp, row) {
            return None;
        }
        let mut out = row.clone();
        if !tp.readable_fields.iter().any(|f| f == "region") {
            out.region = "***".into();
        }
        if !tp.readable_fields.iter().any(|f| f == "status") {
            out.status = "***".into();
        }
        if !tp.readable_fields.iter().any(|f| f == "filled") {
            out.filled = None;
        }
        Some(out)
    }

    pub fn row_allowed(&self, tp: &TenantPolicy, row: &OrderRow) -> bool {
        match tp.row_predicate.as_deref() {
            Some("emea_only") => row.region == "EMEA",
            Some("us_only") => row.region == "US",
            None => true,
            _ => false,
        }
    }

    pub fn sort_allowed(&self, principal: &Principal, field: &str) -> bool {
        let Some(tp) = self.bundle.tenants.get(&principal.tenant) else {
            return false;
        };
        !tp.deny_sort_fields.iter().any(|f| f == field)
    }

    pub fn export_row(
        &self,
        principal: &Principal,
        row: &OrderRow,
    ) -> Result<OrderRow, &'static str> {
        if !self.authorize_action(principal, Action::Export, "orders") {
            return Err("export_denied");
        }
        self.redact_row(principal, row).ok_or("row_denied")
    }
}
