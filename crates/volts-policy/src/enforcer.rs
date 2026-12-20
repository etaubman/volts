use volts_model::OrderRow;

use crate::audit::AuditLog;
use crate::policy::{AuthEpoch, PolicyStore};
use crate::principal::{Action, Principal};

#[derive(Debug, Clone)]
pub struct EnforceResult<T> {
    pub value: T,
    pub epoch: AuthEpoch,
}

#[derive(Debug)]
pub struct PolicyEnforcer {
    pub store: PolicyStore,
    pub audit: AuditLog,
}

impl PolicyEnforcer {
    pub fn new(store: PolicyStore) -> Self {
        Self {
            store,
            audit: AuditLog::default(),
        }
    }

    pub fn reload_policy(
        &mut self,
        actor: &str,
        next: crate::policy::PolicyBundle,
        reason: &str,
    ) -> Result<AuthEpoch, String> {
        let old = self.store.epoch();
        self.store.reload(next)?;
        let epoch = self.store.epoch();
        self.audit.append(
            epoch.0,
            actor,
            "policy_reload",
            reason,
            &format!("epoch {old:?} -> {epoch:?} rev {}", self.store.revision()),
        );
        Ok(epoch)
    }

    pub fn filter_rows(
        &self,
        principal: &Principal,
        topic: &str,
        rows: &[OrderRow],
    ) -> Result<Vec<OrderRow>, &'static str> {
        if !self.store.authorize_action(principal, Action::Query, topic) {
            return Err("denied");
        }
        Ok(rows
            .iter()
            .filter_map(|r| self.store.redact_row(principal, r))
            .collect())
    }

    pub fn deny_administrative(&mut self, actor: &str, action: &str, detail: &str) -> &'static str {
        let epoch = self.store.epoch().0;
        self.audit.append(epoch, actor, action, "denied", detail);
        "denied"
    }
}
