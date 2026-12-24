//! Per-agent publish quotas, circuit breakers, and dual-control for destructive admin.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use thiserror::Error;

/// Sliding-window limits per agent identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentQuotaConfig {
    pub max_publishes_per_window: u64,
    pub max_commands_per_window: u64,
    pub window_ms: u64,
    /// Trips after this many consecutive quota denials without a successful publish.
    pub circuit_trip_after_denials: u32,
}

impl Default for AgentQuotaConfig {
    fn default() -> Self {
        Self {
            max_publishes_per_window: 512,
            max_commands_per_window: 64,
            window_ms: 60_000,
            circuit_trip_after_denials: 32,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum QuotaError {
    #[error("agent {0} exceeded publish quota")]
    PublishQuota(String),
    #[error("agent {0} exceeded command quota")]
    CommandQuota(String),
    #[error("agent {0} circuit breaker open")]
    CircuitOpen(String),
}

#[derive(Debug, Default)]
struct AgentWindow {
    window_start_ms: i64,
    publishes: u64,
    commands: u64,
    consecutive_denials: u32,
    circuit_open: bool,
}

/// Process-local accounting keyed by trimmed agent ID. Validate identity
/// before admission because an empty ID skips accounting. Commands and
/// publishes have separate counters and share one circuit per agent.
#[derive(Debug)]
pub struct AgentQuotaRegistry {
    cfg: AgentQuotaConfig,
    agents: Mutex<HashMap<String, AgentWindow>>,
    pub total_denied: AtomicU64,
    pub circuits_tripped: AtomicU64,
}

impl AgentQuotaRegistry {
    pub fn new(cfg: AgentQuotaConfig) -> Self {
        Self {
            cfg,
            agents: Mutex::new(HashMap::new()),
            total_denied: AtomicU64::new(0),
            circuits_tripped: AtomicU64::new(0),
        }
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    fn reset_if_needed(w: &mut AgentWindow, cfg: &AgentQuotaConfig, now: i64) {
        if now.saturating_sub(w.window_start_ms) as u64 >= cfg.window_ms {
            w.window_start_ms = now;
            w.publishes = 0;
            w.commands = 0;
            w.consecutive_denials = 0;
            if w.circuit_open {
                w.circuit_open = false;
            }
        }
    }

    fn check(&self, agent_id: &str, is_command: bool) -> Result<(), QuotaError> {
        let id = agent_id.trim();
        if id.is_empty() {
            return Ok(());
        }
        let now = Self::now_ms();
        let mut map = self.agents.lock().expect("quota map");
        let w = map.entry(id.to_string()).or_default();
        Self::reset_if_needed(w, &self.cfg, now);
        if w.circuit_open {
            self.total_denied.fetch_add(1, Ordering::Relaxed);
            return Err(QuotaError::CircuitOpen(id.to_string()));
        }
        if is_command {
            if w.commands >= self.cfg.max_commands_per_window {
                w.consecutive_denials = w.consecutive_denials.saturating_add(1);
                self.total_denied.fetch_add(1, Ordering::Relaxed);
                self.maybe_trip(w, id);
                return Err(QuotaError::CommandQuota(id.to_string()));
            }
            w.commands += 1;
        } else if w.publishes >= self.cfg.max_publishes_per_window {
            w.consecutive_denials = w.consecutive_denials.saturating_add(1);
            self.total_denied.fetch_add(1, Ordering::Relaxed);
            self.maybe_trip(w, id);
            return Err(QuotaError::PublishQuota(id.to_string()));
        } else {
            w.publishes += 1;
        }
        w.consecutive_denials = 0;
        Ok(())
    }

    fn maybe_trip(&self, w: &mut AgentWindow, id: &str) {
        if w.consecutive_denials >= self.cfg.circuit_trip_after_denials {
            w.circuit_open = true;
            self.circuits_tripped.fetch_add(1, Ordering::Relaxed);
            let _ = id;
        }
    }

    pub fn admit_publish(&self, agent_id: &str) -> Result<(), QuotaError> {
        self.check(agent_id, false)
    }

    pub fn admit_command(&self, agent_id: &str) -> Result<(), QuotaError> {
        self.check(agent_id, true)
    }

    /// Report recorded state without advancing windows. An open circuit
    /// remains visible until the next admission check resets its window.
    pub fn snapshot(&self) -> QuotaSnapshot {
        let map = self.agents.lock().expect("quota map");
        QuotaSnapshot {
            tracked_agents: map.len(),
            total_denied: self.total_denied.load(Ordering::Relaxed),
            circuits_tripped: self.circuits_tripped.load(Ordering::Relaxed),
            open_circuits: map.values().filter(|w| w.circuit_open).count(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuotaSnapshot {
    pub tracked_agents: usize,
    pub total_denied: u64,
    pub circuits_tripped: u64,
    pub open_circuits: usize,
}

/// Administrative actions that an application can put behind dual control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestructiveAdminAction {
    BumpGeneration,
    ReplicationPromote,
    ReplicationFence,
    AuthRevokePrincipal,
    DemoReset,
}

/// Track a pair of approver identifiers for one action. Supply authenticated
/// identities and keep bearer tokens out of these serialized fields. The
/// caller authorizes both approvers and decides when to execute the action.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DualControlTicket {
    pub action: DestructiveAdminAction,
    pub approver_a: String,
    pub approver_b: Option<String>,
    pub issued_at_ms: i64,
    pub ttl_ms: u64,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DualControlError {
    #[error("first approver required")]
    MissingFirstApprover,
    #[error("second distinct approver required")]
    MissingSecondApprover,
    #[error("dual-control ticket expired")]
    Expired,
    #[error("approvers must differ")]
    SameApprover,
}

impl DualControlTicket {
    pub fn begin(
        action: DestructiveAdminAction,
        approver: &str,
        ttl_ms: u64,
    ) -> Result<Self, DualControlError> {
        let a = approver.trim();
        if a.is_empty() {
            return Err(DualControlError::MissingFirstApprover);
        }
        Ok(Self {
            action,
            approver_a: a.to_string(),
            approver_b: None,
            issued_at_ms: AgentQuotaRegistry::now_ms(),
            ttl_ms,
        })
    }

    pub fn confirm(mut self, second: &str) -> Result<Self, DualControlError> {
        let b = second.trim();
        if b.is_empty() {
            return Err(DualControlError::MissingSecondApprover);
        }
        if b == self.approver_a {
            return Err(DualControlError::SameApprover);
        }
        self.approver_b = Some(b.to_string());
        Ok(self)
    }

    /// Check elapsed time and presence of a second approval. Distinctness
    /// is checked by [`Self::confirm`]. Use tickets created through that flow
    /// and verify their origin before accepting externally supplied data.
    pub fn validate(&self) -> Result<(), DualControlError> {
        let now = AgentQuotaRegistry::now_ms();
        if now.saturating_sub(self.issued_at_ms) as u64 > self.ttl_ms {
            return Err(DualControlError::Expired);
        }
        if self.approver_b.is_none() {
            return Err(DualControlError::MissingSecondApprover);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_trips_after_sustained_denials() {
        let reg = AgentQuotaRegistry::new(AgentQuotaConfig {
            max_publishes_per_window: 1,
            circuit_trip_after_denials: 2,
            ..Default::default()
        });
        reg.admit_publish("a").unwrap();
        assert!(matches!(
            reg.admit_publish("a"),
            Err(QuotaError::PublishQuota(_))
        ));
        assert!(matches!(
            reg.admit_publish("a"),
            Err(QuotaError::PublishQuota(_))
        ));
        assert!(matches!(
            reg.admit_publish("a"),
            Err(QuotaError::CircuitOpen(_))
        ));
    }

    #[test]
    fn dual_control_requires_distinct_approvers() {
        let t = DualControlTicket::begin(DestructiveAdminAction::BumpGeneration, "alice", 60_000)
            .unwrap();
        assert!(matches!(
            t.clone().confirm("alice"),
            Err(DualControlError::SameApprover)
        ));
        let t2 = t.confirm("bob").unwrap();
        t2.validate().unwrap();
    }
}
