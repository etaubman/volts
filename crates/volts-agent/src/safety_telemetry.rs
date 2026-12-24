//! Structured security and safety violation metrics for admin / demo telemetry.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::adversarial::AdversarialAuditLog;
use crate::agent_quota::{AgentQuotaRegistry, QuotaSnapshot};

#[derive(Debug, Default)]
pub struct SafetyViolationCounters {
    pub adversarial_blocked: AtomicU64,
    pub quota_denied: AtomicU64,
    pub dual_control_denied: AtomicU64,
    pub chaos_injections_applied: AtomicU64,
    pub task_cancel_timeouts: AtomicU64,
    pub sow_replay_rejected: AtomicU64,
}

impl SafetyViolationCounters {
    pub fn snapshot(&self) -> SafetyCountersSnapshot {
        SafetyCountersSnapshot {
            adversarial_blocked: self.adversarial_blocked.load(Ordering::Relaxed),
            quota_denied: self.quota_denied.load(Ordering::Relaxed),
            dual_control_denied: self.dual_control_denied.load(Ordering::Relaxed),
            chaos_injections_applied: self.chaos_injections_applied.load(Ordering::Relaxed),
            task_cancel_timeouts: self.task_cancel_timeouts.load(Ordering::Relaxed),
            sow_replay_rejected: self.sow_replay_rejected.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SafetyCountersSnapshot {
    pub adversarial_blocked: u64,
    pub quota_denied: u64,
    pub dual_control_denied: u64,
    pub chaos_injections_applied: u64,
    pub task_cancel_timeouts: u64,
    pub sow_replay_rejected: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SafetyTelemetryReport {
    pub counters: SafetyCountersSnapshot,
    pub quota: QuotaSnapshot,
    pub recent_blocked_attempts: Vec<crate::adversarial::BlockedAdversarialAttempt>,
    pub wave: &'static str,
}

pub fn build_safety_telemetry(
    counters: &SafetyViolationCounters,
    quota: &AgentQuotaRegistry,
    audit: &AdversarialAuditLog,
    recent_limit: usize,
) -> SafetyTelemetryReport {
    SafetyTelemetryReport {
        counters: counters.snapshot(),
        quota: quota.snapshot(),
        recent_blocked_attempts: audit.recent(recent_limit),
        wave: "wave8",
    }
}
