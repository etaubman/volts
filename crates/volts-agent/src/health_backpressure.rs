//! Deterministic broker health and backpressure narratives for AI triage.

use serde::{Deserialize, Serialize};
use volts_instrument::{AllocationSnapshot, QueueSnapshot};

/// Broker metrics slice safe to pass from `/metrics` or admin without locking the hot path.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerHealthInput {
    pub received: u64,
    pub committed: u64,
    pub enqueued: u64,
    pub transmitted: u64,
    pub rejected: u64,
    pub snapshot_overruns: u64,
    pub queues: QueueSnapshot,
    pub allocation: AllocationSnapshot,
    pub slow_backlogged: u64,
    pub slow_dropped_newest: u64,
    pub slow_dropped_oldest: u64,
    pub slow_disconnects: u64,
    pub wal_fenced_lanes: u64,
    pub wal_inline_syncs: u64,
    pub recovery_status: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthFinding {
    pub code: String,
    pub severity: Severity,
    pub narrative: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthReport {
    pub overall_severity: Severity,
    pub findings: Vec<HealthFinding>,
    pub summary: String,
}

/// When AI copilot telemetry drops frames but core trading slow signals stay quiet, isolation is working.
pub fn copilot_isolation_finding(
    ai_slow_drops: u64,
    core_slow_disconnects: u64,
) -> Option<HealthFinding> {
    if ai_slow_drops >= 16 && core_slow_disconnects == 0 {
        Some(HealthFinding {
            code: "wave8_ai_isolated".into(),
            severity: Severity::Info,
            narrative: "AI copilot / telemetry slow-consumer drops are contained; core trading \
                topics show no matching disconnect pressure."
                .into(),
        })
    } else {
        None
    }
}

/// Inspect queues, slow consumers, and memory signals; emit plain-English root causes.
pub fn explain_broker_health(input: &BrokerHealthInput) -> HealthReport {
    let mut findings = Vec::new();

    if input.enqueued > input.transmitted.saturating_mul(2).max(1_000) {
        findings.push(HealthFinding {
            code: "delivery_backlog".into(),
            severity: Severity::Warning,
            narrative:
                "Enqueued messages are outpacing transmission: delivery queues are building \
                and subscribers are not keeping up with publishers."
                    .into(),
        });
    }

    if input.queues.delivery_depth > 512 || input.queues.ingress_depth > 512 {
        findings.push(HealthFinding {
            code: "queue_depth_high".into(),
            severity: Severity::Warning,
            narrative: format!(
                "Ingress depth {} and delivery depth {} indicate sustained backpressure in broker queues.",
                input.queues.ingress_depth, input.queues.delivery_depth
            ),
        });
    }

    if input.queues.enqueue_rejected > 0 {
        findings.push(HealthFinding {
            code: "enqueue_rejected".into(),
            severity: Severity::Critical,
            narrative: format!(
                "{} publishes were rejected because bounded queues were full; producers may be blocked or shedding.",
                input.queues.enqueue_rejected
            ),
        });
    }

    if input.slow_dropped_newest > 0 || input.slow_dropped_oldest > 0 {
        findings.push(HealthFinding {
            code: "frames_dropped".into(),
            severity: Severity::Warning,
            narrative: format!(
                "Slow-consumer policy dropped {} newest and {} oldest frames while catching up.",
                input.slow_dropped_newest, input.slow_dropped_oldest
            ),
        });
    }

    if input.slow_disconnects > 0 {
        findings.push(HealthFinding {
            code: "slow_disconnect".into(),
            severity: Severity::Warning,
            narrative: format!(
                "{} subscriptions were disconnected under the slow-client disconnect policy.",
                input.slow_disconnects
            ),
        });
    }

    if input.slow_backlogged > 10_000 {
        findings.push(HealthFinding {
            code: "slow_backlog".into(),
            severity: Severity::Critical,
            narrative: "Large slow-client backlog suggests one or more readers are stalled while the broker buffers changes.".into(),
        });
    }

    if input.allocation.retained_bytes > 0
        && input.allocation.retained_bytes
            >= input.allocation.high_water_bytes.saturating_mul(9) / 10
    {
        findings.push(HealthFinding {
            code: "memory_pressure".into(),
            severity: Severity::Critical,
            narrative: "Broker allocation counters are near the high-water mark; memory pressure may trigger evictions or rejections.".into(),
        });
    }

    if input.allocation.rejected_reservations > 0 {
        findings.push(HealthFinding {
            code: "allocation_rejected".into(),
            severity: Severity::Warning,
            narrative: format!(
                "{} buffer reservations were rejected under memory limits.",
                input.allocation.rejected_reservations
            ),
        });
    }

    if input.wal_fenced_lanes > 0 {
        findings.push(HealthFinding {
            code: "wal_fenced".into(),
            severity: Severity::Critical,
            narrative: format!(
                "{} durable lanes are fenced after WAL sync failure; publishes to those lanes are fail-closed.",
                input.wal_fenced_lanes
            ),
        });
    }

    if input.wal_inline_syncs > 100 {
        findings.push(HealthFinding {
            code: "wal_inline_sync".into(),
            severity: Severity::Warning,
            narrative: "Publishers are paying for inline WAL fsyncs, which usually means the background flusher cannot keep up.".into(),
        });
    }

    if input.snapshot_overruns > 0 {
        findings.push(HealthFinding {
            code: "snapshot_overrun".into(),
            severity: Severity::Warning,
            narrative: "Snapshot subscriptions exceeded their catch-up bound; clients may see partial snapshots until they resume.".into(),
        });
    }

    if input.rejected > 0 && input.received > 0 {
        let rate = input.rejected as f64 / input.received as f64;
        if rate > 0.05 {
            findings.push(HealthFinding {
                code: "high_reject_rate".into(),
                severity: Severity::Warning,
                narrative: format!(
                    "{:.1}% of ingress frames were rejected; check schema, entitlements, or payload limits.",
                    rate * 100.0
                ),
            });
        }
    }

    if !input.recovery_status.is_empty() && input.recovery_status != "ready" {
        findings.push(HealthFinding {
            code: "recovery_incomplete".into(),
            severity: Severity::Warning,
            narrative: format!(
                "Broker recovery status is '{}'; some topics may still be replaying or awaiting checkpoints.",
                input.recovery_status
            ),
        });
    }

    if findings.is_empty() {
        findings.push(HealthFinding {
            code: "healthy".into(),
            severity: Severity::Info,
            narrative: "Queues, slow-consumer counters, and WAL signals are within normal bounds."
                .into(),
        });
    }

    let overall = findings
        .iter()
        .map(|f| f.severity)
        .max_by(|a, b| severity_ord(*a).cmp(&severity_ord(*b)))
        .unwrap_or(Severity::Info);

    let summary = if overall == Severity::Info {
        "Broker health looks nominal.".into()
    } else {
        format!(
            "Broker health needs attention ({} findings, worst severity {:?}).",
            findings.len(),
            overall
        )
    };

    HealthReport {
        overall_severity: overall,
        findings,
        summary,
    }
}

fn severity_ord(s: Severity) -> u8 {
    match s {
        Severity::Info => 0,
        Severity::Warning => 1,
        Severity::Critical => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_instrument::{AllocationSnapshot, QueueSnapshot};

    fn baseline() -> BrokerHealthInput {
        BrokerHealthInput {
            received: 10_000,
            committed: 10_000,
            enqueued: 10_000,
            transmitted: 10_000,
            rejected: 0,
            snapshot_overruns: 0,
            queues: QueueSnapshot {
                ingress_depth: 0,
                ingress_delay_ns: 0,
                delivery_depth: 0,
                delivery_delay_ns: 0,
                credits_returned: 0,
                enqueue_rejected: 0,
            },
            allocation: AllocationSnapshot {
                allocations: 0,
                bytes_allocated: 0,
                pool_hits: 0,
                pool_misses: 0,
                retained_bytes: 100,
                high_water_bytes: 1_000_000,
                rejected_reservations: 0,
            },
            slow_backlogged: 0,
            slow_dropped_newest: 0,
            slow_dropped_oldest: 0,
            slow_disconnects: 0,
            wal_fenced_lanes: 0,
            wal_inline_syncs: 0,
            recovery_status: "ready".into(),
        }
    }

    #[test]
    fn healthy_baseline() {
        let r = explain_broker_health(&baseline());
        assert_eq!(r.overall_severity, Severity::Info);
    }

    #[test]
    fn detects_queue_rejection() {
        let mut b = baseline();
        b.queues.enqueue_rejected = 5;
        let r = explain_broker_health(&b);
        assert_eq!(r.overall_severity, Severity::Critical);
    }
}
