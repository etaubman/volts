//! Opt-in Desk Performance controls. Every switch defaults off.
//!
//! P01 freezes negotiation, rejection and diagnostics. P10 freezes the
//! latest-state contract. Neither revision emits new frames or changes
//! default JSON sessions. New capabilities stay unadvertised until the
//! matching mode is implemented and passing its acceptance tests.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Value};

pub const MULTI_TOPIC: &str = "dx_multi_topic_publish_v1";
pub const VIEW_BATCH: &str = "dx_view_batch_v1";

/// Operator switches for tracks A–D and shadow comparison.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeskPerformanceConfig {
    pub multi_topic_publish: bool,
    pub dx_commit_wake: bool,
    pub dx_view_batches: bool,
    pub dx_share_plans: bool,
    pub dx_plan_shadow: bool,
    /// Positive list of topics eligible for latest-state delivery. Empty means none.
    pub replaceable_topics: Vec<String>,
}

/// Advertised latest-state periods in milliseconds.
pub const VIEW_BATCH_PERIODS_MS: [u64; 4] = [50, 100, 250, 500];
pub const VIEW_BATCH_DEFAULT_PERIOD_MS: u64 = 250;
pub const VIEW_BATCH_MAX_PARTS: u64 = 16;
pub const VIEW_BATCH_MAX_GROUP_BYTES: u64 = 4 * 1024 * 1024;
pub const VIEW_BATCH_MAX_CHANGED_KEYS: u64 = 256;

impl DeskPerformanceConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.dx_view_batches && !self.dx_commit_wake {
            return Err("dx-view-batches requires dx-commit-wake".into());
        }
        if self.dx_share_plans && !self.dx_commit_wake {
            return Err("dx-share-plans requires dx-commit-wake".into());
        }
        if self.dx_plan_shadow && !self.dx_share_plans {
            return Err("dx-plan-shadow requires dx-share-plans".into());
        }
        Ok(())
    }

    pub fn diagnostics(&self) -> Value {
        json!({
            "requested": {
                "multiTopicPublish": self.multi_topic_publish,
                "dxCommitWake": self.dx_commit_wake,
                "dxViewBatches": self.dx_view_batches,
                "dxSharePlans": self.dx_share_plans,
                "dxPlanShadow": self.dx_plan_shadow,
            },
            "effective": {
                "multiTopicPublish": self.multi_topic_publish,
                "dxCommitWake": self.dx_commit_wake,
                "dxViewBatches": self.dx_view_batches && self.dx_commit_wake,
                "dxSharePlans": self.dx_share_plans && self.dx_commit_wake,
                "dxPlanShadow": self.dx_plan_shadow && self.dx_share_plans,
            },
            "fallback": {
                "multiTopicPublish": if self.multi_topic_publish { "idle-until-negotiated-request" } else { "serial-default" },
                "dxCommitWake": if self.dx_commit_wake { "event-driven" } else { "20ms-poll" },
                "dxViewBatches": if self.dx_view_batches { "latest-on-opt-in" } else { "exact-default" },
                "dxSharePlans": if self.dx_plan_shadow && self.dx_share_plans {
                    "shadow-registry"
                } else if self.dx_share_plans {
                    "private-until-later-phase"
                } else {
                    "private-default"
                },
            },
            "bounds": {
                "maxTopicBuckets": crate::publish_stage::MAX_TOPIC_BUCKETS,
                "maxDispatchLanes": crate::publish_stage::MAX_DISPATCH_LANES,
                "maxResultSlots": crate::publish_stage::MAX_RESULT_SLOTS,
                "maxDxSessionBytes": 4 * 1024 * 1024,
                "sharedHistoryBytes": 4 * 1024 * 1024,
                "sharedHistoryRevisions": 256,
                "viewBatchPeriodsMs": VIEW_BATCH_PERIODS_MS,
                "viewBatchDefaultPeriodMs": VIEW_BATCH_DEFAULT_PERIOD_MS,
                "viewBatchMaxParts": VIEW_BATCH_MAX_PARTS,
                "viewBatchMaxGroupBytes": VIEW_BATCH_MAX_GROUP_BYTES,
                "viewBatchMaxChangedKeys": VIEW_BATCH_MAX_CHANGED_KEYS,
                "replaceableTopics": self.replaceable_topics,
                "viewBatchCapability": VIEW_BATCH,
            },
            "traceEnabled": trace_enabled(),
        })
    }
}

/// Session-local negotiation result. Multi-topic publish stays unadvertised.
#[derive(Clone, Debug, Default)]
pub struct DeskNegotiation {
    pub multi_topic: bool,
    pub view_batch: bool,
}

impl DeskNegotiation {
    pub fn offer(
        &mut self,
        offers: &[String],
        versions: &mut Value,
        config: &DeskPerformanceConfig,
        root: bool,
    ) {
        // Advertise a capability only after that mode works. Switches may be on
        // for diagnostics, but WELCOME must not list an unimplemented mode.
        self.multi_topic = false;
        self.view_batch = false;
        let wants = |name: &str| offers.iter().any(|offer| offer == name);
        if root
            && config.dx_view_batches
            && config.dx_commit_wake
            && wants("dx_extensions_v1")
            && wants("dx_live_query_v1")
            && wants(VIEW_BATCH)
        {
            self.view_batch = true;
            versions[VIEW_BATCH] = json!({
                "version": 1,
                "requires": ["dx_extensions_v1", "dx_live_query_v1"],
                "periodsMs": VIEW_BATCH_PERIODS_MS,
                "defaultPeriodMs": VIEW_BATCH_DEFAULT_PERIOD_MS,
                "maxParts": VIEW_BATCH_MAX_PARTS,
                "maxGroupBytes": VIEW_BATCH_MAX_GROUP_BYTES,
                "maxChangedKeys": VIEW_BATCH_MAX_CHANGED_KEYS,
            });
        }
    }
}

fn latest_requested(req: &Value) -> bool {
    req.get("delivery").and_then(Value::as_str) == Some("latest")
        || req.get("scope").is_some()
        || req.get("periodMs").is_some()
}

fn topic_approved(config: &DeskPerformanceConfig, topic: &str) -> bool {
    config
        .replaceable_topics
        .iter()
        .any(|allowed| allowed == topic)
}

/// Reject a new-mode field before the request can change state.
pub fn reject_new_mode(
    req: &Value,
    negotiated: &DeskNegotiation,
    config: &DeskPerformanceConfig,
) -> Option<Value> {
    let rid = req.get("rid").and_then(Value::as_str).unwrap_or("0");
    let op = req.get("op").and_then(Value::as_str).unwrap_or("");
    if op == "PUBLISH" && req.get("independentTopics") == Some(&Value::Bool(true)) {
        if !negotiated.multi_topic {
            return Some(error(
                rid,
                "UNSUPPORTED_CAPABILITY",
                "independentTopics requires dx_multi_topic_publish_v1",
            ));
        }
        return Some(error(
            rid,
            "UNSUPPORTED",
            "independent-topic publish is negotiated but not active in this revision",
        ));
    }
    if latest_requested(req) {
        if op != "SUBSCRIBE_QUERY" {
            return Some(error(
                rid,
                "UNSUPPORTED",
                "latest-state delivery is refused on this stream",
            ));
        }
        if req.get("delivery").and_then(Value::as_str) != Some("latest") {
            return Some(error(
                rid,
                "UNSUPPORTED",
                "latest-state fields require delivery=latest",
            ));
        }
        if !negotiated.view_batch {
            return Some(error(
                rid,
                "UNSUPPORTED_CAPABILITY",
                "delivery=latest requires dx_view_batch_v1",
            ));
        }
        if req.get("scope").and_then(Value::as_str) != Some("replaceable_state") {
            return Some(error(
                rid,
                "UNSUPPORTED",
                "latest-state delivery requires scope=replaceable_state",
            ));
        }
        if let Some(period) = req.get("periodMs") {
            let Some(ms) = period.as_u64() else {
                return Some(error(
                    rid,
                    "UNSUPPORTED",
                    "periodMs must be an advertised integer",
                ));
            };
            if !VIEW_BATCH_PERIODS_MS.contains(&ms) {
                return Some(error(
                    rid,
                    "UNSUPPORTED",
                    "periodMs is not an advertised period",
                ));
            }
        }
        if !config.dx_view_batches || !config.dx_commit_wake {
            return Some(error(
                rid,
                "UNSUPPORTED",
                "latest-state delivery is not enabled",
            ));
        }
        let topic = req.get("topic").and_then(Value::as_str).unwrap_or("");
        if !topic_approved(config, topic) {
            return Some(error(
                rid,
                "UNSUPPORTED",
                "topic is not approved for latest-state delivery",
            ));
        }
        None
    } else {
        None
    }
}

fn error(rid: &str, code: &str, message: &str) -> Value {
    json!({"op":"ERROR","rid":rid,"code":code,"retryable":false,"message":message})
}

static TRACE_ON: AtomicBool = AtomicBool::new(false);
static TRACE_INIT: OnceLock<()> = OnceLock::new();

fn trace_enabled() -> bool {
    TRACE_INIT.get_or_init(|| {
        let on = std::env::var("VOLTS_DESK_TRACE").ok().as_deref() == Some("on");
        TRACE_ON.store(on, Ordering::Relaxed);
    });
    TRACE_ON.load(Ordering::Relaxed)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishSample {
    pub conn_id: u64,
    pub ordinal: u64,
    pub stage: &'static str,
    pub complete: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveSample {
    pub generation: String,
    pub cursor: u64,
    pub stage: &'static str,
    pub complete: bool,
}

#[derive(Default)]
struct TraceLog {
    publish: Vec<PublishSample>,
    live: Vec<LiveSample>,
    inactive_publish: u64,
    inactive_live: u64,
}

fn log() -> &'static Mutex<TraceLog> {
    static LOG: OnceLock<Mutex<TraceLog>> = OnceLock::new();
    LOG.get_or_init(|| Mutex::new(TraceLog::default()))
}

/// Record a publish stage. No-op when tracing is off.
pub fn sample_publish(conn_id: u64, ordinal: u64, stage: &'static str, complete: bool) {
    if !trace_enabled() {
        if let Ok(mut guard) = log().lock() {
            guard.inactive_publish = guard.inactive_publish.saturating_add(1);
        }
        return;
    }
    if let Ok(mut guard) = log().lock() {
        guard.publish.push(PublishSample {
            conn_id,
            ordinal,
            stage,
            complete,
        });
    }
}

/// Record a live stage. No-op when tracing is off.
pub fn sample_live(generation: &str, cursor: u64, stage: &'static str, complete: bool) {
    if !trace_enabled() {
        if let Ok(mut guard) = log().lock() {
            guard.inactive_live = guard.inactive_live.saturating_add(1);
        }
        return;
    }
    if let Ok(mut guard) = log().lock() {
        guard.live.push(LiveSample {
            generation: generation.to_string(),
            cursor,
            stage,
            complete,
        });
    }
}

pub fn cancel_publish(conn_id: u64, ordinal: u64) {
    if !trace_enabled() {
        return;
    }
    if let Ok(mut guard) = log().lock() {
        guard.publish.push(PublishSample {
            conn_id,
            ordinal,
            stage: "cancel",
            complete: false,
        });
    }
}

pub fn snapshot() -> Value {
    let guard = log().lock().unwrap_or_else(|poison| poison.into_inner());
    json!({
        "enabled": trace_enabled(),
        "inactivePublishSamples": guard.inactive_publish,
        "inactiveLiveSamples": guard.inactive_live,
        "publish": guard.publish.iter().map(|sample| json!({
            "connId": sample.conn_id,
            "ordinal": sample.ordinal,
            "stage": sample.stage,
            "complete": sample.complete,
        })).collect::<Vec<_>>(),
        "live": guard.live.iter().map(|sample| json!({
            "generation": sample.generation,
            "cursor": sample.cursor,
            "stage": sample.stage,
            "complete": sample.complete,
        })).collect::<Vec<_>>(),
    })
}

/// Test helper: force tracing without reading the process environment again.
pub fn set_trace_for_test(on: bool) {
    TRACE_INIT.get_or_init(|| {});
    TRACE_ON.store(on, Ordering::Relaxed);
    if let Ok(mut guard) = log().lock() {
        *guard = TraceLog::default();
    }
}

static CONN_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn next_conn_id() -> u64 {
    CONN_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_off_and_valid() {
        let config = DeskPerformanceConfig::default();
        assert_eq!(config, DeskPerformanceConfig::default());
        assert!(config.validate().is_ok());
        assert!(!config.multi_topic_publish);
    }

    #[test]
    fn rejects_unsupported_combinations() {
        let mut config = DeskPerformanceConfig {
            dx_view_batches: true,
            ..DeskPerformanceConfig::default()
        };
        assert!(config.validate().is_err());
        config.dx_commit_wake = true;
        assert!(config.validate().is_ok());
        config.dx_plan_shadow = true;
        assert!(config.validate().is_err());
    }

    #[test]
    fn unnegotiated_new_mode_is_rejected() {
        let negotiated = DeskNegotiation::default();
        let publish = json!({"op":"PUBLISH","rid":"p","independentTopics":true});
        let config = DeskPerformanceConfig::default();
        let err = reject_new_mode(&publish, &negotiated, &config).unwrap();
        assert_eq!(err["code"], "UNSUPPORTED_CAPABILITY");
        let query = json!({"op":"SUBSCRIBE_QUERY","rid":"q","delivery":"latest"});
        let err = reject_new_mode(&query, &negotiated, &config).unwrap();
        assert_eq!(err["code"], "UNSUPPORTED_CAPABILITY");
        let ordinary = json!({"op":"PUBLISH","rid":"p"});
        assert!(reject_new_mode(&ordinary, &negotiated, &config).is_none());
        let negotiated = DeskNegotiation {
            view_batch: true,
            ..DeskNegotiation::default()
        };
        let config = DeskPerformanceConfig {
            dx_commit_wake: true,
            dx_view_batches: true,
            replaceable_topics: vec!["book0".into()],
            ..DeskPerformanceConfig::default()
        };
        let feed = json!({"op":"SUBSCRIBE_CHANGES","rid":"c","delivery":"latest"});
        assert_eq!(
            reject_new_mode(&feed, &negotiated, &config).unwrap()["code"],
            "UNSUPPORTED"
        );
        let unapproved = json!({
            "op":"SUBSCRIBE_QUERY","rid":"q","topic":"events",
            "delivery":"latest","scope":"replaceable_state","periodMs":250
        });
        assert_eq!(
            reject_new_mode(&unapproved, &negotiated, &config).unwrap()["message"],
            "topic is not approved for latest-state delivery"
        );
        let approved = json!({
            "op":"SUBSCRIBE_QUERY","rid":"q","topic":"book0",
            "delivery":"latest","scope":"replaceable_state","periodMs":250
        });
        assert!(reject_new_mode(&approved, &negotiated, &config).is_none());
    }

    #[test]
    fn enabled_switches_advertise_view_batch_only_after_live_conflation() {
        let mut negotiated = DeskNegotiation::default();
        let mut versions = json!({});
        let config = DeskPerformanceConfig {
            multi_topic_publish: true,
            dx_commit_wake: true,
            dx_view_batches: true,
            dx_share_plans: true,
            dx_plan_shadow: true,
            ..DeskPerformanceConfig::default()
        };
        negotiated.offer(
            &[
                "dx_extensions_v1".into(),
                "dx_live_query_v1".into(),
                MULTI_TOPIC.into(),
                VIEW_BATCH.into(),
            ],
            &mut versions,
            &config,
            true,
        );
        assert!(!negotiated.multi_topic);
        assert!(negotiated.view_batch);
        assert!(versions.get(MULTI_TOPIC).is_none());
        assert_eq!(versions[VIEW_BATCH]["version"], 1);
    }

    #[test]
    fn frozen_thresholds_match_ratified_values() {
        let frozen: Value = serde_json::from_str(include_str!(
            "../../../docs/desk-performance/frozen-thresholds.json"
        ))
        .expect("frozen threshold ledger");
        assert_eq!(frozen["ratifiedAt"], "2026-12-31T23:34:00Z");
        assert_eq!(frozen["decision"], "Approve the thresholds as proposed.");
        assert_eq!(frozen["frozen"], true);
        let rows = frozen["thresholds"].as_array().expect("thresholds");
        assert_eq!(rows.len(), 16);
        let expected = [
            (
                "A-benefit",
                ">=15% more sustainable correctly acknowledged writes/s at the same latency ceiling, or >=20% less broker CPU per million writes at a fixed fully driven rate",
            ),
            (
                "A-guardrail",
                "p99 ACK <=1.05x control at fixed matched load; per-topic FIFO, strict fallback and serial default unchanged",
            ),
            (
                "B-benefit",
                ">=75% lower p99 commit-to-worker-start on sparse DX streams; no polling-dependent residual backlog",
            ),
            (
                "B-guardrail",
                "no missed last write, busy spin or interior transaction cut; p99 regression <=5% on protected mixed streams",
            ),
            (
                "C-benefit",
                ">=90% fewer market application messages and >=50% fewer projected row constructions vs fully driven exact streams",
            ),
            (
                "C-guardrail",
                "exact protected trace; <=500 ms model freshness; zero partial windows",
            ),
            (
                "D-benefit",
                ">=80% fewer predicate evaluations and >=20% lower broker CPU at identical output semantics",
            ),
            (
                "D-guardrail",
                "no private result divergence; unique-plan workload within 5% CPU and p99, or sharing disabled for that class",
            ),
            ("changed-row-display-p99", "<=500 ms"),
            ("all-user-stricter-pooled-p99", "<=500 ms"),
            (
                "healthy-reader-steady-age",
                "<=500 ms per healthy reader during steady periods",
            ),
            (
                "repair-p99",
                "<=5 s from network resume to validated live image under retained history",
            ),
            (
                "drain",
                "all clients reconciled within the declared 30 s drain in D1/D2/D4",
            ),
            (
                "rate-gate",
                "generator >=95% of requested rate; exact total ACK count per lane",
            ),
            (
                "sustained-70k",
                "each lane >=99% over the measured interval and no increasing debt",
            ),
            ("broker-memory-cap", "3072 MiB"),
        ];
        for (index, (id, value)) in expected.iter().enumerate() {
            assert_eq!(rows[index]["id"], *id);
            assert_eq!(rows[index]["value"], *value);
        }
    }

    #[test]
    fn cancelled_samples_keep_connection_identity() {
        set_trace_for_test(true);
        sample_publish(7, 1, "admit", true);
        cancel_publish(7, 1);
        sample_publish(8, 1, "admit", true);
        let snap = snapshot();
        let rows = snap["publish"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1]["complete"], false);
        assert_eq!(rows[1]["connId"], 7);
        assert_eq!(rows[2]["connId"], 8);
        assert_eq!(rows[2]["ordinal"], 1);
        set_trace_for_test(false);
        sample_publish(9, 2, "admit", true);
        let snap = snapshot();
        assert_eq!(snap["enabled"], false);
        assert!(snap["inactivePublishSamples"].as_u64().unwrap() >= 1);
        assert!(snap["publish"].as_array().unwrap().is_empty());
    }
}
