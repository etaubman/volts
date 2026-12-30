//! Independently switchable runtime experiments (issue #129 and related).

#[cfg(not(test))]
use std::sync::OnceLock;
use std::time::Duration;

use crate::subscriber_delivery::DrainBudget;

#[derive(Debug, Clone)]
struct RuntimeTuning {
    ready_only_scheduling: bool,
    shared_foreground_budget: bool,
    bounded_conflation_close: bool,
    bounded_conflation_min_keys: usize,
    conflation_close_slice: usize,
    bounded_commit_runs: bool,
    commit_run_max_items: usize,
    commit_run_max_hold: Duration,
    ws_ready_prefix_batch: bool,
    prepared_doc_enabled: bool,
    ws_ready_prefix_max_frames: usize,
    ws_ready_prefix_max_bytes: usize,
    foreground_hold_frames: usize,
    foreground_hold_bytes: usize,
    foreground_hold_deadline_us: Option<u64>,
    dedicated_topic_owner: bool,
    topic_owner_pin: bool,
    topic_owner_recv_max_items: usize,
    topic_owner_turn_max_items: usize,
    topic_owner_turn_max_bytes: usize,
    topic_owner_turn_max_hold: Duration,
    topic_owner_post_run_yield: bool,
    owner_spin: Duration,
    busy_run_limit: usize,
}

fn env_truthy_default_true(name: &str) -> bool {
    match std::env::var(name).ok().as_deref().map(str::trim) {
        None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
            true
        }
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(default)
}

fn env_u64_positive(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|us| *us > 0)
}

fn env_truthy_or_default(name: &str, default: bool) -> bool {
    match std::env::var(name).ok().as_deref().map(str::trim) {
        None | Some("") => default,
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => true,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

fn load_runtime_tuning() -> RuntimeTuning {
    let bounded_commit_runs = env_truthy_default_true("VOLTS_BOUNDED_COMMIT_RUNS");
    RuntimeTuning {
        ready_only_scheduling: env_truthy_default_true("VOLTS_READY_ONLY_SCHEDULING"),
        shared_foreground_budget: env_truthy_default_true("VOLTS_SHARED_FOREGROUND_BUDGET"),
        bounded_conflation_close: env_truthy_default_true("VOLTS_BOUNDED_CONFLATION_CLOSE"),
        bounded_conflation_min_keys: env_usize("VOLTS_BOUNDED_CONFLATION_MIN_KEYS", 65_536),
        conflation_close_slice: env_usize("VOLTS_CONFLATION_CLOSE_SLICE", 1024),
        bounded_commit_runs,
        commit_run_max_items: env_usize("VOLTS_COMMIT_RUN_MAX_ITEMS", 16),
        commit_run_max_hold: Duration::from_micros(
            env_u64_positive("VOLTS_COMMIT_RUN_MAX_HOLD_US").unwrap_or(500),
        ),
        ws_ready_prefix_batch: env_truthy_default_true("VOLTS_WS_READY_PREFIX_BATCH"),
        prepared_doc_enabled: env_truthy_default_true("VOLTS_PREPARED_DOC"),
        ws_ready_prefix_max_frames: env_usize("VOLTS_WS_READY_PREFIX_MAX_FRAMES", 1024),
        ws_ready_prefix_max_bytes: env_usize("VOLTS_WS_READY_PREFIX_MAX_BYTES", 256 * 1024),
        foreground_hold_frames: env_usize("VOLTS_FOREGROUND_HOLD_FRAMES", 32),
        foreground_hold_bytes: env_usize("VOLTS_FOREGROUND_HOLD_BYTES", 32 * 1024),
        foreground_hold_deadline_us: env_u64_positive("VOLTS_FOREGROUND_HOLD_DEADLINE_US"),
        dedicated_topic_owner: env_truthy_default_true("VOLTS_DEDICATED_TOPIC_OWNER"),
        topic_owner_pin: env_truthy_default_false("VOLTS_TOPIC_OWNER_PIN"),
        topic_owner_recv_max_items: env_usize("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", 64),
        topic_owner_turn_max_items: env_usize("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", 64),
        topic_owner_turn_max_bytes: env_usize("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES", 128 * 1024),
        topic_owner_turn_max_hold: Duration::from_micros(
            env_u64_positive("VOLTS_TOPIC_OWNER_TURN_MAX_US").unwrap_or(50),
        ),
        owner_spin: Duration::from_micros(
            std::env::var("VOLTS_TOPIC_OWNER_SPIN_US")
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0)
                .min(32),
        ),
        busy_run_limit: env_usize("VOLTS_BUSY_PUBLISH_RUN", 64).min(crate::server::MAX_PUBLISH_RUN),
        topic_owner_post_run_yield: env_truthy_or_default(
            "VOLTS_TOPIC_OWNER_POST_RUN_YIELD",
            bounded_commit_runs,
        ),
    }
}

fn env_truthy_default_false(name: &str) -> bool {
    match std::env::var(name).ok().as_deref().map(str::trim) {
        None | Some("") | Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => {
            false
        }
        Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => true,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

#[cfg(not(test))]
static RUNTIME_TUNING: OnceLock<RuntimeTuning> = OnceLock::new();

#[inline]
fn with_tuning<R>(f: impl FnOnce(&RuntimeTuning) -> R) -> R {
    #[cfg(not(test))]
    {
        f(RUNTIME_TUNING.get_or_init(load_runtime_tuning))
    }
    #[cfg(test)]
    {
        let live = load_runtime_tuning();
        f(&live)
    }
}

/// Schedule only subscriber drains that can make progress (sink has room).
pub(crate) fn ready_only_scheduling() -> bool {
    with_tuning(|t| t.ready_only_scheduling)
}

/// One foreground old-work budget per owner hold across subscriptions.
pub(crate) fn shared_foreground_budget() -> bool {
    with_tuning(|t| t.shared_foreground_budget)
}

/// Incrementally close large conflation windows instead of sorting the whole map at once.
pub(crate) fn bounded_conflation_close() -> bool {
    with_tuning(|t| t.bounded_conflation_close)
}

/// Distinct keys in the open window before incremental close is used.
pub(crate) fn bounded_conflation_min_keys() -> usize {
    with_tuning(|t| t.bounded_conflation_min_keys)
}

/// Keys moved from active to draining per close step.
pub(crate) fn conflation_close_slice() -> usize {
    with_tuning(|t| t.conflation_close_slice)
}

/// Cap fused publisher runs per topic-lane drain (issue #151 / C2).
pub(crate) fn bounded_commit_runs() -> bool {
    with_tuning(|t| t.bounded_commit_runs)
}

/// Publisher runs fused into one `recv_many` when bounded commit runs are enabled.
pub(crate) fn commit_run_max_items() -> usize {
    with_tuning(|t| t.commit_run_max_items)
}

/// Topic-lock hold time before `commit_run` yields (microseconds).
pub(crate) fn commit_run_max_hold() -> Duration {
    with_tuning(|t| t.commit_run_max_hold)
}

/// Dedicated per-topic owner thread with a private single-thread runtime (issue #167; default on).
pub(crate) fn dedicated_topic_owner_enabled() -> bool {
    with_tuning(|t| t.dedicated_topic_owner)
}

/// Pin each new topic-owner thread to an allowed CPU (opt-in).
pub(crate) fn topic_owner_pin_enabled() -> bool {
    with_tuning(|t| t.topic_owner_pin)
}

/// Ready runs drained per `recv_many` on the dedicated owner path (issue F17.3 / W1).
pub(crate) fn topic_owner_recv_max_items() -> usize {
    with_tuning(|t| t.topic_owner_recv_max_items)
}

/// Max encoded writes per topic-lock hold on the dedicated owner path.
pub(crate) fn topic_owner_turn_max_items() -> usize {
    with_tuning(|t| t.topic_owner_turn_max_items)
}

/// Max encoded bytes per topic-lock hold on the dedicated owner path.
pub(crate) fn topic_owner_turn_max_bytes() -> usize {
    with_tuning(|t| t.topic_owner_turn_max_bytes)
}

/// Max topic-lock hold time on the dedicated owner path.
pub(crate) fn topic_owner_turn_max_hold() -> Duration {
    with_tuning(|t| t.topic_owner_turn_max_hold)
}

/// Upper bound for polling after a burst. Never spin on a shared worker.
pub(crate) fn owner_spin() -> Duration {
    with_tuning(|t| {
        if t.dedicated_topic_owner {
            t.owner_spin
        } else {
            Duration::ZERO
        }
    })
}

pub(crate) fn busy_run_limit() -> usize {
    with_tuning(|t| t.busy_run_limit)
}

/// Yield the topic owner after a fused drain when the hold budget is exhausted.
pub(crate) fn topic_owner_post_run_yield() -> bool {
    with_tuning(|t| t.topic_owner_post_run_yield)
}

/// Coalesce contiguous frames already waiting on the session writer before flush (D3).
pub(crate) fn ws_ready_prefix_batch() -> bool {
    with_tuning(|t| t.ws_ready_prefix_batch)
}

/// Specialized flat-object document writer on the publish path (T01; default on).
pub(crate) fn prepared_doc_enabled() -> bool {
    with_tuning(|t| t.prepared_doc_enabled)
}

/// Max logical frames in one ready-prefix coalesce (session writer path).
pub(crate) fn ws_ready_prefix_max_frames() -> usize {
    with_tuning(|t| t.ws_ready_prefix_max_frames)
}

/// Max payload bytes in one ready-prefix coalesce (session writer path).
pub(crate) fn ws_ready_prefix_max_bytes() -> usize {
    with_tuning(|t| t.ws_ready_prefix_max_bytes)
}

/// Foreground drain caps for one owner hold (shared across subscribers when enabled).
pub(crate) fn foreground_hold_budget() -> DrainBudget {
    with_tuning(|t| {
        let deadline = t
            .foreground_hold_deadline_us
            .map(|us| std::time::Instant::now() + Duration::from_micros(us));
        DrainBudget {
            max_frames: t.foreground_hold_frames,
            max_bytes: t.foreground_hold_bytes,
            deadline,
        }
    })
}

#[cfg(test)]
pub(crate) static TUNING_ENV_LOCK: std::sync::LazyLock<std::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(()));

#[cfg(test)]
pub(crate) fn tuning_env_lock() -> std::sync::MutexGuard<'static, ()> {
    TUNING_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_doc_defaults_on() {
        let _guard = tuning_env_lock();
        std::env::remove_var("VOLTS_PREPARED_DOC");
        assert!(prepared_doc_enabled());
        std::env::set_var("VOLTS_PREPARED_DOC", "off");
        assert!(!prepared_doc_enabled());
        std::env::remove_var("VOLTS_PREPARED_DOC");
    }

    #[test]
    fn dedicated_topic_owner_defaults_on() {
        let _guard = tuning_env_lock();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        assert!(dedicated_topic_owner_enabled());
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        assert!(!dedicated_topic_owner_enabled());
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
    }

    #[test]
    fn topic_owner_turn_tuning_defaults() {
        let _guard = tuning_env_lock();
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        assert_eq!(topic_owner_recv_max_items(), 64);
        assert_eq!(topic_owner_turn_max_items(), 64);
        assert_eq!(topic_owner_turn_max_bytes(), 128 * 1024);
        assert_eq!(topic_owner_turn_max_hold(), Duration::from_micros(50));
    }

    #[test]
    fn topic_owner_turn_tuning_honors_explicit_env() {
        let _guard = tuning_env_lock();
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "16");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES", "65536");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "25");
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "8");
        assert_eq!(topic_owner_recv_max_items(), 8);
        assert_eq!(topic_owner_turn_max_items(), 16);
        assert_eq!(topic_owner_turn_max_bytes(), 65536);
        assert_eq!(topic_owner_turn_max_hold(), Duration::from_micros(25));
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
    }

    #[test]
    fn commit_run_tuning_defaults_match_legacy_lane_width() {
        let _guard = tuning_env_lock();
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_ITEMS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_HOLD_US");
        assert!(bounded_commit_runs());
        assert_eq!(commit_run_max_items(), 16);
        assert_eq!(commit_run_max_hold(), Duration::from_micros(500));
    }

    #[test]
    fn dedicated_owner_flag_does_not_change_work_grouping_knobs() {
        let _guard = tuning_env_lock();
        std::env::set_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS", "9");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS", "10");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES", "2048");
        std::env::set_var("VOLTS_TOPIC_OWNER_TURN_MAX_US", "33");
        std::env::set_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD", "0");
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        assert_eq!(topic_owner_recv_max_items(), 9);
        assert_eq!(topic_owner_turn_max_items(), 10);
        assert_eq!(topic_owner_turn_max_bytes(), 2048);
        assert_eq!(topic_owner_turn_max_hold(), Duration::from_micros(33));
        assert!(!topic_owner_post_run_yield());
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        assert_eq!(topic_owner_recv_max_items(), 9);
        assert_eq!(topic_owner_turn_max_items(), 10);
        assert_eq!(topic_owner_turn_max_bytes(), 2048);
        assert_eq!(topic_owner_turn_max_hold(), Duration::from_micros(33));
        assert!(!topic_owner_post_run_yield());
        std::env::remove_var("VOLTS_TOPIC_OWNER_RECV_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_ITEMS");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_BYTES");
        std::env::remove_var("VOLTS_TOPIC_OWNER_TURN_MAX_US");
        std::env::remove_var("VOLTS_TOPIC_OWNER_POST_RUN_YIELD");
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
    }

    #[test]
    fn commit_run_tuning_reads_env_independently() {
        let _guard = tuning_env_lock();
        std::env::set_var("VOLTS_BOUNDED_COMMIT_RUNS", "0");
        std::env::set_var("VOLTS_COMMIT_RUN_MAX_ITEMS", "7");
        std::env::set_var("VOLTS_COMMIT_RUN_MAX_HOLD_US", "42");
        assert!(!bounded_commit_runs());
        assert_eq!(commit_run_max_items(), 7);
        assert_eq!(commit_run_max_hold(), Duration::from_micros(42));
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_ITEMS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_HOLD_US");
    }

    #[test]
    fn ws_ready_prefix_batch_defaults_on() {
        std::env::remove_var("VOLTS_WS_READY_PREFIX_BATCH");
        assert!(ws_ready_prefix_batch());
        std::env::set_var("VOLTS_WS_READY_PREFIX_BATCH", "0");
        assert!(!ws_ready_prefix_batch());
        std::env::remove_var("VOLTS_WS_READY_PREFIX_BATCH");
    }

    #[test]
    fn ws_ready_prefix_limits_default_and_override() {
        std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_FRAMES");
        std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_BYTES");
        assert_eq!(ws_ready_prefix_max_frames(), 1024);
        assert_eq!(ws_ready_prefix_max_bytes(), 256 * 1024);
        std::env::set_var("VOLTS_WS_READY_PREFIX_MAX_FRAMES", "16");
        std::env::set_var("VOLTS_WS_READY_PREFIX_MAX_BYTES", "4096");
        assert_eq!(ws_ready_prefix_max_frames(), 16);
        assert_eq!(ws_ready_prefix_max_bytes(), 4096);
        std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_FRAMES");
        std::env::remove_var("VOLTS_WS_READY_PREFIX_MAX_BYTES");
    }

    #[test]
    fn dedicated_wait_and_publisher_limits_are_bounded() {
        let _guard = tuning_env_lock();
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_SPIN_US", "5000");
        std::env::set_var("VOLTS_BUSY_PUBLISH_RUN", "2000");
        assert_eq!(owner_spin(), Duration::from_micros(32));
        assert_eq!(busy_run_limit(), crate::server::MAX_PUBLISH_RUN);
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
        assert_eq!(owner_spin(), Duration::ZERO);
        std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "1");
        std::env::set_var("VOLTS_TOPIC_OWNER_SPIN_US", "0");
        std::env::set_var("VOLTS_BUSY_PUBLISH_RUN", "8");
        assert_eq!(owner_spin(), Duration::ZERO);
        assert_eq!(busy_run_limit(), 8);
        for name in [
            "VOLTS_DEDICATED_TOPIC_OWNER",
            "VOLTS_TOPIC_OWNER_SPIN_US",
            "VOLTS_BUSY_PUBLISH_RUN",
        ] {
            std::env::remove_var(name);
        }
    }
}
