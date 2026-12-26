//! Independently switchable runtime experiments (issue #129 and related).

use std::time::{Duration, Instant};

use crate::subscriber_delivery::DrainBudget;

fn env_truthy_default_true(name: &str) -> bool {
    match std::env::var(name).ok().as_deref().map(str::trim) {
        None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
            true
        }
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

/// Schedule only subscriber drains that can make progress (sink has room).
pub(crate) fn ready_only_scheduling() -> bool {
    env_truthy_default_true("VOLTS_READY_ONLY_SCHEDULING")
}

/// One foreground old-work budget per owner hold across subscriptions.
pub(crate) fn shared_foreground_budget() -> bool {
    env_truthy_default_true("VOLTS_SHARED_FOREGROUND_BUDGET")
}

/// Incrementally close large conflation windows instead of sorting the whole map at once.
pub(crate) fn bounded_conflation_close() -> bool {
    env_truthy_default_true("VOLTS_BOUNDED_CONFLATION_CLOSE")
}

/// Distinct keys in the open window before incremental close is used.
pub(crate) fn bounded_conflation_min_keys() -> usize {
    std::env::var("VOLTS_BOUNDED_CONFLATION_MIN_KEYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(65_536)
}

/// Keys moved from active to draining per close step.
pub(crate) fn conflation_close_slice() -> usize {
    std::env::var("VOLTS_CONFLATION_CLOSE_SLICE")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1024)
}

/// Cap fused publisher runs per topic-lane drain (issue #151 / C2).
pub(crate) fn bounded_commit_runs() -> bool {
    env_truthy_default_true("VOLTS_BOUNDED_COMMIT_RUNS")
}

/// Publisher runs fused into one `recv_many` when bounded commit runs are enabled.
pub(crate) fn commit_run_max_items() -> usize {
    std::env::var("VOLTS_COMMIT_RUN_MAX_ITEMS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(16)
}

/// Topic-lock hold time before `commit_run` yields (microseconds).
pub(crate) fn commit_run_max_hold() -> Duration {
    let us = std::env::var("VOLTS_COMMIT_RUN_MAX_HOLD_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|us: &u64| *us > 0)
        .unwrap_or(500);
    Duration::from_micros(us)
}

/// Coalesce contiguous frames already waiting on the session writer before flush (D3).
pub(crate) fn ws_ready_prefix_batch() -> bool {
    env_truthy_default_true("VOLTS_WS_READY_PREFIX_BATCH")
}

/// Specialized flat-object document writer on the publish path (T01; default on).
pub(crate) fn prepared_doc_enabled() -> bool {
    env_truthy_default_true("VOLTS_PREPARED_DOC")
}

/// Max logical frames in one ready-prefix coalesce (session writer path).
pub(crate) fn ws_ready_prefix_max_frames() -> usize {
    std::env::var("VOLTS_WS_READY_PREFIX_MAX_FRAMES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1024)
}

/// Max payload bytes in one ready-prefix coalesce (session writer path).
pub(crate) fn ws_ready_prefix_max_bytes() -> usize {
    std::env::var("VOLTS_WS_READY_PREFIX_MAX_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(256 * 1024)
}

/// Foreground drain caps for one owner hold (shared across subscribers when enabled).
pub(crate) fn foreground_hold_budget() -> DrainBudget {
    let max_frames = std::env::var("VOLTS_FOREGROUND_HOLD_FRAMES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(32);
    let max_bytes = std::env::var("VOLTS_FOREGROUND_HOLD_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(32 * 1024);
    let deadline = std::env::var("VOLTS_FOREGROUND_HOLD_DEADLINE_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|us: &u64| *us > 0)
        .map(|us| Instant::now() + Duration::from_micros(us));
    DrainBudget {
        max_frames,
        max_bytes,
        deadline,
    }
}

#[cfg(test)]
pub(crate) static TUNING_ENV_LOCK: std::sync::LazyLock<std::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(()));

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_doc_defaults_on() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
        std::env::remove_var("VOLTS_PREPARED_DOC");
        assert!(prepared_doc_enabled());
        std::env::set_var("VOLTS_PREPARED_DOC", "off");
        assert!(!prepared_doc_enabled());
        std::env::remove_var("VOLTS_PREPARED_DOC");
    }

    #[test]
    fn commit_run_tuning_defaults_match_legacy_lane_width() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
        std::env::remove_var("VOLTS_BOUNDED_COMMIT_RUNS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_ITEMS");
        std::env::remove_var("VOLTS_COMMIT_RUN_MAX_HOLD_US");
        assert!(bounded_commit_runs());
        assert_eq!(commit_run_max_items(), 16);
        assert_eq!(commit_run_max_hold(), Duration::from_micros(500));
    }

    #[test]
    fn commit_run_tuning_reads_env_independently() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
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
}
