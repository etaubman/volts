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
