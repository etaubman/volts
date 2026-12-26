//! Independent switches for direct wire-range replay (issue #171, R6).

use std::sync::OnceLock;

#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
static TEST_OVERRIDE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static TEST_VALUE: AtomicBool = AtomicBool::new(true);

#[cfg(test)]
pub(crate) fn force_direct_range_replay_for_test(on: bool) {
    TEST_OVERRIDE.store(true, Ordering::SeqCst);
    TEST_VALUE.store(on, Ordering::SeqCst);
}

#[cfg(test)]
pub(crate) fn clear_direct_range_replay_test_override() {
    TEST_OVERRIDE.store(false, Ordering::SeqCst);
}

fn parse_direct_range_replay() -> bool {
    match std::env::var("VOLTS_DIRECT_RANGE_REPLAY") {
        Ok(v) => {
            let v = v.trim();
            !matches!(
                v,
                "0" | "off" | "OFF" | "false" | "FALSE" | "no" | "NO" | "disable" | "DISABLE"
            )
        }
        Err(_) => true,
    }
}

/// `VOLTS_DIRECT_RANGE_REPLAY` defaults **on**; set `0` or `off` to force the legacy scan path.
pub(crate) fn direct_range_replay_enabled() -> bool {
    #[cfg(test)]
    if TEST_OVERRIDE.load(Ordering::SeqCst) {
        return TEST_VALUE.load(Ordering::SeqCst);
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(parse_direct_range_replay)
}
