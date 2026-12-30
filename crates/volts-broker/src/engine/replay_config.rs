//! Independent switches for direct wire-range replay (issue #171, R6).

use std::sync::OnceLock;

#[cfg(test)]
thread_local! {
    static TEST_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn force_direct_range_replay_for_test(on: bool) {
    TEST_OVERRIDE.set(Some(on));
}

#[cfg(test)]
pub(crate) fn clear_direct_range_replay_test_override() {
    TEST_OVERRIDE.set(None);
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
    if let Some(on) = TEST_OVERRIDE.get() {
        return on;
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(parse_direct_range_replay)
}
