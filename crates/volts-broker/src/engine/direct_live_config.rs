//! Independent switch for live direct single-reader UPSERT wire encoding (F17.3 D2).

use std::sync::OnceLock;

#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
static TEST_OVERRIDE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static TEST_VALUE: AtomicBool = AtomicBool::new(true);

#[cfg(test)]
pub(crate) fn force_direct_single_reader_wire_for_test(on: bool) {
    TEST_OVERRIDE.store(true, Ordering::SeqCst);
    TEST_VALUE.store(on, Ordering::SeqCst);
}

#[cfg(test)]
pub(crate) fn clear_direct_single_reader_wire_test_override() {
    TEST_OVERRIDE.store(false, Ordering::SeqCst);
}

fn parse_direct_single_reader_wire() -> bool {
    match std::env::var("VOLTS_DIRECT_SINGLE_READER_WIRE") {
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

/// `VOLTS_DIRECT_SINGLE_READER_WIRE` defaults **on**; set `0` or `off` for the legacy body path.
pub(crate) fn direct_single_reader_wire_enabled() -> bool {
    #[cfg(test)]
    if TEST_OVERRIDE.load(Ordering::SeqCst) {
        return TEST_VALUE.load(Ordering::SeqCst);
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(parse_direct_single_reader_wire)
}
