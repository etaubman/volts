//! Independent switch for live direct single-reader UPSERT wire encoding (F17.3 D2).

use std::sync::OnceLock;

#[cfg(test)]
thread_local! {
    static TEST_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn force_direct_single_reader_wire_for_test(on: bool) {
    TEST_OVERRIDE.set(Some(on));
}

#[cfg(test)]
pub(crate) fn clear_direct_single_reader_wire_test_override() {
    TEST_OVERRIDE.set(None);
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
    if let Some(on) = TEST_OVERRIDE.get() {
        return on;
    }
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(parse_direct_single_reader_wire)
}
