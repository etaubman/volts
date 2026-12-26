//! Opt-in replay stage tracing (issue #171, R1).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

#[derive(Default)]
struct ReplayTraceCounters {
    index_hits: AtomicU64,
    index_misses: AtomicU64,
    legacy_fallbacks: AtomicU64,
    frames_emitted: AtomicU64,
    wal_bridge_pages: AtomicU64,
}

static COUNTERS: OnceLock<ReplayTraceCounters> = OnceLock::new();

fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        std::env::var("VOLTS_REPLAY_STAGE_TRACE").is_ok_and(|v| {
            matches!(
                v.trim(),
                "1" | "on" | "ON" | "true" | "TRUE" | "yes" | "YES"
            )
        })
    })
}

fn counters() -> &'static ReplayTraceCounters {
    COUNTERS.get_or_init(ReplayTraceCounters::default)
}

#[inline]
pub(crate) fn note_index_hit(frames: u64) {
    if enabled() {
        counters().index_hits.fetch_add(1, Ordering::Relaxed);
        counters()
            .frames_emitted
            .fetch_add(frames, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn note_index_miss() {
    if enabled() {
        counters().index_misses.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn note_legacy_fallback() {
    if enabled() {
        counters().legacy_fallbacks.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn note_wal_bridge_page() {
    if enabled() {
        counters().wal_bridge_pages.fetch_add(1, Ordering::Relaxed);
    }
}
