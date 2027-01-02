//! Effective WAL sync mode for durable lanes (requested env vs what the broker runs).

#[cfg(not(test))]
use std::sync::OnceLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSyncMode {
    /// Every group commit fsyncs under the writer.
    Inline,
    /// Group commits write; a flusher fsyncs in the background.
    BackgroundDeferred,
}

impl WalSyncMode {
    pub fn as_diag_str(self) -> &'static str {
        match self {
            Self::Inline => "inline",
            Self::BackgroundDeferred => "background_deferred",
        }
    }
}

/// Read `VOLTS_WAL_SYNC_MODE` (default background deferred).
pub fn requested_from_env() -> WalSyncMode {
    match std::env::var("VOLTS_WAL_SYNC_MODE")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        Some("inline" | "sync" | "always") => WalSyncMode::Inline,
        Some("deferred" | "background" | "async") | None | Some("") => {
            WalSyncMode::BackgroundDeferred
        }
        Some(other) if !other.is_empty() => WalSyncMode::BackgroundDeferred,
        _ => WalSyncMode::BackgroundDeferred,
    }
}

/// Resolve the mode that durable partitions will use.
pub fn effective_for_data_dir(data_dir: bool) -> Result<WalSyncMode, String> {
    let requested = requested_from_env();
    if matches!(requested, WalSyncMode::Inline) && !data_dir {
        return Err(
            "VOLTS_WAL_SYNC_MODE=inline requires --data-dir (no durable lane without a data dir)"
                .into(),
        );
    }
    Ok(if data_dir {
        requested
    } else {
        WalSyncMode::BackgroundDeferred
    })
}

fn env_not_disabled(name: &str) -> bool {
    !std::env::var(name).is_ok_and(|v| matches!(v.trim(), "0" | "false" | "off" | "no"))
}

#[derive(Clone, Copy)]
struct WalLaneKnobs {
    coherent_receipts: bool,
    bound_sync_spawn: bool,
    strict_receipt_pipeline_depth: usize,
}

fn load_wal_lane_knobs() -> WalLaneKnobs {
    WalLaneKnobs {
        coherent_receipts: env_not_disabled("VOLTS_WAL_COHERENT_RECEIPTS"),
        bound_sync_spawn: env_not_disabled("VOLTS_WAL_BOUND_SYNC_SPAWN"),
        strict_receipt_pipeline_depth: std::env::var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8),
    }
}

fn wal_lane_knobs() -> WalLaneKnobs {
    #[cfg(not(test))]
    {
        static KNOBS: OnceLock<WalLaneKnobs> = OnceLock::new();
        *KNOBS.get_or_init(load_wal_lane_knobs)
    }
    #[cfg(test)]
    {
        load_wal_lane_knobs()
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static TEST_STRICT_DEPTH: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    pub(crate) static TEST_COHERENT: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Reuse partition-held WAL snapshots when acknowledging writes (issue #126).
pub fn coherent_receipt_progress_enabled() -> bool {
    #[cfg(test)]
    if let Some(on) = TEST_COHERENT.get() {
        return on;
    }
    wal_lane_knobs().coherent_receipts
}

/// At most one background fsync task queued or waiting on a permit per lane (issue #126).
pub fn bound_sync_spawn_enabled() -> bool {
    wal_lane_knobs().bound_sync_spawn
}

/// Bounded pipelined strict durable receipt runs per session (0 disables pipelining).
pub fn strict_receipt_pipeline_depth() -> usize {
    #[cfg(test)]
    if let Some(depth) = TEST_STRICT_DEPTH.get() {
        return depth;
    }
    wal_lane_knobs().strict_receipt_pipeline_depth
}

/// Inline sync plus sync-ack replication cannot promise replica `DURABLE` receipts.
pub fn validate_startup_combo(data_dir: bool, replication_sync_ack: bool) -> Result<(), String> {
    let effective = effective_for_data_dir(data_dir)?;
    if replication_sync_ack
        && matches!(effective, WalSyncMode::Inline)
        && std::env::var("VOLTS_REQUIRE_REPLICA_DURABLE")
            .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on" | "yes"))
    {
        return Err(
            "VOLTS_REQUIRE_REPLICA_DURABLE with --replication-sync-ack needs background WAL sync; \
             buffered replica writes never satisfy DURABLE"
                .into(),
        );
    }
    Ok(())
}
