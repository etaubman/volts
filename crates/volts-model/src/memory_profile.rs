//! Scale volatile retention, subscriber queues, and WAL batching from a memory budget.

/// Estimated bytes per retained oracle row (key + payload + indexes).
const BYTES_PER_RETENTION_ENTRY: usize = 512;
/// Cap volatile retention so configured budget cannot OOM on metadata alone.
const MAX_VOLATILE_RETENTION_ENTRIES: usize = 4_000_000;

/// Bytes of live changes one SOW snapshot or bookmark replay may hold past its cut, and
/// then queue as its ordered catch-up, before it fails with a retryable error.
pub const DEFAULT_SNAPSHOT_CATCHUP_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VoltsMemoryProfile {
    pub budget_mb: usize,
    pub volatile_retention_entries: usize,
    /// Per-topic byte bound on the in-memory replay log (`0`: entry count only). Durable
    /// topics replay older bookmarks from the WAL; volatile topics report them expired.
    pub volatile_retention_bytes: usize,
    pub delivery_queue_capacity: usize,
    pub flux_write_queue_capacity: usize,
    pub flux_published_log_capacity: usize,
    pub wal_group_commit_bytes: u64,
    pub wal_flush_interval_ms: u64,
    pub subscriber_quote_ring_capacity: usize,
    /// WAL entries kept behind the newest checkpoint for bookmark replay before sealed
    /// segments are deleted (`0` keeps the WAL forever).
    pub wal_retain_entries: u64,
    /// WAL segment size before rolling to a new file; compaction deletes whole segments.
    pub wal_segment_bytes: u64,
    /// See [`DEFAULT_SNAPSHOT_CATCHUP_BYTES`].
    pub snapshot_catchup_bytes: usize,
}

impl VoltsMemoryProfile {
    /// CI / unit-test friendly defaults (~512 MB logical budget).
    pub fn ci_defaults() -> Self {
        Self {
            budget_mb: 512,
            volatile_retention_entries: 8_192,
            volatile_retention_bytes: 0,
            delivery_queue_capacity: 256,
            flux_write_queue_capacity: 2_048,
            flux_published_log_capacity: 4_096,
            wal_group_commit_bytes: 64 * 1024,
            wal_flush_interval_ms: 5,
            subscriber_quote_ring_capacity: 512,
            wal_retain_entries: 1_000_000,
            wal_segment_bytes: 8 * 1024 * 1024,
            snapshot_catchup_bytes: DEFAULT_SNAPSHOT_CATCHUP_BYTES,
        }
    }

    /// Desktop soak profile Ethan requested (`VOLTS_MEMORY_BUDGET_MB=8192` or `desktop-8g`).
    pub fn desktop_8g() -> Self {
        Self {
            budget_mb: 8_192,
            volatile_retention_entries: 2_000_000,
            volatile_retention_bytes: DESKTOP_RETENTION_BYTES_PER_TOPIC,
            delivery_queue_capacity: 65_536,
            flux_write_queue_capacity: 65_536,
            flux_published_log_capacity: 65_536,
            wal_group_commit_bytes: 4 * 1024 * 1024,
            wal_flush_interval_ms: 8,
            subscriber_quote_ring_capacity: 65_536,
            wal_retain_entries: 4_000_000,
            wal_segment_bytes: 8 * 1024 * 1024,
            snapshot_catchup_bytes: 512 * 1024 * 1024,
        }
    }

    pub fn from_budget_mb(budget_mb: usize) -> Self {
        if budget_mb >= 4_096 {
            let mut p = Self::desktop_8g();
            p.budget_mb = budget_mb;
            p.volatile_retention_entries =
                scaled_retention_entries(budget_mb).min(MAX_VOLATILE_RETENTION_ENTRIES);
            p.volatile_retention_bytes = retention_bytes_per_topic(budget_mb);
            p
        } else {
            let mut p = Self::ci_defaults();
            p.budget_mb = budget_mb;
            // A sixteenth of the budget, at least 16 MiB, for one subscription's catch-up.
            p.snapshot_catchup_bytes = (budget_mb.saturating_mul(1024 * 1024) / 16)
                .clamp(16 * 1024 * 1024, DEFAULT_SNAPSHOT_CATCHUP_BYTES * 4);
            if budget_mb >= 1024 {
                p.volatile_retention_entries = scaled_retention_entries(budget_mb);
                p.delivery_queue_capacity = 4_096;
                p.flux_write_queue_capacity = 8_192;
                p.subscriber_quote_ring_capacity = 4_096;
            }
            p
        }
    }

    /// Profile from `VOLTS_MEMORY_PROFILE` / `VOLTS_MEMORY_BUDGET_MB`, with
    /// `VOLTS_WAL_RETAIN_ENTRIES` and `VOLTS_WAL_SEGMENT_BYTES` overriding the WAL replay
    /// horizon and segment size.
    pub fn from_env() -> Self {
        Self::base_from_env().with_env_overrides()
    }

    /// Apply `VOLTS_WAL_RETAIN_ENTRIES`, `VOLTS_WAL_SEGMENT_BYTES`,
    /// `VOLTS_RETENTION_BYTES_PER_TOPIC` and `VOLTS_SNAPSHOT_CATCHUP_BYTES` to an
    /// explicitly selected profile.
    pub fn with_env_overrides(mut self) -> Self {
        let p = &mut self;
        if let Some(n) = std::env::var("VOLTS_WAL_RETAIN_ENTRIES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
        {
            p.wal_retain_entries = n;
        }
        if let Some(n) = std::env::var("VOLTS_WAL_SEGMENT_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
        {
            p.wal_segment_bytes = n.max(4096);
        }
        if let Some(n) = std::env::var("VOLTS_RETENTION_BYTES_PER_TOPIC")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
        {
            p.volatile_retention_bytes = n;
        }
        if let Some(n) = std::env::var("VOLTS_SNAPSHOT_CATCHUP_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
        {
            p.snapshot_catchup_bytes = n;
        }
        self
    }

    fn base_from_env() -> Self {
        if let Ok(name) = std::env::var("VOLTS_MEMORY_PROFILE") {
            if name.eq_ignore_ascii_case("desktop-8g") || name.eq_ignore_ascii_case("desktop_8g") {
                return Self::desktop_8g();
            }
        }
        if let Ok(v) = std::env::var("VOLTS_MEMORY_BUDGET_MB") {
            if let Ok(mb) = v.parse::<usize>() {
                if mb > 0 {
                    return Self::from_budget_mb(mb);
                }
            }
        }
        Self::ci_defaults()
    }
}

/// Replay-log bytes per topic in the 8 GiB desktop profile: a thirty-second of the budget,
/// so several busy topics fit in the quarter of the budget reserved for retention.
const DESKTOP_RETENTION_BYTES_PER_TOPIC: usize = 256 * 1024 * 1024;

fn retention_bytes_per_topic(budget_mb: usize) -> usize {
    budget_mb.saturating_mul(1024 * 1024) / 32
}

fn scaled_retention_entries(budget_mb: usize) -> usize {
    let bytes = budget_mb.saturating_mul(1024 * 1024);
    // Reserve ~25% of budget for retention; rest for queues, WAL buffers, stack.
    let for_retention = bytes / 4;
    let entries = for_retention / BYTES_PER_RETENTION_ENTRY;
    entries.clamp(8_192, MAX_VOLATILE_RETENTION_ENTRIES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desktop_8g_queues_absorb_bursts() {
        let p = VoltsMemoryProfile::desktop_8g();
        assert_eq!(p.flux_write_queue_capacity, 65_536);
        assert!(p.volatile_retention_entries >= 1_000_000);
    }

    #[test]
    fn replay_log_bytes_are_bounded_per_topic_in_large_profiles() {
        assert_eq!(
            VoltsMemoryProfile::desktop_8g().volatile_retention_bytes,
            256 * 1024 * 1024
        );
        assert_eq!(
            VoltsMemoryProfile::from_budget_mb(16_384).volatile_retention_bytes,
            512 * 1024 * 1024
        );
        assert_eq!(
            VoltsMemoryProfile::ci_defaults().volatile_retention_bytes,
            0
        );
    }

    #[test]
    fn ci_defaults_stay_small() {
        let p = VoltsMemoryProfile::ci_defaults();
        assert_eq!(p.flux_write_queue_capacity, 2_048);
        assert_eq!(p.volatile_retention_entries, 8_192);
        assert_eq!(p.snapshot_catchup_bytes, DEFAULT_SNAPSHOT_CATCHUP_BYTES);
    }

    #[test]
    fn snapshot_catchup_is_byte_bounded_in_every_profile() {
        for mb in [64, 512, 2_048, 16_384] {
            let p = VoltsMemoryProfile::from_budget_mb(mb);
            assert!(p.snapshot_catchup_bytes >= 16 * 1024 * 1024, "{mb}");
            assert!(
                p.snapshot_catchup_bytes <= mb.max(256) * 1024 * 1024,
                "{mb}"
            );
        }
    }
}
