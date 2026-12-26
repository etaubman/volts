//! Helpers for the dedicated WAL writer path (issue #170, W1–W5).
//!
//! The broker owns partition I/O; this crate supplies the env toggle, install-job
//! coalescing, and proven-prefix tracking used to batch contiguous WAL installs.

#![forbid(unsafe_code)]

use std::collections::HashMap;
#[cfg(not(test))]
use std::sync::OnceLock;

#[cfg(not(test))]
static DEDICATED_WAL_WRITER: OnceLock<bool> = OnceLock::new();

fn read_dedicated_wal_writer_env() -> bool {
    match std::env::var("VOLTS_DEDICATED_WAL_WRITER")
        .ok()
        .as_deref()
        .map(str::trim)
    {
        None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes") | Some("on") => {
            true
        }
        Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
        Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
    }
}

/// Whether durable commits hand off `write_buffered` to the dedicated WAL writer task.
///
/// Controlled by `VOLTS_DEDICATED_WAL_WRITER` (default **on**). Set to `0` / `off` to run
/// installs on the topic owner thread (legacy path for A/B benchmarking).
///
/// In non-test builds the value is read once and cached (no per-commit `env::var`).
pub fn dedicated_wal_writer_enabled() -> bool {
    #[cfg(test)]
    {
        read_dedicated_wal_writer_env()
    }
    #[cfg(not(test))]
    {
        *DEDICATED_WAL_WRITER.get_or_init(read_dedicated_wal_writer_env)
    }
}

/// One logical install: flush buffered journal bytes through `through` (inclusive).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstallTarget {
    pub lane_id: u64,
    pub through: u64,
}

/// Coalesce install targets so each lane is flushed at most once per writer batch.
pub fn coalesce_installs(targets: &[InstallTarget]) -> Vec<InstallTarget> {
    let mut max: HashMap<u64, u64> = HashMap::new();
    for t in targets {
        max.entry(t.lane_id)
            .and_modify(|m| *m = (*m).max(t.through))
            .or_insert(t.through);
    }
    let mut out: Vec<_> = max
        .into_iter()
        .map(|(lane_id, through)| InstallTarget { lane_id, through })
        .collect();
    out.sort_by_key(|t| t.lane_id);
    out
}

/// Tracks the largest contiguous offset proven on stable storage for one lane.
#[derive(Debug, Default)]
pub struct ProvenPrefix {
    written_through: u64,
    pending_ceiling: u64,
}

impl ProvenPrefix {
    pub fn new(written_through: u64) -> Self {
        Self {
            written_through,
            pending_ceiling: written_through,
        }
    }

    /// Append-side prepare finished through `offset` (may be ahead of disk).
    pub fn note_prepared_through(&mut self, offset: u64) {
        self.pending_ceiling = self.pending_ceiling.max(offset);
    }

    /// Disk install completed through `offset` (monotonic).
    pub fn note_installed_through(&mut self, offset: u64) {
        debug_assert!(
            offset >= self.written_through,
            "install must not move watermark backwards"
        );
        self.written_through = offset.max(self.written_through);
    }

    /// Contiguous proven prefix visible to readers classifying receipts.
    pub fn proven_through(&self) -> u64 {
        self.written_through
    }

    pub fn pending_ceiling(&self) -> u64 {
        self.pending_ceiling
    }

    pub fn has_pending_install(&self) -> bool {
        self.pending_ceiling > self.written_through
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedicated_writer_defaults_on() {
        std::env::remove_var("VOLTS_DEDICATED_WAL_WRITER");
        assert!(dedicated_wal_writer_enabled());
        std::env::set_var("VOLTS_DEDICATED_WAL_WRITER", "off");
        assert!(!dedicated_wal_writer_enabled());
        std::env::remove_var("VOLTS_DEDICATED_WAL_WRITER");
    }

    #[test]
    fn coalesce_keeps_max_through_per_lane() {
        let raw = vec![
            InstallTarget {
                lane_id: 2,
                through: 5,
            },
            InstallTarget {
                lane_id: 1,
                through: 3,
            },
            InstallTarget {
                lane_id: 2,
                through: 9,
            },
        ];
        assert_eq!(
            coalesce_installs(&raw),
            vec![
                InstallTarget {
                    lane_id: 1,
                    through: 3
                },
                InstallTarget {
                    lane_id: 2,
                    through: 9
                },
            ]
        );
    }

    #[test]
    fn proven_prefix_tracks_contiguous_install() {
        let mut p = ProvenPrefix::new(10);
        p.note_prepared_through(14);
        assert!(p.has_pending_install());
        assert_eq!(p.proven_through(), 10);
        p.note_installed_through(14);
        assert!(!p.has_pending_install());
        assert_eq!(p.proven_through(), 14);
    }
}
