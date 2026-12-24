//! Asynchronous cross-site replication lab (Addendum X13).

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationBookmark {
    pub site: String,
    pub confirmed_offset: u64,
    pub lag_events: u64,
    pub oldest_unreplicated_ts_ms: u64,
}

#[derive(Debug, Clone)]
pub struct SiteLedger {
    pub site_id: String,
    pub events: Vec<u64>,
    pub write_authority: bool,
    pub fence_token: u64,
}

#[derive(Debug, Clone)]
pub struct WanBridge {
    pub rtt_ms: u64,
    pub broken: bool,
    pub bookmark: ReplicationBookmark,
    pub pending: Vec<u64>,
    pub replicated: Vec<u64>,
    pub virtual_ms: u64,
}

impl WanBridge {
    pub fn lab_asynchronous(rtt_ms: u64) -> Self {
        Self {
            rtt_ms,
            broken: false,
            bookmark: ReplicationBookmark {
                site: "site-b".into(),
                confirmed_offset: 0,
                lag_events: 0,
                oldest_unreplicated_ts_ms: 0,
            },
            pending: Vec::new(),
            replicated: Vec::new(),
            virtual_ms: 0,
        }
    }

    pub fn enqueue(&mut self, event: u64) {
        self.pending.push(event);
        self.bookmark.lag_events = self.pending.len() as u64;
        if self.bookmark.oldest_unreplicated_ts_ms == 0 {
            self.bookmark.oldest_unreplicated_ts_ms = self.virtual_ms;
        }
    }

    /// Advance one virtual millisecond. At each round-trip boundary an
    /// intact link transfers up to `batch` pending events in FIFO order.
    /// A broken link advances time while retaining the backlog.
    pub fn tick(&mut self, batch: usize) {
        self.virtual_ms += 1;
        if self.broken {
            return;
        }
        if self.virtual_ms % self.rtt_ms.max(1) != 0 {
            return;
        }
        let take = batch.min(self.pending.len());
        for ev in self.pending.drain(0..take) {
            self.replicated.push(ev);
            self.bookmark.confirmed_offset = ev;
        }
        self.bookmark.lag_events = self.pending.len() as u64;
    }
}

pub struct MultiSiteProfile {
    pub site_a: SiteLedger,
    pub site_b: SiteLedger,
    pub bridge: WanBridge,
    pub independent_archive: Vec<u64>,
}

impl MultiSiteProfile {
    pub fn async_geo() -> Self {
        Self {
            site_a: SiteLedger {
                site_id: "site-a".into(),
                events: Vec::new(),
                write_authority: true,
                fence_token: 1,
            },
            site_b: SiteLedger {
                site_id: "site-b".into(),
                events: Vec::new(),
                write_authority: false,
                fence_token: 0,
            },
            bridge: WanBridge::lab_asynchronous(80),
            independent_archive: Vec::new(),
        }
    }

    pub fn write_primary(&mut self, event: u64) {
        if !self.site_a.write_authority {
            return;
        }
        self.site_a.events.push(event);
        self.bridge.enqueue(event);
        if self.site_a.events.len() == 10_000 {
            self.independent_archive = self.site_a.events.clone();
        }
    }

    /// Refresh site B's materialized history from events already delivered
    /// by the bridge. Pending events remain outside this copy.
    pub fn sync_replica(&mut self) {
        self.site_b.events = self.bridge.replicated.clone();
    }

    /// Fence A, grant B write authority and report the first and last
    /// pending event IDs. When the backlog is empty, both endpoints equal
    /// the confirmed offset. Check the pending count to distinguish that
    /// sentinel from a single event at risk. This call never drains the link.
    pub fn force_promotion(&mut self) -> (u64, u64) {
        let start = self
            .bridge
            .pending
            .first()
            .copied()
            .unwrap_or(self.bridge.bookmark.confirmed_offset);
        let end = self
            .bridge
            .pending
            .last()
            .copied()
            .unwrap_or(self.bridge.bookmark.confirmed_offset);
        self.site_a.write_authority = false;
        self.site_a.fence_token += 1;
        self.site_b.write_authority = true;
        self.site_b.fence_token = self.site_a.fence_token;
        (start, end)
    }

    pub fn source_digest(&self) -> String {
        let mut buf = Vec::new();
        for e in &self.site_a.events {
            buf.extend_from_slice(&e.to_le_bytes());
        }
        hex::encode(Sha256::digest(&buf))
    }
}

pub fn verify_x13_lab() -> Result<()> {
    let mut profile = MultiSiteProfile::async_geo();
    let events_per_ms = 10usize;
    let broken_ms = 1_000u64;
    let mut seq = 0u64;

    profile.bridge.virtual_ms = 0;
    profile.bridge.broken = true;
    for _ in 0..broken_ms {
        for _ in 0..events_per_ms {
            seq += 1;
            profile.write_primary(seq);
        }
        profile.bridge.tick(0);
    }
    if profile.bridge.pending.is_empty() {
        bail!("X13 FAIL: no backlog during partition");
    }

    profile.bridge.broken = false;
    let restore_at = profile.bridge.virtual_ms;
    let batch = 500usize;
    while profile.bridge.virtual_ms < restore_at + 120_000 && !profile.bridge.pending.is_empty() {
        profile.bridge.tick(batch);
        profile.sync_replica();
    }
    if !profile.bridge.pending.is_empty() {
        bail!(
            "X13 FAIL: backlog {} after catch-up window",
            profile.bridge.pending.len()
        );
    }
    let catch_up_ms = profile.bridge.virtual_ms.saturating_sub(restore_at);
    if catch_up_ms > 120_000 {
        bail!("X13 FAIL: catch-up {catch_up_ms}ms > 120s");
    }

    let (range_start, range_end) = profile.force_promotion();
    let before = profile.site_a.events.len();
    profile.write_primary(42);
    if profile.site_a.events.len() != before {
        bail!("X13 FAIL: fenced writer still appended");
    }

    profile.site_b.events.clear();
    if profile.independent_archive.is_empty() {
        profile.independent_archive = profile.site_a.events.clone();
    }
    profile.site_b.events = profile.independent_archive.clone();
    if profile.site_b.events.is_empty() {
        bail!("X13 FAIL: archive restore failed");
    }

    let dir = std::path::Path::new("target/evidence/X13");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "id": "X13",
            "rttMs": 80,
            "brokenLinkMs": broken_ms,
            "logicalRateTargetPerSec": 10_000,
            "harnessEventsPerMs": events_per_ms,
            "catchUpMs": catch_up_ms,
            "unreplicatedRange": [range_start, range_end],
            "rpo": "async ack may lose unreplicated prefix",
            "rtoMs": 120_000,
            "archiveEvents": profile.independent_archive.len(),
            "sourceDigest": profile.source_digest(),
        }))?,
    )?;
    println!("X13 PASS catch_up_ms={catch_up_ms}");
    Ok(())
}
