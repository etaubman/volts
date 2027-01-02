use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

use crate::error::StoreError;
use crate::schema::MIGRATION_001;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    BeforeT1,
    AfterT1,
    AfterSend,
    AfterT2,
    AfterT3,
}

#[derive(Debug, Clone)]
pub struct StoreOptions {
    pub quota_bytes: u64,
    pub crash_at: Option<CrashPoint>,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            quota_bytes: 64 * 1024 * 1024,
            crash_at: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LegSpec {
    pub destination: String,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct SettleLeg<'a> {
    pub route_id: &'a str,
    pub generation: &'a str,
    pub lane_id: &'a str,
    pub ordinal: i64,
    pub destination: &'a str,
    pub leg_index: i64,
    pub receipt: &'a str,
    pub epoch: i64,
}

pub struct AdmitRequest {
    pub route_id: String,
    pub generation: String,
    pub lane_id: String,
    pub origin_tuple: String,
    pub digest: String,
    pub schema_ref: String,
    pub plan_fingerprint: String,
    pub mapped_bytes: Vec<u8>,
    pub producer_id: String,
    pub legs: Vec<LegSpec>,
    pub epoch: i64,
}

pub struct Store {
    path: PathBuf,
    conn: Connection,
    options: StoreOptions,
}

impl Store {
    pub fn open(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self, StoreError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(&path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.execute_batch(MIGRATION_001)?;
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema', '1')",
            [],
        )?;
        // A store may be reopened after remote acceptance but before local
        // settlement. Remember the recovery boundary without changing the
        // on-disk schema. New admissions cannot erase this barrier.
        conn.execute_batch("CREATE TEMP TABLE recovery AS
            SELECT route_id, source_generation, lane_id, admitted_ordinal AS through
            FROM lane WHERE admitted_ordinal > safe_ordinal;
            CREATE UNIQUE INDEX temp.recovery_lane ON recovery(route_id,source_generation,lane_id);")?;
        let store = Self {
            path,
            conn,
            options,
        };
        store.integrity_check()?;
        Ok(store)
    }

    pub fn create_route(
        &self,
        route_id: &str,
        incarnation: &str,
        config_hash: &str,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO route(route_id, incarnation, contract_major, config_hash, active_revision, owner_epoch, lease_status)
             VALUES (?1, ?2, 1, ?3, 1, 1, 'held')",
            params![route_id, incarnation, config_hash],
        )?;
        Ok(())
    }

    pub fn acquire_lease(&self, route_id: &str, epoch: i64) -> Result<(), StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let current = self.owner_epoch(route_id)?;
        if epoch < current {
            return Err(StoreError::Fenced);
        }
        tx.execute(
            "UPDATE route SET owner_epoch = ?1, lease_status = 'held' WHERE route_id = ?2",
            params![epoch, route_id],
        )?;
        if epoch > current {
            tx.execute(
                "INSERT OR REPLACE INTO recovery
                SELECT route_id,source_generation,lane_id,admitted_ordinal FROM lane
                WHERE route_id=?1 AND admitted_ordinal>safe_ordinal",
                [route_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn admit(&mut self, request: &AdmitRequest) -> Result<i64, StoreError> {
        // Keep the lease read and mutation in one SQLite snapshot.
        let tx = self.conn.unchecked_transaction()?;
        self.ensure_owner(&request.route_id, request.epoch)?;
        self.ensure_quota(request.mapped_bytes.len() as u64)?;
        if self.options.crash_at == Some(CrashPoint::BeforeT1) {
            return Err(StoreError::Crash(CrashPoint::BeforeT1));
        }
        if let Some(existing) = self.existing_event(&request.origin_tuple)? {
            if existing.1 != request.digest {
                return Err(StoreError::Divergent(request.origin_tuple.clone()));
            }
            return Ok(existing.0);
        }

        tx.execute(
            "INSERT OR IGNORE INTO lane(route_id, source_generation, lane_id, assignment_epoch, admitted_ordinal, safe_ordinal, safe_token, source_confirmed, oldest_open)
             VALUES (?1, ?2, ?3, ?4, 0, 0, '', '', NULL)",
            params![
                request.route_id,
                request.generation,
                request.lane_id,
                request.epoch
            ],
        )?;
        let admitted: i64 = tx.query_row(
            "SELECT admitted_ordinal FROM lane WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3",
            params![request.route_id, request.generation, request.lane_id],
            |row| row.get(0),
        )?;
        let ordinal = admitted + 1;
        tx.execute(
            "INSERT INTO event(route_id, source_generation, lane_id, ordinal, origin_tuple, digest, schema_ref, admission_time, state, plan_fingerprint, mapped_bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'prepared', ?9, ?10)",
            params![
                request.route_id,
                request.generation,
                request.lane_id,
                ordinal,
                request.origin_tuple,
                request.digest,
                request.schema_ref,
                now_secs(),
                request.plan_fingerprint,
                request.mapped_bytes
            ],
        )?;
        for (index, leg) in request.legs.iter().enumerate() {
            let seq = reserve_seq(
                &tx,
                &leg.destination,
                &request.lane_id,
                &request.producer_id,
            )?;
            let hash = hex::encode(Sha256::digest(&leg.body));
            tx.execute(
                "INSERT INTO leg(route_id, source_generation, lane_id, ordinal, destination, leg_index, producer_id, producer_seq, body, content_hash, target_generation, status)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'prepared')",
                params![
                    request.route_id,
                    request.generation,
                    request.lane_id,
                    ordinal,
                    leg.destination,
                    index as i64,
                    request.producer_id,
                    seq,
                    leg.body,
                    hash,
                    request.generation
                ],
            )?;
        }
        tx.execute(
            "UPDATE lane SET admitted_ordinal = ?1, oldest_open = COALESCE(oldest_open, ?1), assignment_epoch = ?2
             WHERE route_id = ?3 AND source_generation = ?4 AND lane_id = ?5",
            params![
                ordinal,
                request.epoch,
                request.route_id,
                request.generation,
                request.lane_id
            ],
        )?;
        tx.commit()?;
        if self.options.crash_at == Some(CrashPoint::AfterT1) {
            return Err(StoreError::Crash(CrashPoint::AfterT1));
        }
        Ok(ordinal)
    }

    pub fn mark_sent(
        &mut self,
        route_id: &str,
        generation: &str,
        lane_id: &str,
        ordinal: i64,
        epoch: i64,
    ) -> Result<(), StoreError> {
        // Keep the lease read and mutation in one SQLite snapshot.
        let tx = self.conn.unchecked_transaction()?;
        self.ensure_owner(route_id, epoch)?;
        // F06 has no persisted key column. Fence the whole lane while
        // an earlier recovered intent still lacks a terminal outcome.
        let blocked:bool=tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM recovery JOIN lane USING(route_id,source_generation,lane_id)
             WHERE route_id=?1 AND source_generation=?2 AND lane_id=?3
             AND safe_ordinal < through AND safe_ordinal+1 < ?4)",
             params![route_id,generation,lane_id,ordinal],|r|r.get(0))?;
        if blocked {
            return Err(StoreError::Message(
                "reconcile earlier intent before send".into(),
            ));
        }
        tx.execute(
            "UPDATE event SET state = 'sent' WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND ordinal = ?4 AND state = 'prepared'",
            params![route_id, generation, lane_id, ordinal],
        )?;
        tx.commit()?;
        if self.options.crash_at == Some(CrashPoint::AfterSend) {
            return Err(StoreError::Crash(CrashPoint::AfterSend));
        }
        Ok(())
    }

    pub fn settle_leg(&mut self, settle: SettleLeg<'_>) -> Result<i64, StoreError> {
        let SettleLeg {
            route_id,
            generation,
            lane_id,
            ordinal,
            destination,
            leg_index,
            receipt,
            epoch,
        } = settle;
        // Keep the lease read and mutation in one SQLite snapshot.
        let tx = self.conn.unchecked_transaction()?;
        self.ensure_owner(route_id, epoch)?;
        tx.execute(
            "UPDATE leg SET status = 'succeeded', external_receipt = ?1
             WHERE route_id = ?2 AND source_generation = ?3 AND lane_id = ?4 AND ordinal = ?5 AND destination = ?6 AND leg_index = ?7",
            params![
                receipt,
                route_id,
                generation,
                lane_id,
                ordinal,
                destination,
                leg_index
            ],
        )?;
        let pending: i64 = tx.query_row(
            "SELECT COUNT(*) FROM leg WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND ordinal = ?4 AND status != 'succeeded'",
            params![route_id, generation, lane_id, ordinal],
            |row| row.get(0),
        )?;
        if pending == 0 {
            tx.execute(
                "UPDATE event SET state = 'settled' WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND ordinal = ?4",
                params![route_id, generation, lane_id, ordinal],
            )?;
        }
        let safe = advance_prefix(&tx, route_id, generation, lane_id)?;
        tx.commit()?;
        if self.options.crash_at == Some(CrashPoint::AfterT2) {
            return Err(StoreError::Crash(CrashPoint::AfterT2));
        }
        Ok(safe)
    }

    pub fn confirm_source(
        &mut self,
        route_id: &str,
        generation: &str,
        lane_id: &str,
        token: &str,
        epoch: i64,
    ) -> Result<(), StoreError> {
        // Keep the lease read and mutation in one SQLite snapshot.
        let tx = self.conn.unchecked_transaction()?;
        self.ensure_owner(route_id, epoch)?;
        let safe: i64 = self.conn.query_row(
            "SELECT safe_ordinal FROM lane WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3",
            params![route_id, generation, lane_id],
            |row| row.get(0),
        )?;
        self.conn.execute(
            "UPDATE lane SET source_confirmed = ?1, safe_token = ?1 WHERE route_id = ?2 AND source_generation = ?3 AND lane_id = ?4 AND safe_ordinal = ?5",
            params![token, route_id, generation, lane_id, safe],
        )?;
        tx.commit()?;
        if self.options.crash_at == Some(CrashPoint::AfterT3) {
            return Err(StoreError::Crash(CrashPoint::AfterT3));
        }
        Ok(())
    }

    pub fn producer_seq(
        &self,
        destination: &str,
        lane_id: &str,
        producer_id: &str,
        ordinal_body_hash: &str,
    ) -> Result<Option<i64>, StoreError> {
        let seq = self
            .conn
            .query_row(
                "SELECT producer_seq FROM leg WHERE destination = ?1 AND lane_id = ?2 AND producer_id = ?3 AND content_hash = ?4",
                params![destination, lane_id, producer_id, ordinal_body_hash],
                |row| row.get(0),
            )
            .optional()?;
        Ok(seq)
    }

    pub fn owner_epoch(&self, route_id: &str) -> Result<i64, StoreError> {
        let epoch = self.conn.query_row(
            "SELECT owner_epoch FROM route WHERE route_id = ?1",
            params![route_id],
            |row| row.get(0),
        )?;
        Ok(epoch)
    }

    pub fn event_state(
        &self,
        route_id: &str,
        generation: &str,
        lane_id: &str,
        ordinal: i64,
    ) -> Result<Option<String>, StoreError> {
        let state = self
            .conn
            .query_row(
                "SELECT state FROM event WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND ordinal = ?4",
                params![route_id, generation, lane_id, ordinal],
                |row| row.get(0),
            )
            .optional()?;
        Ok(state)
    }

    pub fn unresolved(
        &self,
        route_id: &str,
        generation: &str,
        lane_id: &str,
    ) -> Result<Vec<i64>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT ordinal FROM event WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND state != 'settled' ORDER BY ordinal",
        )?;
        let rows = stmt.query_map(params![route_id, generation, lane_id], |row| row.get(0))?;
        let mut ordinals = Vec::new();
        for row in rows {
            ordinals.push(row?);
        }
        Ok(ordinals)
    }

    pub fn lane_progress(
        &self,
        route_id: &str,
        generation: &str,
        lane_id: &str,
    ) -> Result<(i64, i64), StoreError> {
        let row = self.conn.query_row(
            "SELECT admitted_ordinal, safe_ordinal FROM lane WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3",
            params![route_id, generation, lane_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(row)
    }

    pub fn inspect(&self) -> Result<String, StoreError> {
        let routes: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM route", [], |row| row.get(0))?;
        let events: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM event", [], |row| row.get(0))?;
        Ok(format!("routes={routes} events={events}"))
    }

    pub fn backup(&self, dest: impl AsRef<Path>) -> Result<(), StoreError> {
        self.integrity_check()?;
        fs::copy(&self.path, dest)?;
        Ok(())
    }

    pub fn restore_checked(
        backup: impl AsRef<Path>,
        dest: impl AsRef<Path>,
        expected_generation: &str,
    ) -> Result<Self, StoreError> {
        fs::copy(backup.as_ref(), dest.as_ref())?;
        let store = Self::open(dest, StoreOptions::default())?;
        let found: Option<String> = store
            .conn
            .query_row("SELECT incarnation FROM route LIMIT 1", [], |row| {
                row.get(0)
            })
            .optional()?;
        if found.as_deref() != Some(expected_generation) {
            return Err(StoreError::StaleBackup);
        }
        Ok(store)
    }

    fn existing_event(&self, origin: &str) -> Result<Option<(i64, String)>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT ordinal, digest FROM event WHERE origin_tuple = ?1",
                params![origin],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        Ok(row)
    }

    fn ensure_owner(&self, route_id: &str, epoch: i64) -> Result<(), StoreError> {
        let current: i64 = self.conn.query_row(
            "SELECT owner_epoch FROM route WHERE route_id = ?1",
            params![route_id],
            |row| row.get(0),
        )?;
        if epoch != current {
            return Err(StoreError::Fenced);
        }
        Ok(())
    }

    fn ensure_quota(&self, extra: u64) -> Result<(), StoreError> {
        let used = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if used.saturating_add(extra) > self.options.quota_bytes {
            return Err(StoreError::DiskFull);
        }
        Ok(())
    }

    fn integrity_check(&self) -> Result<(), StoreError> {
        let result: String = self
            .conn
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        if result != "ok" {
            return Err(StoreError::Integrity(result));
        }
        Ok(())
    }
}

fn reserve_seq(
    tx: &rusqlite::Transaction<'_>,
    target: &str,
    lane_id: &str,
    producer_id: &str,
) -> Result<i64, StoreError> {
    tx.execute(
        "INSERT OR IGNORE INTO producer(target, lane_id, producer_id, last_reserved, last_sent, version)
         VALUES (?1, ?2, ?3, 0, 0, 1)",
        params![target, lane_id, producer_id],
    )?;
    tx.execute(
        "UPDATE producer SET last_reserved = last_reserved + 1 WHERE target = ?1 AND lane_id = ?2 AND producer_id = ?3",
        params![target, lane_id, producer_id],
    )?;
    let seq = tx.query_row(
        "SELECT last_reserved FROM producer WHERE target = ?1 AND lane_id = ?2 AND producer_id = ?3",
        params![target, lane_id, producer_id],
        |row| row.get(0),
    )?;
    Ok(seq)
}

fn advance_prefix(
    tx: &rusqlite::Transaction<'_>,
    route_id: &str,
    generation: &str,
    lane_id: &str,
) -> Result<i64, StoreError> {
    let mut safe: i64 = tx.query_row(
        "SELECT safe_ordinal FROM lane WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3",
        params![route_id, generation, lane_id],
        |row| row.get(0),
    )?;
    loop {
        let next = safe + 1;
        let state: Option<String> = tx
            .query_row(
                "SELECT state FROM event WHERE route_id = ?1 AND source_generation = ?2 AND lane_id = ?3 AND ordinal = ?4",
                params![route_id, generation, lane_id, next],
                |row| row.get(0),
            )
            .optional()?;
        match state.as_deref() {
            Some("settled") => safe = next,
            _ => break,
        }
    }
    tx.execute(
        "UPDATE lane SET safe_ordinal = ?1, oldest_open = CASE WHEN admitted_ordinal = ?1 THEN NULL ELSE ?1 + 1 END
         WHERE route_id = ?2 AND source_generation = ?3 AND lane_id = ?4",
        params![safe, route_id, generation, lane_id],
    )?;
    Ok(safe)
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
