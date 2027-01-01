use crate::rpc::{envelope::Op, settlement::Outcome, Barrier, Drain, Envelope, Hello, Record};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use tonic::Status;

pub const MAX_BYTES: usize = 64 * 1024;
type Result<T> = std::result::Result<T, Box<Status>>;

fn storage(_: rusqlite::Error) -> Box<Status> {
    Box::new(Status::internal("task journal unavailable"))
}
fn invalid() -> Box<Status> {
    Box::new(Status::failed_precondition(
        "unexpected operation or stale state",
    ))
}

pub struct Task {
    db: Connection,
    principal: String,
    schema: String,
    replay_safe: bool,
}
enum Phase {
    Credit,
    Settlement(u64, String),
    Checkpoint(u64),
    Drain(u64),
    Closed,
}
pub struct Session {
    epoch: u64,
    phase: Phase,
    heartbeat: u64,
}
impl Session {
    pub fn closed(&self) -> bool {
        matches!(self.phase, Phase::Closed)
    }
}

fn pending(db: &Connection, safe: u64) -> Result<bool> {
    if safe == 0 {
        return Ok(false);
    }
    let state: String = db
        .query_row("SELECT state FROM event WHERE ordinal=?1", [safe], |r| {
            r.get(0)
        })
        .map_err(storage)?;
    match state.as_str() {
        "confirmed" => Ok(true),
        "checkpointed" => Ok(false),
        _ => Err(invalid()),
    }
}

impl Task {
    pub fn open(path: &Path, principal: &str, schema: &str, replay_safe: bool) -> Result<Self> {
        if principal.is_empty() || schema.is_empty() {
            return Err(invalid());
        }
        let db = Connection::open(path).map_err(storage)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS task(id INTEGER PRIMARY KEY CHECK(id=1),principal TEXT,schema_id TEXT,replay_safe INTEGER,epoch INTEGER,safe INTEGER);
 CREATE TABLE IF NOT EXISTS event(ordinal INTEGER PRIMARY KEY,event_id TEXT UNIQUE NOT NULL,payload BLOB NOT NULL,state TEXT NOT NULL);").map_err(storage)?;
        db.execute(
            "INSERT OR IGNORE INTO task VALUES(1,?1,?2,?3,0,0)",
            params![principal, schema, replay_safe],
        )
        .map_err(storage)?;
        let same: bool = db
            .query_row(
                "SELECT principal=?1 AND schema_id=?2 AND replay_safe=?3 FROM task",
                params![principal, schema, replay_safe],
                |r| r.get(0),
            )
            .map_err(storage)?;
        if !same {
            return Err(invalid());
        }
        Ok(Self {
            db,
            principal: principal.into(),
            schema: schema.into(),
            replay_safe,
        })
    }

    pub fn enqueue(&mut self, id: &str, bytes: &[u8]) -> Result<()> {
        if id.is_empty() || id.len() > 128 || bytes.len() > MAX_BYTES {
            return Err(Box::new(Status::out_of_range("event limits")));
        }
        let inserted = self
            .db
            .execute(
                "INSERT OR IGNORE INTO event(event_id,payload,state) VALUES(?1,?2,'ready')",
                params![id, bytes],
            )
            .map_err(storage)?;
        if inserted == 0 {
            let same: bool = self
                .db
                .query_row(
                    "SELECT payload=?2 FROM event WHERE event_id=?1",
                    params![id, bytes],
                    |r| r.get(0),
                )
                .map_err(storage)?;
            if !same {
                return Err(Box::new(Status::already_exists("divergent retry")));
            }
        }
        Ok(())
    }

    pub fn prefix(&self) -> Result<u64> {
        self.db
            .query_row("SELECT safe FROM task", [], |r| r.get(0))
            .map_err(storage)
    }

    /// A confirmed effect and a worker checkpoint are distinct durable facts.
    pub fn checkpoint_pending(&self) -> Result<bool> {
        pending(&self.db, self.prefix()?)
    }

    pub fn hello(&mut self, frame: Envelope) -> Result<(Session, Envelope)> {
        let Some(Op::Hello(hello)) = frame.op else {
            return Err(invalid());
        };
        if hello.principal != self.principal {
            return Err(Box::new(Status::permission_denied("wrong worker")));
        }
        if frame.epoch != 0 || hello.major != 1 || hello.schema != self.schema {
            return Err(invalid());
        }
        let mut capabilities = vec!["checkpoint".to_string(), "credit".to_string()];
        if self.replay_safe {
            capabilities.push("idempotent".into());
        }
        if !capabilities.iter().all(|c| hello.capabilities.contains(c)) {
            return Err(invalid());
        }
        let epoch = self
            .db
            .query_row("UPDATE task SET epoch=epoch+1 RETURNING epoch", [], |r| {
                r.get(0)
            })
            .map_err(storage)?;
        let response = Envelope {
            epoch,
            op: Some(Op::Hello(Hello {
                major: 1,
                minor: hello.minor.min(1),
                schema: self.schema.clone(),
                principal: self.principal.clone(),
                capabilities,
            })),
        };
        Ok((
            Session {
                epoch,
                phase: Phase::Credit,
                heartbeat: 0,
            },
            response,
        ))
    }

    /// Mutation and epoch validation share the same SQLite transaction.
    pub fn receive(&mut self, session: &mut Session, frame: Envelope) -> Result<Envelope> {
        if frame.epoch != session.epoch || session.closed() {
            return Err(invalid());
        }
        let tx = self.db.transaction().map_err(storage)?;
        let (epoch, safe): (u64, u64) = tx
            .query_row("SELECT epoch,safe FROM task", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .map_err(storage)?;
        if epoch != session.epoch {
            return Err(invalid());
        }
        let op = frame.op.ok_or_else(invalid)?;
        if let Op::Heartbeat(ref h) = op {
            if h.counter <= session.heartbeat {
                return Err(invalid());
            }
            session.heartbeat = h.counter;
            return Ok(Envelope {
                epoch,
                op: Some(op),
            });
        }
        // A reconnect may have lost the barrier after committing settlement.
        // Replay only the checkpoint, even for a non-idempotent provider.
        if let (Phase::Credit, Op::Credit(c)) = (&session.phase, &op) {
            if c.records != 1 || !(1..=MAX_BYTES as u32).contains(&c.bytes) {
                return Err(invalid());
            }
            if pending(&tx, safe)? {
                tx.commit().map_err(storage)?;
                session.phase = Phase::Checkpoint(safe);
                return Ok(Envelope {
                    epoch,
                    op: Some(Op::Checkpoint(Barrier { through: safe })),
                });
            }
        }
        let (next, response) = match (&session.phase, op) {
            (Phase::Credit, Op::Credit(credit)) => {
                let row: Option<(String, Vec<u8>, String)> = tx
                    .query_row(
                        "SELECT event_id,payload,state FROM event WHERE ordinal=?1",
                        [safe + 1],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(storage)?;
                if let Some((event_id, payload, state)) = row {
                    if state == "uncertain" || (state == "sent" && !self.replay_safe) {
                        return Err(Box::new(Status::failed_precondition(
                            "reconciliation required",
                        )));
                    }
                    if payload.len() > credit.bytes as usize {
                        return Err(Box::new(Status::resource_exhausted("byte credit")));
                    }
                    tx.execute("UPDATE event SET state='sent' WHERE ordinal=?1", [safe + 1])
                        .map_err(storage)?;
                    (
                        Phase::Settlement(safe + 1, event_id.clone()),
                        Op::Record(Record {
                            ordinal: safe + 1,
                            event_id,
                            payload,
                            schema: self.schema.clone(),
                        }),
                    )
                } else {
                    (Phase::Drain(safe), Op::Drain(Drain { through: safe }))
                }
            }
            (Phase::Settlement(ordinal, id), Op::Settle(s))
                if *ordinal == s.ordinal && *id == s.event_id && s.ordinal == safe + 1 =>
            {
                match Outcome::try_from(s.outcome) {
                    Ok(Outcome::Confirmed) => {
                        tx.execute(
                            "UPDATE event SET state='confirmed' WHERE ordinal=?1",
                            [s.ordinal],
                        )
                        .map_err(storage)?;
                        tx.execute("UPDATE task SET safe=?1", [s.ordinal])
                            .map_err(storage)?;
                        (
                            Phase::Checkpoint(s.ordinal),
                            Op::Checkpoint(Barrier { through: s.ordinal }),
                        )
                    }
                    Ok(Outcome::Uncertain) => {
                        tx.execute(
                            "UPDATE event SET state='uncertain' WHERE ordinal=?1",
                            [s.ordinal],
                        )
                        .map_err(storage)?;
                        tx.commit().map_err(storage)?;
                        session.phase = Phase::Closed;
                        return Err(Box::new(Status::failed_precondition(
                            "reconciliation required",
                        )));
                    }
                    _ => return Err(invalid()),
                }
            }
            (Phase::Checkpoint(n), Op::Checkpoint(b)) if *n == b.through => {
                let changed = tx
                    .execute(
                        "UPDATE event SET state='checkpointed' WHERE ordinal=?1 AND state='confirmed'",
                        [b.through],
                    )
                    .map_err(storage)?;
                if changed != 1 {
                    return Err(invalid());
                }
                (Phase::Credit, Op::Checkpoint(b))
            }
            (Phase::Drain(n), Op::Drain(d)) if *n == d.through => (Phase::Closed, Op::Drain(d)),
            _ => return Err(invalid()),
        };
        tx.commit().map_err(storage)?;
        session.phase = next;
        Ok(Envelope {
            epoch,
            op: Some(response),
        })
    }
}
