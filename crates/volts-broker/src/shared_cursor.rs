//! Subscriber-local cursors against a shared ranked revision ring.
//!
//! Exact live delivery stays on the private path until Track B P09 lands.
//! These cursors prove isolation, debt and policy barriers for that switch.

use std::collections::HashMap;
use std::sync::Arc;

use crate::ranked_eval::{EvalFault, RankedEval, RankedRevision};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorFault {
    Retention,
    Policy,
    Closed,
}

#[derive(Clone, Debug)]
pub struct SubscriberCursor {
    pub sid: String,
    pub epoch: u32,
    pub policy: u64,
    pub next_cut: u64,
    pub debt_bytes: usize,
    pub closed: bool,
}

pub struct SharedWorker {
    eval: RankedEval,
    members: HashMap<String, SubscriberCursor>,
    joins_open: bool,
}

impl SharedWorker {
    pub fn new(eval: RankedEval) -> Self {
        Self {
            eval,
            members: HashMap::new(),
            joins_open: true,
        }
    }

    pub fn eval(&self) -> &RankedEval {
        &self.eval
    }

    pub fn eval_mut(&mut self) -> &mut RankedEval {
        &mut self.eval
    }

    pub fn freeze_joins(&mut self) {
        self.joins_open = false;
    }

    pub fn attach(
        &mut self,
        sid: String,
        epoch: u32,
        policy: u64,
        cut: u64,
    ) -> Result<RankedRevision, CursorFault> {
        if !self.joins_open {
            return Err(CursorFault::Closed);
        }
        let revision = self.eval.revision_at(cut).map_err(map_eval)?;
        let debt = revision.bytes;
        self.members.insert(
            sid.clone(),
            SubscriberCursor {
                sid,
                epoch,
                policy,
                next_cut: cut,
                debt_bytes: debt,
                closed: false,
            },
        );
        Ok(revision)
    }

    pub fn detach(&mut self, sid: &str) {
        self.members.remove(sid);
    }

    pub fn member(&self, sid: &str) -> Option<&SubscriberCursor> {
        self.members.get(sid)
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    /// Advance one healthy reader. A lagging peer that left the ring is marked
    /// for recovery and does not stall this call.
    pub fn poll(&mut self, sid: &str) -> Result<Vec<RankedRevision>, CursorFault> {
        let cursor = self.members.get(sid).ok_or(CursorFault::Closed)?;
        if cursor.closed {
            return Err(CursorFault::Closed);
        }
        match self.eval.suffix_after(cursor.next_cut) {
            Ok(suffix) => {
                if let Some(last) = suffix.last() {
                    let cursor = self.members.get_mut(sid).unwrap();
                    cursor.next_cut = last.cut;
                    cursor.debt_bytes = suffix.iter().map(|item| item.bytes).sum();
                }
                Ok(suffix)
            }
            Err(EvalFault::Retention) => {
                if let Some(cursor) = self.members.get_mut(sid) {
                    cursor.closed = true;
                    cursor.debt_bytes = 0;
                }
                Err(CursorFault::Retention)
            }
            Err(other) => Err(map_eval(other)),
        }
    }

    pub fn revoke(&mut self, sid: &str, policy: u64) {
        if let Some(cursor) = self.members.get_mut(sid) {
            if cursor.policy != policy {
                cursor.closed = true;
                cursor.debt_bytes = 0;
            }
        }
    }

    /// Prepare a destination worker at a common cut. The old membership stays
    /// live until the caller installs the new cursor.
    pub fn migrate_prepare(
        &self,
        destination: &SharedWorker,
        cut: u64,
    ) -> Result<Arc<RankedRevision>, CursorFault> {
        destination
            .eval
            .revision_at(cut)
            .map(Arc::new)
            .map_err(map_eval)
    }
}

fn map_eval(fault: EvalFault) -> CursorFault {
    match fault {
        EvalFault::Retention => CursorFault::Retention,
        EvalFault::Gap | EvalFault::Budget => CursorFault::Closed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan_identity::SortIdentity;
    use crate::ranked_eval::RankedRow;
    use serde_json::json;

    fn sort_qty() -> Vec<SortIdentity> {
        vec![SortIdentity {
            field: "qty".into(),
            dir: "asc".into(),
            nulls: "last".into(),
            exact: false,
        }]
    }

    fn row(key: &str, version: u64, qty: i64) -> RankedRow {
        RankedRow {
            key: key.into(),
            version,
            data: Arc::new(json!({"qty": qty})),
        }
    }

    fn seeded() -> SharedWorker {
        let mut eval = RankedEval::new(sort_qty());
        eval.rebuild(1, vec![row("A", 1, 1), row("B", 1, 2)], |_| true)
            .unwrap();
        SharedWorker::new(eval)
    }

    #[test]
    fn slow_member_falls_out_without_stalling_healthy_reader() {
        let mut worker = seeded();
        worker.attach("fast".into(), 1, 1, 1).unwrap();
        worker.attach("slow".into(), 1, 1, 1).unwrap();
        for cut in 2..=300u64 {
            worker
                .eval_mut()
                .apply(
                    cut,
                    "B".into(),
                    cut,
                    Some(row("B", cut, cut as i64).data),
                    |_| true,
                )
                .unwrap();
            let fast = worker.poll("fast").unwrap();
            assert_eq!(fast.last().unwrap().cut, cut);
        }
        assert_eq!(worker.poll("slow").unwrap_err(), CursorFault::Retention);
        assert!(worker.member("slow").unwrap().closed);
        let fast = worker.poll("fast").unwrap();
        assert!(fast.is_empty());
        assert_eq!(worker.member("fast").unwrap().next_cut, 300);
        worker.detach("slow");
        assert_eq!(worker.member_count(), 1);
    }

    #[test]
    fn plan_switch_releases_old_reservation_before_ack() {
        let mut source = seeded();
        source.attach("reader".into(), 1, 1, 1).unwrap();
        let mut dest_eval = RankedEval::new(sort_qty());
        dest_eval
            .rebuild(1, vec![row("A", 1, 1)], |_| true)
            .unwrap();
        dest_eval
            .apply(2, "C".into(), 2, Some(row("C", 2, 0).data), |_| true)
            .unwrap();
        let dest = SharedWorker::new(dest_eval);
        let prepared = source.migrate_prepare(&dest, 2).unwrap();
        assert_eq!(prepared.cut, 2);
        source.detach("reader");
        assert!(source.member("reader").is_none());
        assert_eq!(source.member_count(), 0);
    }

    #[test]
    fn revoke_one_equivalent_member_and_keep_the_other() {
        let mut worker = seeded();
        worker.attach("alpha".into(), 1, 7, 1).unwrap();
        worker.attach("beta".into(), 1, 7, 1).unwrap();
        worker.revoke("alpha", 8);
        assert!(worker.member("alpha").unwrap().closed);
        worker
            .eval_mut()
            .apply(2, "A".into(), 2, Some(row("A", 2, 3).data), |_| true)
            .unwrap();
        let beta = worker.poll("beta").unwrap();
        assert_eq!(beta.last().unwrap().cut, 2);
        assert_eq!(worker.poll("alpha").unwrap_err(), CursorFault::Closed);
    }
}
