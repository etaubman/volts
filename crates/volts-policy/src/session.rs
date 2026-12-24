use std::collections::HashMap;

use crate::policy::AuthEpoch;
use crate::principal::Principal;

#[derive(Debug, Clone)]
pub struct Session {
    pub session_id: String,
    pub principal: Principal,
    pub bound_epoch: AuthEpoch,
    pub invalidated: bool,
}

#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: HashMap<String, Session>,
}

impl SessionRegistry {
    pub fn open(&mut self, session_id: &str, principal: Principal, epoch: AuthEpoch) -> &Session {
        let s = Session {
            session_id: session_id.into(),
            principal,
            bound_epoch: epoch,
            invalidated: false,
        };
        self.sessions.insert(session_id.to_string(), s);
        self.sessions.get(session_id).expect("inserted")
    }

    pub fn get(&self, id: &str) -> Option<&Session> {
        self.sessions.get(id)
    }

    /// Mark sessions from earlier epochs and count only newly invalidated
    /// entries. Repeating the same barrier is safe. The caller owns the
    /// corresponding connections and must stop any outstanding deliveries.
    pub fn invalidate_below_epoch(&mut self, barrier: AuthEpoch) -> usize {
        let mut n = 0;
        for s in self.sessions.values_mut() {
            if s.bound_epoch.0 < barrier.0 && !s.invalidated {
                s.invalidated = true;
                n += 1;
            }
        }
        n
    }

    pub fn is_active(&self, id: &str, current: AuthEpoch) -> bool {
        self.sessions
            .get(id)
            .is_some_and(|s| !s.invalidated && s.bound_epoch.0 >= current.0)
    }
}
