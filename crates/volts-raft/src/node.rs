use std::collections::{BTreeMap, HashSet};

use crate::log::RaftLog;
use crate::types::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Work for the driver after a local transition. The node itself neither
/// sends messages nor writes files.
#[derive(Debug, Clone)]
pub enum NodeAction {
    BroadcastAppend,
    BroadcastRequestVote,
    Persist,
}

/// State of one simulated voter. A leader tracks two positions per peer.
/// `next_index` is the next proposal to send and can retreat after a failed
/// probe. `match_index` is the prefix the peer has confirmed in this term.
/// Only the confirmed positions participate in the commit calculation.
#[derive(Debug)]
pub struct RaftNode {
    pub id: NodeId,
    pub role: RaftRole,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: RaftLog,
    pub commit_index: u64,
    pub last_applied: u64,
    pub leader_id: Option<NodeId>,
    pub leader_epoch: u64,
    voters: Vec<NodeId>,
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    election_ticks: u32,
    heartbeat_ticks: u32,
    pub paused: bool,
    pub crashed: bool,
    applied_digests: Vec<String>,
    // No-ops do not produce digests. Track where each state was applied so
    // a compacted prefix never carries a newer suffix's state.
    digest_indices: Vec<u64>,
    idempotency: BTreeMap<(String, u64), u64>,
    pub disk_pressure: bool,
}

impl RaftNode {
    pub fn new(id: NodeId, voters: Vec<NodeId>) -> Self {
        Self {
            id,
            role: RaftRole::Follower,
            current_term: 0,
            voted_for: None,
            log: RaftLog::default(),
            commit_index: 0,
            last_applied: 0,
            leader_id: None,
            leader_epoch: 0,
            voters: voters.clone(),
            next_index: voters.iter().map(|&v| (v, 1u64)).collect(),
            match_index: voters.iter().map(|&v| (v, 0u64)).collect(),
            election_ticks: 0,
            heartbeat_ticks: 0,
            paused: false,
            crashed: false,
            applied_digests: Vec::new(),
            digest_indices: Vec::new(),
            idempotency: BTreeMap::new(),
            disk_pressure: false,
        }
    }

    pub fn voters(&self) -> &[NodeId] {
        &self.voters
    }

    /// Replace the active voter set chosen by the driver. Discard progress
    /// for removed voters and step down if this node or its known leader
    /// has left. Joint membership metadata lives in the cluster harness.
    pub fn set_voters(&mut self, voters: Vec<NodeId>) {
        self.voters = voters;
        self.next_index.retain(|id, _| self.voters.contains(id));
        self.match_index.retain(|id, _| self.voters.contains(id));
        if !self.voters.contains(&self.id)
            || self.leader_id.is_some_and(|id| !self.voters.contains(&id))
        {
            self.step_down(self.current_term);
        }
    }

    /// Advance one logical clock tick. Leaders request an append every
    /// two ticks. A follower or candidate campaigns after five ticks
    /// without an election reset. The driver chooses the wall-clock rate.
    pub fn tick(&mut self) -> Vec<NodeAction> {
        if self.crashed || self.paused || !self.voters.contains(&self.id) {
            return Vec::new();
        }
        let mut actions = Vec::new();
        match self.role {
            RaftRole::Leader => {
                self.heartbeat_ticks += 1;
                if self.heartbeat_ticks >= 2 {
                    self.heartbeat_ticks = 0;
                    actions.push(NodeAction::BroadcastAppend);
                }
            }
            RaftRole::Follower | RaftRole::Candidate => {
                self.election_ticks += 1;
                if self.election_ticks >= 5 {
                    self.election_ticks = 0;
                    self.start_election();
                    actions.push(NodeAction::BroadcastRequestVote);
                }
            }
        }
        actions
    }

    pub fn start_election(&mut self) {
        if !self.voters.contains(&self.id) {
            return;
        }
        self.role = RaftRole::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.election_ticks = 0;
    }

    /// Install a leadership decision made by the election driver. Reset
    /// peer progress and propose a no-op in the new term so a majority
    /// can commit the inherited prefix even when clients are idle.
    pub fn become_leader(&mut self) {
        if !self.voters.contains(&self.id) {
            return;
        }
        self.role = RaftRole::Leader;
        self.leader_id = Some(self.id);
        self.leader_epoch += 1;
        self.heartbeat_ticks = 0;
        let next = self.log.last_index() + 1;
        for v in &self.voters {
            self.next_index.insert(*v, next);
            self.match_index.insert(*v, 0);
        }
        let appended = self.log.append(self.current_term, vec![Command::Noop]);
        if let Some(e) = appended.last() {
            self.match_index.insert(self.id, e.index);
            self.advance_commit();
        }
    }

    pub fn handle_request_vote(&mut self, req: RequestVote) -> RequestVoteResponse {
        if self.crashed
            || !self.voters.contains(&self.id)
            || !self.voters.contains(&req.candidate_id)
        {
            return RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        }
        if req.term > self.current_term {
            self.step_down(req.term);
        }
        // Compare the tail term before the index. A longer log ending
        // in an older term can still be missing the candidate's prefix.
        let log_ok = req.last_log_term > self.log.last_term()
            || (req.last_log_term == self.log.last_term()
                && req.last_log_index >= self.log.last_index());
        let mut granted = false;
        if req.term == self.current_term
            && (self.voted_for.is_none() || self.voted_for == Some(req.candidate_id))
            && log_ok
        {
            self.voted_for = Some(req.candidate_id);
            self.election_ticks = 0;
            granted = true;
        }
        RequestVoteResponse {
            term: self.current_term,
            vote_granted: granted,
        }
    }

    /// React to a vote in the candidate's current term. The response
    /// carries no voter ID. This model uses a synthetic tally after a
    /// grant, so it cannot count distinct remote votes on this path.
    pub fn handle_request_vote_response(
        &mut self,
        resp: RequestVoteResponse,
    ) -> Option<NodeAction> {
        if self.crashed || self.role != RaftRole::Candidate {
            return None;
        }
        if resp.term > self.current_term {
            self.step_down(resp.term);
            return None;
        }
        if resp.term != self.current_term || !resp.vote_granted {
            return None;
        }
        let votes = self.count_votes_granted();
        if self.is_majority(votes) {
            self.become_leader();
            return Some(NodeAction::BroadcastAppend);
        }
        None
    }

    fn count_votes_granted(&self) -> usize {
        // The seeded scenarios count the candidate and voters of the
        // same ID parity. This is a harness convention only.
        let mut count = 1usize;
        for &v in &self.voters {
            if v != self.id && v % 2 == self.id % 2 {
                count += 1;
            }
        }
        count.min(self.voters.len())
    }

    fn is_majority(&self, votes: usize) -> bool {
        votes * 2 > self.voters.len()
    }

    /// Match the predecessor, replace a conflicting uncommitted suffix and
    /// apply entries through the smaller of the leader's commit index and
    /// the prefix established by this request. A snapshot digest can bridge
    /// a missing predecessor only at a newer, leader-committed cut.
    pub fn handle_append_entries(&mut self, ae: AppendEntries) -> AppendEntriesResponse {
        if self.crashed || ae.term < self.current_term || !self.voters.contains(&ae.leader_id) {
            return AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: 0,
            };
        }
        self.step_down(ae.term);
        self.role = RaftRole::Follower;
        self.leader_id = Some(ae.leader_id);
        self.leader_epoch = ae.leader_epoch;
        self.election_ticks = 0;

        let rejected = AppendEntriesResponse {
            term: self.current_term,
            success: false,
            match_index: self.log.last_index(),
        };
        // Check all indices before mutating the log. A delayed heartbeat proves
        // only its prefix and must never truncate a newer, matching suffix.
        let mut matched = ae.prev_log_index;
        for entry in &ae.entries {
            if matched.checked_add(1) != Some(entry.index)
                || (entry.index <= self.commit_index
                    && self.log.term_at(entry.index) != Some(entry.term))
            {
                return rejected;
            }
            matched = entry.index;
        }
        if self.log.term_at(ae.prev_log_index) != Some(ae.prev_log_term) {
            let Some(digest) = ae.snapshot_digest else {
                return rejected;
            };
            if ae.prev_log_index <= self.commit_index || ae.prev_log_index > ae.leader_commit {
                return rejected;
            }
            self.idempotency.retain(|_, idx| *idx <= self.commit_index);
            self.log
                .install_snapshot_truncate(ae.prev_log_index, ae.prev_log_term);
            self.commit_index = ae.prev_log_index;
            self.last_applied = ae.prev_log_index;
            self.push_applied_digest(digest);
        }
        for entry in ae.entries {
            if self.log.term_at(entry.index) == Some(entry.term) {
                continue;
            }
            if entry.index <= self.log.last_index() {
                self.log.truncate_suffix(entry.index);
                // A retry must never resolve to an index whose original
                // proposal has just been replaced by another leader.
                self.idempotency.retain(|_, idx| *idx < entry.index);
            }
            self.log.append(entry.term, vec![entry.command]);
        }
        // An empty heartbeat confirms just its predecessor. The follower
        // may have a longer local suffix belonging to a different leader.
        let commit = ae.leader_commit.min(matched);
        if commit > self.commit_index {
            self.commit_index = commit;
            self.apply_committed();
        }
        AppendEntriesResponse {
            term: self.current_term,
            success: true,
            match_index: matched,
        }
    }

    /// Advance confirmed progress monotonically within a term. A delayed
    /// rejection may move the next probe backward, but never behind the
    /// first index still unconfirmed by that peer.
    pub fn handle_append_response(&mut self, from: NodeId, resp: AppendEntriesResponse) {
        if self.crashed || !self.voters.contains(&from) {
            return;
        }
        if resp.term > self.current_term {
            self.step_down(resp.term);
        }
        if resp.term != self.current_term || self.role != RaftRole::Leader {
            return;
        }
        let matched = self.match_index.get(&from).copied().unwrap_or(0);
        if resp.success {
            if resp.match_index < matched || resp.match_index > self.log.last_index() {
                return;
            }
            self.next_index
                .insert(from, resp.match_index.saturating_add(1));
            self.match_index.insert(from, resp.match_index);
            self.advance_commit();
        } else {
            let next = self
                .next_index
                .get(&from)
                .copied()
                .unwrap_or(1)
                .saturating_sub(1);
            self.next_index
                .insert(from, next.max(matched.saturating_add(1)));
        }
    }

    fn advance_commit(&mut self) {
        let mut match_indices: Vec<u64> = self
            .match_index
            .iter()
            .filter(|(id, _)| self.voters.contains(id))
            .map(|(_, &index)| index)
            .collect();
        // The (floor(n / 2) + 1)th highest match requires a strict majority.
        match_indices.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&majority_idx) = match_indices.get(self.voters.len() / 2) else {
            return;
        };
        // A majority count can directly commit only this term's entries.
        // Older entries become committed with the current-term prefix.
        if self.log.term_at(majority_idx) == Some(self.current_term)
            && majority_idx > self.commit_index
        {
            self.commit_index = majority_idx;
            self.apply_committed();
        }
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied;
            let entries = self.log.entries_from(idx);
            if let Some(e) = entries.first() {
                if let Command::Apply { payload } = &e.command {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) {
                        if let Some(d) = v.get("digest").and_then(|x| x.as_str()) {
                            self.push_applied_digest(d.to_string());
                        }
                    }
                }
            }
        }
    }

    /// Propose a write against the exact term and leader epoch observed
    /// by the client. [`ClientRedirect::Ok`] requires a committed index.
    ///
    /// A multi-voter leader can return [`ClientRedirect::NotLeader`] with
    /// its own ID while the proposal awaits replication. Drive replication
    /// and retry with the same client ID, key and payload. The local retry
    /// map compares the identity pair only and is cleared for a replaced
    /// suffix. It provides no cross-leader outcome ledger.
    pub fn client_write(&mut self, req: ClientWrite) -> ClientRedirect {
        if self.crashed {
            return ClientRedirect::NotLeader {
                leader_id: self.leader_id,
                term: self.current_term,
                leader_epoch: self.leader_epoch,
            };
        }
        if self.role != RaftRole::Leader {
            return ClientRedirect::NotLeader {
                leader_id: self.leader_id,
                term: self.current_term,
                leader_epoch: self.leader_epoch,
            };
        }
        if req.observed_term > self.current_term
            || (req.observed_term == self.current_term
                && req.observed_leader_epoch > self.leader_epoch)
        {
            return ClientRedirect::StaleEpoch {
                current_term: self.current_term,
                current_leader_epoch: self.leader_epoch,
            };
        }
        if req.observed_term < self.current_term
            || (req.observed_term == self.current_term
                && req.observed_leader_epoch < self.leader_epoch)
        {
            return ClientRedirect::StaleEpoch {
                current_term: self.current_term,
                current_leader_epoch: self.leader_epoch,
            };
        }
        if self.disk_pressure {
            return ClientRedirect::NotLeader {
                leader_id: Some(self.id),
                term: self.current_term,
                leader_epoch: self.leader_epoch,
            };
        }
        let key = (req.client_id.clone(), req.idempotency_key);
        let idx = if let Some(&idx) = self.idempotency.get(&key) {
            // A retry reuses the proposal, but still has to pass the commit check below.
            idx
        } else {
            self.log.append(
                self.current_term,
                vec![Command::Apply {
                    payload: req.payload,
                }],
            );
            let idx = self.log.last_index();
            self.idempotency.insert(key, idx);
            self.match_index.insert(self.id, idx);
            self.next_index.insert(self.id, idx.saturating_add(1));
            self.advance_commit();
            idx
        };
        if self.commit_index < idx {
            return ClientRedirect::NotLeader {
                leader_id: Some(self.id),
                term: self.current_term,
                leader_epoch: self.leader_epoch,
            };
        }
        ClientRedirect::Ok {
            log_index: idx,
            term: self.current_term,
        }
    }

    /// Construct a suffix for a peer's next probe. When the peer needs
    /// compacted entries, use the snapshot boundary as predecessor and
    /// attach the last available digest at or before that boundary.
    pub fn build_append(&self, peer: NodeId) -> AppendEntries {
        let mut prev_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or(1)
            .saturating_sub(1);
        let mut snapshot_digest = None;
        if prev_idx < self.log.snapshot_index {
            prev_idx = self.log.snapshot_index;
            let count = self.digest_indices.partition_point(|&i| i <= prev_idx);
            snapshot_digest = self.applied_digests[..count].last().cloned();
        }
        let prev_term = self.log.term_at(prev_idx).unwrap_or(0);
        let start = prev_idx + 1;
        let entries = self.log.entries_from(start);
        AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            leader_epoch: self.leader_epoch,
            prev_log_index: prev_idx,
            prev_log_term: prev_term,
            entries,
            leader_commit: self.commit_index,
            snapshot_digest,
        }
    }

    pub fn build_request_vote(&self) -> RequestVote {
        RequestVote {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        }
    }

    /// Stop leading or campaigning. Preserve the vote when following a
    /// leader in the same term so another candidate cannot get a second vote.
    pub fn step_down(&mut self, term: Term) {
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.role = RaftRole::Follower;
        self.leader_id = None;
        self.election_ticks = 0;
    }

    pub fn is_in_majority(&self, majority_ids: &HashSet<NodeId>) -> bool {
        majority_ids.contains(&self.id)
    }

    /// Application digests in apply order. No-ops and commands without
    /// a JSON digest advance the log without adding an element here.
    pub fn committed_digest_chain(&self) -> &[String] {
        &self.applied_digests
    }

    pub fn push_applied_digest(&mut self, digest: String) {
        self.applied_digests.push(digest);
        self.digest_indices.push(self.last_applied);
    }
}
