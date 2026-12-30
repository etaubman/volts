use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use crate::log::RaftLog;
use crate::quorum_commit::{commit_index_if_current_term, majority_replicated_index};
use crate::types::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Work for the driver after a local transition. The node itself neither
/// sends messages nor writes files.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// Proposed log index per client identity. Cleared when an uncommitted suffix is replaced.
    pending_proposals: BTreeMap<(String, u64), u64>,
    /// Committed outcomes rebuilt from the log and updated as entries apply.
    committed_outcomes: BTreeMap<(String, u64), u64>,
    /// Distinct grants received in `current_term` while campaigning.
    votes_granted: HashSet<NodeId>,
    pending_actions: Vec<NodeAction>,
    /// Optional on-disk election metadata (see [`FileVoteStore`]).
    vote_state_path: Option<PathBuf>,
    /// Set when durable election fields change and the driver should run `NodeAction::Persist`.
    pub persist_due: bool,
    pub disk_pressure: bool,
    /// Elections and commit advancement both require a majority of each set.
    joint_commit_quorum: Option<(Vec<NodeId>, Vec<NodeId>)>,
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
            pending_proposals: BTreeMap::new(),
            committed_outcomes: BTreeMap::new(),
            votes_granted: HashSet::new(),
            pending_actions: Vec::new(),
            vote_state_path: None,
            persist_due: false,
            disk_pressure: false,
            joint_commit_quorum: None,
        }
    }

    /// Route persisted `current_term` / `voted_for` updates to this path.
    pub fn set_vote_state_path(&mut self, path: impl Into<PathBuf>) {
        self.vote_state_path = Some(path.into());
    }

    pub fn vote_state_path(&self) -> Option<&Path> {
        self.vote_state_path.as_deref()
    }

    /// Flush durable election fields when a path is configured.
    pub fn persist_vote_state_if_configured(&self) -> std::io::Result<()> {
        let Some(path) = &self.vote_state_path else {
            return Ok(());
        };
        self.persisted_state().save_atomic(path)
    }

    /// Serializable election metadata for durable storage.
    pub fn persisted_state(&self) -> RaftPersistedState {
        RaftPersistedState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }
    }

    /// Restore durable election metadata after a restart. In-memory role and log state
    /// remain the driver's responsibility.
    pub fn restore_persisted_state(&mut self, state: RaftPersistedState) {
        self.current_term = state.current_term;
        self.voted_for = state.voted_for;
        self.role = RaftRole::Follower;
        self.leader_id = None;
        self.votes_granted.clear();
        self.persist_due = false;
    }

    pub fn clear_persist_due(&mut self) {
        self.persist_due = false;
    }

    /// Actions queued by state transitions since the last drain.
    pub fn take_pending_actions(&mut self) -> Vec<NodeAction> {
        std::mem::take(&mut self.pending_actions)
    }

    fn enqueue_persist(&mut self) {
        self.persist_due = true;
        if !self
            .pending_actions
            .iter()
            .any(|a| matches!(a, NodeAction::Persist))
        {
            self.pending_actions.push(NodeAction::Persist);
        }
    }

    /// Apply durable election fields. With a vote-state path, persist first and
    /// fail closed on I/O errors; otherwise enqueue `NodeAction::Persist`.
    fn persist_and_apply(&mut self, state: RaftPersistedState) -> bool {
        if let Some(path) = &self.vote_state_path {
            if state.save_atomic(path).is_err() {
                return false;
            }
            self.persist_due = false;
        } else {
            self.enqueue_persist();
        }
        self.current_term = state.current_term;
        self.voted_for = state.voted_for;
        true
    }

    pub fn voters(&self) -> &[NodeId] {
        &self.voters
    }

    /// Replace the active voter set chosen by the driver. Discard progress
    /// for removed voters and step down if this node or its known leader
    /// has left. Joint membership metadata lives in the cluster harness.
    pub fn set_voters(&mut self, voters: Vec<NodeId>) {
        self.voters = voters;
        self.votes_granted.retain(|id| self.voters.contains(id));
        self.next_index.retain(|id, _| self.voters.contains(id));
        self.match_index.retain(|id, _| self.voters.contains(id));
        if !self.voters.contains(&self.id)
            || self.leader_id.is_some_and(|id| !self.voters.contains(&id))
        {
            self.step_down(self.current_term);
        }
    }

    /// Require strict majorities of both `C_old` and `C_new` for new
    /// elections and commits. A voter has one vote in each set it belongs to.
    pub fn set_joint_commit_quorum(
        &mut self,
        mut old_voters: Vec<NodeId>,
        mut new_voters: Vec<NodeId>,
    ) {
        old_voters.sort_unstable();
        old_voters.dedup();
        new_voters.sort_unstable();
        new_voters.dedup();
        self.joint_commit_quorum = Some((old_voters, new_voters));
    }

    pub fn clear_joint_commit_quorum(&mut self) {
        self.joint_commit_quorum = None;
    }

    /// Step back from leader to candidate without starting a new term (joint election liveness).
    pub fn demote_leader_to_candidate(&mut self) {
        if self.role != RaftRole::Leader {
            return;
        }
        self.role = RaftRole::Candidate;
        self.leader_id = None;
        self.election_ticks = 0;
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
                    if self.start_election() {
                        actions.push(NodeAction::BroadcastRequestVote);
                    }
                }
            }
        }
        actions.extend(self.take_pending_actions());
        actions
    }

    pub fn start_election(&mut self) -> bool {
        if !self.voters.contains(&self.id) {
            return false;
        }
        let next = RaftPersistedState {
            current_term: self.current_term.saturating_add(1),
            voted_for: Some(self.id),
        };
        if !self.persist_and_apply(next) {
            return false;
        }
        self.role = RaftRole::Candidate;
        self.votes_granted.clear();
        self.votes_granted.insert(self.id);
        self.leader_id = None;
        self.election_ticks = 0;
        true
    }

    /// Install a leadership decision made by the election driver. Reset
    /// peer progress and propose a no-op in the new term so a majority
    /// can commit the inherited prefix even when clients are idle.
    pub fn become_leader(&mut self) {
        if self.crashed || !self.voters.contains(&self.id) {
            return;
        }
        // A premature transition appends a no-op and changes the epoch.
        // Demoting a node afterwards cannot undo those side effects.
        if self.joint_commit_quorum.is_some()
            && (self.role != RaftRole::Candidate || !self.has_election_quorum())
        {
            return;
        }
        self.role = RaftRole::Leader;
        self.leader_id = Some(self.id);
        self.leader_epoch += 1;
        self.heartbeat_ticks = 0;
        self.rebuild_committed_outcomes();
        self.seed_pending_proposals_from_uncommitted_log();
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
                voter_id: self.id,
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
            let next = RaftPersistedState {
                current_term: self.current_term,
                voted_for: Some(req.candidate_id),
            };
            if self.persist_and_apply(next) {
                self.election_ticks = 0;
                granted = true;
            }
        }
        RequestVoteResponse {
            term: self.current_term,
            vote_granted: granted,
            voter_id: self.id,
        }
    }

    /// React to a term-bound vote from `from` (transport sender). Stale terms,
    /// spoofed `voter_id`, and duplicate grants do not advance the tally.
    pub fn handle_request_vote_response_from(
        &mut self,
        from: NodeId,
        resp: RequestVoteResponse,
    ) -> Option<NodeAction> {
        if resp.voter_id != from || !self.voters.contains(&from) {
            return None;
        }
        self.handle_request_vote_response_inner(resp)
    }

    /// Legacy entry point for drivers that only have the response body. The
    /// sender is assumed to match `resp.voter_id`.
    pub fn handle_request_vote_response(
        &mut self,
        resp: RequestVoteResponse,
    ) -> Option<NodeAction> {
        self.handle_request_vote_response_from(resp.voter_id, resp)
    }

    fn handle_request_vote_response_inner(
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
        if resp.term != self.current_term
            || !resp.vote_granted
            || !self.votes_granted.insert(resp.voter_id)
        {
            return None;
        }
        if self.has_election_quorum() {
            self.become_leader();
            return Some(NodeAction::BroadcastAppend);
        }
        None
    }

    fn has_election_quorum(&self) -> bool {
        if let Some((old, new)) = &self.joint_commit_quorum {
            let majority = |voters: &[NodeId]| {
                voters
                    .iter()
                    .filter(|id| self.votes_granted.contains(id))
                    .count()
                    > voters.len() / 2
            };
            majority(old) && majority(new)
        } else {
            self.votes_granted.len() > self.voters.len() / 2
        }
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
            self.pending_proposals
                .retain(|_, idx| *idx <= self.commit_index);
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
                self.pending_proposals.retain(|_, idx| *idx < entry.index);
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
        let Some(majority_idx) = self.replicable_majority_index() else {
            return;
        };
        if let Some(commit) = commit_index_if_current_term(
            majority_idx,
            self.commit_index,
            self.current_term,
            |idx| self.log.term_at(idx),
        ) {
            self.commit_index = commit;
            self.apply_committed();
        }
    }

    fn replicable_majority_index(&self) -> Option<u64> {
        if let Some((ref old, ref new)) = self.joint_commit_quorum {
            let old_idx = self.majority_replicated_among(old)?;
            let new_idx = self.majority_replicated_among(new)?;
            return Some(old_idx.min(new_idx));
        }
        let match_indices: Vec<u64> = self
            .match_index
            .iter()
            .filter(|(id, _)| self.voters.contains(id))
            .map(|(_, &index)| index)
            .collect();
        majority_replicated_index(&match_indices, self.voters.len())
    }

    fn majority_replicated_among(&self, voters: &[NodeId]) -> Option<u64> {
        if voters.is_empty() {
            return None;
        }
        let match_indices: Vec<u64> = voters
            .iter()
            .map(|id| self.match_index.get(id).copied().unwrap_or(0))
            .collect();
        majority_replicated_index(&match_indices, voters.len())
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied;
            if let Some(e) = self.log.entry_at(idx).cloned() {
                self.record_committed_entry(&e);
            }
        }
    }

    fn record_committed_entry(&mut self, entry: &LogEntry) {
        if let Command::Apply {
            payload,
            client_id,
            idempotency_key,
        } = &entry.command
        {
            if !client_id.is_empty() {
                let key = (client_id.clone(), *idempotency_key);
                self.committed_outcomes.insert(key.clone(), entry.index);
                self.pending_proposals.remove(&key);
            }
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) {
                if let Some(d) = v.get("digest").and_then(|x| x.as_str()) {
                    self.push_applied_digest(d.to_string());
                }
            }
        }
    }

    fn rebuild_committed_outcomes(&mut self) {
        self.committed_outcomes.clear();
        self.log.committed_apply(self.commit_index, |entry| {
            if let Command::Apply {
                client_id,
                idempotency_key,
                ..
            } = &entry.command
            {
                if !client_id.is_empty() {
                    self.committed_outcomes
                        .insert((client_id.clone(), *idempotency_key), entry.index);
                }
            }
        });
    }

    fn seed_pending_proposals_from_uncommitted_log(&mut self) {
        let start = self.commit_index.saturating_add(1);
        let end = self.log.last_index();
        if end < start {
            return;
        }
        for entry in self.log.entries_from(start) {
            if entry.index < start || entry.index > end {
                continue;
            }
            if let Command::Apply {
                client_id,
                idempotency_key,
                ..
            } = &entry.command
            {
                if !client_id.is_empty() {
                    self.pending_proposals
                        .insert((client_id.clone(), *idempotency_key), entry.index);
                }
            }
        }
    }

    fn pending_proposal_index(&self, key: &(String, u64)) -> Option<u64> {
        let idx = self.pending_proposals.get(key).copied()?;
        let entry = self.log.entry_at(idx)?;
        match &entry.command {
            Command::Apply {
                client_id,
                idempotency_key,
                ..
            } if !client_id.is_empty()
                && (client_id.as_str(), *idempotency_key) == (key.0.as_str(), key.1) =>
            {
                Some(idx)
            }
            _ => None,
        }
    }

    /// Look up the retained payload for an application-level retry check.
    /// Appended and committed identities are both checked against the log,
    /// since a new leader can replace an uncommitted suffix.
    pub fn retained_payload(&self, client: &str, sequence: u64) -> Option<&[u8]> {
        let key = (client.to_owned(), sequence);
        let index = self
            .committed_outcomes
            .get(&key)
            .or_else(|| self.pending_proposals.get(&key))?;
        match &self.log.entry_at(*index)?.command {
            Command::Apply {
                client_id,
                idempotency_key,
                payload,
            } if client_id == client && *idempotency_key == sequence => Some(payload),
            _ => None,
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
        if let Some(&idx) = self.committed_outcomes.get(&key) {
            return ClientRedirect::Ok {
                log_index: idx,
                term: self.log.term_at(idx).unwrap_or(self.current_term),
            };
        }
        let idx = if let Some(idx) = self.pending_proposal_index(&key) {
            idx
        } else {
            self.pending_proposals.remove(&key);
            self.log.append(
                self.current_term,
                vec![Command::Apply {
                    payload: req.payload,
                    client_id: req.client_id.clone(),
                    idempotency_key: req.idempotency_key,
                }],
            );
            let idx = self.log.last_index();
            self.pending_proposals.insert(key, idx);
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
            let next = RaftPersistedState {
                current_term: term,
                voted_for: None,
            };
            if !self.persist_and_apply(next) {
                return;
            }
            self.votes_granted.clear();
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
