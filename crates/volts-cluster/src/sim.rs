//! In-process three-node cluster driver for V23.

use std::collections::{HashMap, HashSet};

use sha2::{Digest, Sha256};
use volts_model::{OrderRow, StateMutation};
use volts_raft::{
    AppendEntries, AppendEntriesResponse, ClientRedirect, ClientWrite, Command, NodeAction,
    RaftNode, RaftPersistedState, RaftRole, RequestVote, RequestVoteResponse,
};
use volts_storage::partition::{generation_from_str, DurablePartition};

use crate::fault::{FaultStats, LinkFaultConfig, SimNetwork};
use crate::metadata::ClusterMetadata;
use crate::persist::{save_metadata_atomic, CLUSTER_METADATA_FILE};

#[derive(Debug, Clone)]
pub(crate) enum RaftMsg {
    RequestVote(RequestVote),
    RequestVoteResp(RequestVoteResponse),
    Append(AppendEntries),
    AppendResp(AppendEntriesResponse),
}

pub struct ClusterNode {
    pub raft: RaftNode,
    pub partition_dir: tempfile::TempDir,
    pub partition: DurablePartition,
    pub snapshot_install_interrupted: bool,
    /// Absolute log cursor of the local durable fixture, including no-ops.
    pub partition_applied: u64,
    /// A failed application must fence this replica before any further replies.
    pub application_error: Option<String>,
}

impl ClusterNode {
    fn apply_partition(&mut self) -> anyhow::Result<()> {
        let before = self.partition.store.committed_offset();
        while self.partition_applied < self.raft.commit_index {
            let index = self.partition_applied + 1;
            let entry = self
                .raft
                .log
                .entry_at(index)
                .ok_or_else(|| anyhow::anyhow!("missing partition command at {index}"))?;
            if let Command::Apply {
                payload,
                client_id,
                idempotency_key,
            } = &entry.command
            {
                let row: OrderRow = serde_json::from_slice(payload)?;
                let next = self.partition.store.committed_offset() + 1;
                let ack = self.partition.durable_write(
                    StateMutation::Replace(row),
                    client_id,
                    1,
                    *idempotency_key,
                    index,
                    index,
                )?;
                anyhow::ensure!(
                    ack.offset == next,
                    "unexpected duplicate at log position {index}"
                );
            }
            self.partition_applied = index;
        }
        if self.partition.store.committed_offset() != before {
            self.raft.push_applied_digest(self.partition.state_digest());
        }
        Ok(())
    }

    fn apply_or_fence(&mut self) {
        if self.raft.crashed
            || self.application_error.is_some()
            || self.snapshot_install_interrupted
        {
            return;
        }
        if let Err(err) = self.apply_partition() {
            self.application_error = Some(err.to_string());
            self.raft.crashed = true;
            self.raft.role = RaftRole::Follower;
            self.raft.leader_id = None;
        }
    }
}

/// Driver for a simulated election and replication run. Each node owns
/// a temporary storage fixture and a separate in-memory Raft log. The
/// network carries the original row and retry identity. Each node applies
/// only its locally committed prefix.
pub struct ClusterSim {
    pub metadata: ClusterMetadata,
    pub nodes: HashMap<u32, ClusterNode>,
    net: SimNetwork<RaftMsg>,
    pub votes_this_term: HashMap<(u32, u64), HashSet<u32>>,
    pub replication_lag: HashMap<u32, u64>,
}

impl ClusterSim {
    pub fn fault_stats(&self) -> &FaultStats {
        &self.net.stats
    }

    pub fn set_link(&mut self, from: u32, to: u32, cfg: LinkFaultConfig) {
        self.net.set_link(from, to, cfg);
    }

    pub fn isolate_minority(&mut self, majority: &[u32], minority: u32) {
        self.net.isolate_minority(majority, minority);
    }

    pub fn clear_partitions(&mut self) {
        self.net.clear_partitions();
    }

    pub fn pause_node(&mut self, id: u32, paused: bool) {
        self.net.pause_node(id, paused);
    }

    pub fn new_three_node(seed: u64) -> anyhow::Result<Self> {
        let voters = vec![1, 2, 3];
        let mut nodes = HashMap::new();
        for id in &voters {
            let dir = tempfile::TempDir::new()?;
            let gen = generation_from_str(&format!("v23-node-{id}"));
            let part = DurablePartition::open(dir.path(), gen)?;
            let mut raft = RaftNode::new(*id, voters.clone());
            let vote_path = dir.path().join("raft-vote.json");
            raft.set_vote_state_path(&vote_path);
            nodes.insert(
                *id,
                ClusterNode {
                    raft,
                    partition_dir: dir,
                    partition: part,
                    snapshot_install_interrupted: false,
                    partition_applied: 0,
                    application_error: None,
                },
            );
        }
        let mut sim = Self {
            metadata: ClusterMetadata::fresh(voters),
            nodes,
            net: SimNetwork::new(seed),
            votes_this_term: HashMap::new(),
            replication_lag: HashMap::new(),
        };
        sim.persist_metadata_all()?;
        Ok(sim)
    }

    fn metadata_path(dir: &tempfile::TempDir) -> std::path::PathBuf {
        dir.path().join(CLUSTER_METADATA_FILE)
    }

    fn persist_metadata_all(&mut self) -> anyhow::Result<()> {
        for node in self.nodes.values() {
            save_metadata_atomic(&self.metadata, &Self::metadata_path(&node.partition_dir))?;
        }
        Ok(())
    }

    fn joint_quorum_sets(&self) -> Option<(Vec<u32>, Vec<u32>)> {
        let ClusterMetadata::V2(m) = &self.metadata else {
            return None;
        };
        let new = m.transition_target.as_ref()?;
        let joint = m.joint_voters.as_ref()?;
        if joint.is_empty() {
            return None;
        }
        Some((m.voters.clone(), new.clone()))
    }

    fn strict_majority(grants: usize, voters: usize) -> bool {
        voters > 0 && grants * 2 > voters
    }

    /// Whether `candidate` holds election grants from majorities of `C_old` and `C_new`.
    pub fn dual_quorum_met(&self, candidate: u32, term: u64) -> bool {
        let Some((old, new)) = self.joint_quorum_sets() else {
            return true;
        };
        let grants = self
            .votes_this_term
            .get(&(candidate, term))
            .cloned()
            .unwrap_or_default();
        let old_grants = old.iter().filter(|id| grants.contains(id)).count();
        let new_grants = new.iter().filter(|id| grants.contains(id)).count();
        Self::strict_majority(old_grants, old.len()) && Self::strict_majority(new_grants, new.len())
    }

    fn record_vote_grant(&mut self, candidate: u32, term: u64, voter: u32, granted: bool) {
        if !granted {
            return;
        }
        self.votes_this_term
            .entry((candidate, term))
            .or_default()
            .insert(voter);
    }

    fn raft_voters_from_metadata(&self) -> Vec<u32> {
        match &self.metadata {
            ClusterMetadata::V1(m) => m.voters.clone(),
            ClusterMetadata::V2(m) => m
                .joint_voters
                .as_ref()
                .cloned()
                .unwrap_or_else(|| m.voters.clone()),
        }
    }

    fn canonical_voters(mut voters: Vec<u32>) -> Vec<u32> {
        voters.sort_unstable();
        voters.dedup();
        voters
    }

    fn voters_match(a: &[u32], b: &[u32]) -> bool {
        Self::canonical_voters(a.to_vec()) == Self::canonical_voters(b.to_vec())
    }

    fn sync_raft_voters(&mut self) {
        let voters = self.raft_voters_from_metadata();
        let joint_quorum = self.joint_quorum_sets();
        for node in self.nodes.values_mut() {
            node.raft.set_voters(voters.clone());
            if let Some((old, new)) = &joint_quorum {
                node.raft.set_joint_commit_quorum(old.clone(), new.clone());
            } else {
                node.raft.clear_joint_commit_quorum();
            }
        }
    }

    fn enforce_joint_leadership(&mut self, node_id: u32) {
        if !matches!(self.metadata, ClusterMetadata::V2(_)) {
            return;
        }
        let should_demote = match self.nodes.get(&node_id) {
            Some(node) if node.raft.role == RaftRole::Leader => {
                !self.dual_quorum_met(node_id, node.raft.current_term)
            }
            _ => false,
        };
        if should_demote {
            self.nodes
                .get_mut(&node_id)
                .unwrap()
                .raft
                .demote_leader_to_candidate();
        }
    }

    fn drain_persist_actions(&mut self) {
        for node in self.nodes.values_mut() {
            if node.raft.persist_due {
                let _ = node.raft.persist_vote_state_if_configured();
                node.raft.clear_persist_due();
            }
        }
    }

    /// Find a node that currently considers itself leader. This local
    /// role check alone establishes neither reachability nor a majority.
    pub fn leader_id(&self) -> Option<u32> {
        self.nodes
            .values()
            .filter(|n| n.raft.role == RaftRole::Leader && !n.raft.crashed)
            .max_by_key(|n| (n.raft.current_term, std::cmp::Reverse(n.raft.id)))
            .map(|n| n.raft.id)
    }

    /// Advance node timers, dispatch one network step and sample each
    /// node's uncommitted suffix length. The lag sample compares a node's
    /// own last index with its commit index.
    fn deliver_pending(&mut self, steps: usize) {
        for _ in 0..steps {
            let deliveries = self.net.step();
            if deliveries.is_empty() {
                break;
            }
            for (from, to, msg) in deliveries {
                self.dispatch(to, from, msg);
                self.enforce_joint_leadership(to);
            }
        }
    }

    pub fn tick_cluster(&mut self) {
        let mut ids: Vec<_> = self.nodes.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            let actions = {
                let node = self.nodes.get_mut(&id).unwrap();
                let actions = node.raft.tick();
                node.apply_or_fence();
                actions
            };
            if actions
                .iter()
                .any(|a| matches!(a, NodeAction::BroadcastRequestVote))
            {
                let term = self.nodes.get(&id).unwrap().raft.current_term;
                self.record_vote_grant(id, term, id, true);
            }
            for act in actions {
                match act {
                    NodeAction::BroadcastAppend => self.broadcast_append(id),
                    NodeAction::BroadcastRequestVote => self.broadcast_request_vote(id),
                    NodeAction::Persist => {}
                }
            }
            self.drain_persist_actions();
            self.deliver_pending(4);
        }
        self.deliver_pending(4);
        for node in self.nodes.values_mut() {
            let lag = node
                .raft
                .log
                .last_index()
                .saturating_sub(node.raft.commit_index);
            self.replication_lag.insert(node.raft.id, lag);
        }
    }

    fn broadcast_request_vote(&mut self, from: u32) {
        let req = self.nodes.get(&from).unwrap().raft.build_request_vote();
        for &to in self.nodes[&from].raft.voters() {
            if to != from {
                self.net.send(from, to, RaftMsg::RequestVote(req.clone()));
            }
        }
    }

    fn broadcast_append(&mut self, from: u32) {
        for to in self.nodes.keys().copied() {
            if to != from {
                let ae = self.nodes.get(&from).unwrap().raft.build_append(to);
                self.net.send(from, to, RaftMsg::Append(ae));
            }
        }
    }

    fn dispatch(&mut self, to: u32, from: u32, msg: RaftMsg) {
        if !self.nodes.contains_key(&to) {
            return;
        }
        match msg {
            RaftMsg::RequestVote(req) => {
                let resp = self
                    .nodes
                    .get_mut(&to)
                    .unwrap()
                    .raft
                    .handle_request_vote(req);
                self.net.send(to, from, RaftMsg::RequestVoteResp(resp));
            }
            RaftMsg::RequestVoteResp(resp) => {
                let in_voters = self
                    .nodes
                    .get(&to)
                    .map(|n| n.raft.voters().contains(&from))
                    .unwrap_or(false);
                if !in_voters || resp.voter_id != from {
                    return;
                }
                let term = resp.term;
                let node = &self.nodes[&to].raft;
                let granted = resp.vote_granted
                    && !node.crashed
                    && node.role == RaftRole::Candidate
                    && term == node.current_term;
                self.record_vote_grant(to, term, from, granted);
                let action = self
                    .nodes
                    .get_mut(&to)
                    .unwrap()
                    .raft
                    .handle_request_vote_response_from(from, resp);
                self.nodes.get_mut(&to).unwrap().apply_or_fence();
                if matches!(action, Some(NodeAction::BroadcastAppend)) {
                    // The Raft core has already checked both voter sets.
                    debug_assert!(self.dual_quorum_met(to, term));
                    self.broadcast_append(to);
                }
            }
            RaftMsg::Append(ae) => {
                let resp = self
                    .nodes
                    .get_mut(&to)
                    .unwrap()
                    .raft
                    .handle_append_entries(ae);
                let node = self.nodes.get_mut(&to).unwrap();
                node.apply_or_fence();
                if node.application_error.is_none() {
                    self.net.send(to, from, RaftMsg::AppendResp(resp));
                }
            }
            RaftMsg::AppendResp(resp) => {
                self.nodes
                    .get_mut(&to)
                    .unwrap()
                    .raft
                    .handle_append_response(from, resp);
                self.nodes.get_mut(&to).unwrap().apply_or_fence();
            }
        }
        self.nodes.get_mut(&to).unwrap().apply_or_fence();
        self.drain_persist_actions();
    }

    /// Add a simulated node when membership grows (e.g. joint replacement).
    pub fn ensure_node(&mut self, id: u32) -> anyhow::Result<()> {
        if self.nodes.contains_key(&id) {
            return Ok(());
        }
        let voters = self.raft_voters_from_metadata();
        let dir = tempfile::TempDir::new()?;
        save_metadata_atomic(&self.metadata, &Self::metadata_path(&dir))?;
        let gen = generation_from_str(&format!("v23-node-{id}"));
        let part = DurablePartition::open(dir.path(), gen)?;
        let vote_path = dir.path().join("raft-vote.json");
        let mut raft = RaftNode::new(id, voters);
        raft.set_vote_state_path(&vote_path);
        if let Some((old, new)) = self.joint_quorum_sets() {
            raft.set_joint_commit_quorum(old, new);
        }
        self.nodes.insert(
            id,
            ClusterNode {
                raft,
                partition_dir: dir,
                partition: part,
                snapshot_install_interrupted: false,
                partition_applied: 0,
                application_error: None,
            },
        );
        Ok(())
    }

    /// Replicate an order before writing any local fixture. A pending
    /// proposal keeps its original response until the caller retries.
    pub fn client_write_on_leader(
        &mut self,
        row: OrderRow,
        client_id: &str,
        seq: u64,
    ) -> anyhow::Result<Option<ClientRedirect>> {
        let Some(leader) = self.leader_id() else {
            return Ok(None);
        };
        anyhow::ensure!(!client_id.is_empty(), "missing client identity");
        let payload = serde_json::to_vec(&row)?;
        let node = self.nodes.get_mut(&leader).unwrap();
        anyhow::ensure!(
            !node.snapshot_install_interrupted,
            "partition install pending"
        );
        if let Some(previous) = node.raft.retained_payload(client_id, seq) {
            anyhow::ensure!(previous == payload, "SEQUENCE_CONFLICT");
        }
        let resp = node.raft.client_write(ClientWrite {
            client_id: client_id.into(),
            idempotency_key: seq,
            payload,
            observed_term: node.raft.current_term,
            observed_leader_epoch: node.raft.leader_epoch,
        });
        node.apply_or_fence();
        if node.application_error.is_none() {
            self.broadcast_append(leader);
            self.deliver_pending(4);
        }
        let node = &self.nodes[&leader];
        if let Some(error) = &node.application_error {
            anyhow::bail!("node {leader} cannot apply committed rows: {error}");
        }
        if let ClientRedirect::Ok { log_index, .. } = &resp {
            anyhow::ensure!(*log_index <= node.partition_applied, "local apply pending");
        }
        Ok(Some(resp))
    }

    pub fn kill_leader(&mut self) {
        if let Some(l) = self.leader_id() {
            self.net.crash_node(l, true);
            self.nodes.get_mut(&l).unwrap().raft.crashed = true;
            self.nodes.get_mut(&l).unwrap().raft.role = RaftRole::Follower;
            self.nodes.get_mut(&l).unwrap().raft.leader_id = None;
        }
    }

    /// Resume the existing in-memory node after a simulated crash. Its log
    /// stays in the model throughout this operation.
    pub fn restart_node(&mut self, id: u32) {
        if self
            .nodes
            .get(&id)
            .is_some_and(|n| n.application_error.is_some())
        {
            return;
        }
        self.net.crash_node(id, false);
        if let Some(n) = self.nodes.get_mut(&id) {
            n.raft.crashed = false;
            n.raft.paused = false;
        }
    }

    /// Return a digest shared by a strict majority of configured voters
    /// at their latest application point. Nodes without a digest contribute
    /// no vote but still count toward the required majority.
    pub fn majority_committed_digest(&self) -> Option<String> {
        let mut counts: HashMap<String, usize> = HashMap::new();
        let voters = match &self.metadata {
            ClusterMetadata::V1(m) => &m.voters,
            ClusterMetadata::V2(m) => &m.voters,
        };
        for n in self.nodes.values().filter(|n| {
            voters.contains(&n.raft.id)
                && n.application_error.is_none()
                && !n.snapshot_install_interrupted
        }) {
            if let Some(d) = n.raft.committed_digest_chain().last() {
                *counts.entry(d.clone()).or_default() += 1;
            }
        }
        counts
            .into_iter()
            .find(|(_, c)| *c * 2 > voters.len())
            .map(|(d, _)| d)
    }

    /// Count durable business writes on the selected node. Compare
    /// samples before and after isolation to measure changes during a fault.
    pub fn minority_authoritative_writes(&self, minority: u32) -> usize {
        self.nodes
            .get(&minority)
            .map(|n| n.partition.store.committed_offset() as usize)
            .unwrap_or(0)
    }

    pub fn set_disk_pressure(&mut self, leader: u32, on: bool) {
        if let Some(n) = self.nodes.get_mut(&leader) {
            n.raft.disk_pressure = on;
        }
    }

    /// Enter joint consensus: `C_old` stays in `voters`, `joint_voters` is the
    /// union of `C_old` and `new_voters`, and `transition_target` records `C_new`.
    pub fn begin_membership_joint_to(&mut self, new_voters: Vec<u32>) -> anyhow::Result<()> {
        let new_voters = Self::canonical_voters(new_voters);
        if new_voters.is_empty() {
            anyhow::bail!("target voter set must not be empty");
        }
        let ClusterMetadata::V2(ref m) = self.metadata else {
            anyhow::bail!("membership changes require V2 metadata");
        };
        if m.joint_voters.is_some() {
            anyhow::bail!("already in joint configuration");
        }
        let prev_metadata = self.metadata.clone();
        let ClusterMetadata::V2(ref mut m) = self.metadata else {
            unreachable!();
        };
        let mut joint = m.voters.clone();
        for id in &new_voters {
            if !joint.contains(id) {
                joint.push(*id);
            }
        }
        joint = Self::canonical_voters(joint);
        m.transition_target = Some(new_voters);
        m.joint_voters = Some(joint);
        m.cluster_epoch += 1;
        self.sync_raft_voters();
        if let Err(err) = self.persist_metadata_all() {
            self.metadata = prev_metadata;
            self.sync_raft_voters();
            return Err(err);
        }
        Ok(())
    }

    /// Stage one added voter as `C_new = C_old ∪ {add}`.
    pub fn begin_membership_joint(&mut self, add: u32) -> anyhow::Result<()> {
        let new = match &self.metadata {
            ClusterMetadata::V2(m) => {
                let mut v = m.voters.clone();
                if !v.contains(&add) {
                    v.push(add);
                }
                v
            }
            _ => anyhow::bail!("membership changes require V2 metadata"),
        };
        self.begin_membership_joint_to(new)
    }

    pub fn complete_membership_joint(&mut self, new_voters: Vec<u32>) -> anyhow::Result<()> {
        let new_voters = Self::canonical_voters(new_voters);
        if new_voters.is_empty() {
            anyhow::bail!("new voter set must not be empty");
        }
        let ClusterMetadata::V2(ref m) = self.metadata else {
            anyhow::bail!("membership changes require V2 metadata");
        };
        if m.joint_voters.is_none() {
            anyhow::bail!("no joint transition is active");
        }
        let target = m
            .transition_target
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("joint transition missing target voter set"))?;
        if !Self::voters_match(target, &new_voters) {
            anyhow::bail!("new_voters must match the staged transition_target");
        }
        let prev_metadata = self.metadata.clone();
        if let ClusterMetadata::V2(ref mut m) = self.metadata {
            m.voters = new_voters;
            m.joint_voters = None;
            m.transition_target = None;
            m.cluster_epoch += 1;
        }
        self.sync_raft_voters();
        if let Err(err) = self.persist_metadata_all() {
            self.metadata = prev_metadata;
            self.sync_raft_voters();
            return Err(err);
        }
        Ok(())
    }

    /// Drop every in-memory node and rebuild from on-disk vote + membership state.
    pub fn restart_cluster_from_disk(&mut self) -> anyhow::Result<()> {
        let seed = self.net.stats.delivered;
        let mut rebuilt = HashMap::new();
        let metadata = self.metadata.clone();
        let mut canonical_meta = metadata;
        for (id, old) in self.nodes.drain() {
            let dir = old.partition_dir;
            let meta_path = Self::metadata_path(&dir);
            let loaded_meta = if meta_path.exists() {
                crate::persist::ClusterMetadataStore::new(&meta_path).load()?
            } else {
                canonical_meta.clone()
            };
            canonical_meta = loaded_meta.clone();
            let vote_path = dir.path().join("raft-vote.json");
            let vote = if vote_path.exists() {
                RaftPersistedState::load(&vote_path)?
            } else {
                RaftPersistedState::default()
            };
            let voters = match &loaded_meta {
                ClusterMetadata::V1(m) => m.voters.clone(),
                ClusterMetadata::V2(m) => m
                    .joint_voters
                    .as_ref()
                    .cloned()
                    .unwrap_or_else(|| m.voters.clone()),
            };
            let gen = generation_from_str(&format!("v23-node-{id}"));
            let part = DurablePartition::open(dir.path(), gen)?;
            let mut raft = RaftNode::new(id, voters);
            raft.set_vote_state_path(&vote_path);
            raft.restore_persisted_state(vote);
            rebuilt.insert(
                id,
                ClusterNode {
                    raft,
                    partition_dir: dir,
                    partition: part,
                    snapshot_install_interrupted: false,
                    partition_applied: 0,
                    application_error: None,
                },
            );
        }
        self.metadata = canonical_meta;
        self.nodes = rebuilt;
        self.net = SimNetwork::new(seed);
        self.votes_this_term.clear();
        self.sync_raft_voters();
        Ok(())
    }

    pub fn effective_voters(&self) -> Vec<u32> {
        self.raft_voters_from_metadata()
    }

    pub fn migrate_partition_generation(&mut self, partition: u32, to_gen: u64) {
        if let ClusterMetadata::V2(ref mut m) = self.metadata {
            if let Some(pg) = m
                .partition_generations
                .iter_mut()
                .find(|p| p.partition == partition)
            {
                m.migration = Some(crate::metadata::GenerationMigration {
                    from_generation: pg.generation,
                    to_generation: to_gen,
                    partition,
                    status: crate::metadata::MigrationStatus::Cutover,
                });
                pg.generation = to_gen;
            }
        }
    }

    pub fn interrupt_snapshot_install(&mut self, node: u32) {
        if let Some(n) = self.nodes.get_mut(&node) {
            n.snapshot_install_interrupted = true;
        }
    }

    /// Resume from locally committed log entries. The harness has no
    /// checkpoint transport and must not substitute a leader's digest.
    pub fn resume_snapshot_install(&mut self, node: u32) {
        if let Some(n) = self.nodes.get_mut(&node) {
            n.snapshot_install_interrupted = false;
            n.apply_or_fence();
        }
    }

    pub fn state_fingerprint(&self) -> String {
        let mut hasher = Sha256::new();
        for id in [1u32, 2, 3] {
            if let Some(n) = self.nodes.get(&id) {
                hasher.update(n.partition.state_digest().as_bytes());
                if let Some(d) = n.raft.committed_digest_chain().last() {
                    hasher.update(d.as_bytes());
                }
            }
        }
        hex::encode(hasher.finalize())
    }
}
