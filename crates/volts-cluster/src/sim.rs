//! In-process three-node cluster driver for V23.

use std::collections::{HashMap, HashSet};

use serde_json::json;
use sha2::{Digest, Sha256};
use volts_model::{OrderRow, StateMutation};
use volts_raft::{
    AppendEntries, AppendEntriesResponse, ClientRedirect, ClientWrite, NodeAction, RaftNode,
    RaftRole, RequestVote, RequestVoteResponse,
};
use volts_storage::partition::{generation_from_str, DurablePartition};

use crate::fault::{FaultStats, LinkFaultConfig, SimNetwork};
use crate::metadata::ClusterMetadata;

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
}

/// Driver for a simulated election and replication run. Each node owns
/// a temporary storage fixture and a separate in-memory Raft log. The
/// network carries proposals containing state digests between models.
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
            let raft = RaftNode::new(*id, voters.clone());
            nodes.insert(
                *id,
                ClusterNode {
                    raft,
                    partition_dir: dir,
                    partition: part,
                    snapshot_install_interrupted: false,
                },
            );
        }
        Ok(Self {
            metadata: ClusterMetadata::fresh(voters),
            nodes,
            net: SimNetwork::new(seed),
            votes_this_term: HashMap::new(),
            replication_lag: HashMap::new(),
        })
    }

    /// Find a node that currently considers itself leader. This local
    /// role check alone establishes neither reachability nor a majority.
    pub fn leader_id(&self) -> Option<u32> {
        self.nodes
            .values()
            .find(|n| n.raft.role == RaftRole::Leader)
            .map(|n| n.raft.id)
    }

    /// Advance node timers, dispatch one network step and sample each
    /// node's uncommitted suffix length. The lag sample compares a node's
    /// own last index with its commit index.
    pub fn tick_cluster(&mut self) {
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            let actions = {
                let node = self.nodes.get_mut(&id).unwrap();
                node.raft.tick()
            };
            for act in actions {
                match act {
                    NodeAction::BroadcastAppend => self.broadcast_append(id),
                    NodeAction::BroadcastRequestVote => self.broadcast_request_vote(id),
                    NodeAction::Persist => {}
                }
            }
        }
        let deliveries = self.net.step();
        for (from, to, msg) in deliveries {
            self.dispatch(to, from, msg);
        }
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
        let term = req.term;
        for &to in self.nodes[&from].raft.voters() {
            if to != from {
                self.net.send(from, to, RaftMsg::RequestVote(req.clone()));
            }
        }
        self.handle_local_vote(from, term);
    }

    // The election shortcut asks voters directly in addition to sending
    // simulated messages. A link partition affects queued traffic, but
    // cannot suppress these synchronous calls.
    fn handle_local_vote(&mut self, candidate: u32, term: u64) {
        let cand_last_index = self.nodes.get(&candidate).unwrap().raft.log.last_index();
        let cand_last_term = self.nodes.get(&candidate).unwrap().raft.log.last_term();
        let voters = self.nodes[&candidate].raft.voters().to_vec();
        let mut granted = Vec::new();
        for &id in &voters {
            let Some(node) = self.nodes.get_mut(&id) else {
                continue;
            };
            let resp = node.raft.handle_request_vote(RequestVote {
                term,
                candidate_id: candidate,
                last_log_index: cand_last_index,
                last_log_term: cand_last_term,
            });
            if resp.vote_granted {
                granted.push(id);
            }
        }
        let key = (candidate, term);
        let entry = self.votes_this_term.entry(key).or_default();
        for g in granted {
            entry.insert(g);
        }
        entry.insert(candidate);
        if entry.len() * 2 > voters.len() {
            self.nodes.get_mut(&candidate).unwrap().raft.become_leader();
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
        let node = match self.nodes.get_mut(&to) {
            Some(n) => n,
            None => return,
        };
        match msg {
            RaftMsg::RequestVote(req) => {
                let resp = node.raft.handle_request_vote(req);
                self.net.send(to, from, RaftMsg::RequestVoteResp(resp));
            }
            RaftMsg::RequestVoteResp(resp) => {
                if !node.raft.voters().contains(&from) {
                    return;
                }
                if let Some(NodeAction::BroadcastAppend) =
                    node.raft.handle_request_vote_response(resp)
                {
                    self.broadcast_append(to);
                }
            }
            RaftMsg::Append(ae) => {
                let resp = node.raft.handle_append_entries(ae);
                self.net.send(to, from, RaftMsg::AppendResp(resp));
            }
            RaftMsg::AppendResp(resp) => {
                node.raft.handle_append_response(from, resp);
            }
        }
    }

    /// Write a row to a local partition fixture, then propose its digest
    /// through Raft. A local write can therefore precede a rejected proposal.
    ///
    /// Return `None` if no leader was found. Otherwise the returned response
    /// reflects the initial proposal, before the four network steps below.
    /// Inspect node commit positions to observe subsequent progress.
    pub fn client_write_on_leader(
        &mut self,
        row: OrderRow,
        client_id: &str,
        seq: u64,
    ) -> anyhow::Result<Option<ClientRedirect>> {
        let leader = match self.leader_id() {
            Some(l) => l,
            None => return Ok(None),
        };
        let mut part = DurablePartition::open(
            self.nodes.get(&leader).unwrap().partition_dir.path(),
            self.nodes.get(&leader).unwrap().partition.generation,
        )?;
        let off = part.store.committed_offset() + 1;
        part.durable_write(
            StateMutation::Replace(row.clone()),
            client_id,
            1,
            seq,
            off,
            off,
        )?;
        let digest = part.state_digest();
        let payload = serde_json::to_vec(&json!({
            "key": row.key,
            "digest": digest,
            "offset": off,
        }))?;
        drop(part);
        let resp = {
            let leader_node = self.nodes.get_mut(&leader).unwrap();
            leader_node.raft.client_write(ClientWrite {
                client_id: client_id.into(),
                idempotency_key: seq,
                payload,
                observed_term: leader_node.raft.current_term,
                observed_leader_epoch: leader_node.raft.leader_epoch,
            })
        };
        self.broadcast_append(leader);
        for _ in 0..4 {
            let deliveries = self.net.step();
            for (from, to, msg) in deliveries {
                self.dispatch(to, from, msg);
            }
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
        for n in self.nodes.values().filter(|n| voters.contains(&n.raft.id)) {
            if let Some(d) = n.raft.committed_digest_chain().last() {
                *counts.entry(d.clone()).or_default() += 1;
            }
        }
        counts
            .into_iter()
            .find(|(_, c)| *c * 2 > voters.len())
            .map(|(d, _)| d)
    }

    /// Count digest entries accumulated by the selected node. Compare
    /// samples before and after isolation to measure changes during a fault.
    pub fn minority_authoritative_writes(&self, minority: u32) -> usize {
        self.nodes
            .get(&minority)
            .map(|n| n.raft.committed_digest_chain().len())
            .unwrap_or(0)
    }

    pub fn set_disk_pressure(&mut self, leader: u32, on: bool) {
        if let Some(n) = self.nodes.get_mut(&leader) {
            n.raft.disk_pressure = on;
        }
    }

    /// Stage the expanded voter set in V2 metadata. The simulated nodes
    /// continue using their current voters until [`Self::complete_membership_joint`].
    pub fn begin_membership_joint(&mut self, add: u32) {
        if let ClusterMetadata::V2(ref mut m) = self.metadata {
            let mut joint = m.voters.clone();
            if !joint.contains(&add) {
                joint.push(add);
            }
            m.joint_voters = Some(joint);
            m.cluster_epoch += 1;
        }
    }

    pub fn complete_membership_joint(&mut self, new_voters: Vec<u32>) {
        if let ClusterMetadata::V2(ref mut m) = self.metadata {
            m.voters = new_voters;
            m.joint_voters = None;
            for n in self.nodes.values_mut() {
                n.raft.set_voters(m.voters.clone());
            }
        }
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

    /// Clear the simulated interruption and copy the leader's latest digest
    /// when available. Actual checkpoint transfer is outside this model.
    pub fn resume_snapshot_install(&mut self, node: u32) {
        let leader_digest = self.leader_id().and_then(|leader| {
            self.nodes
                .get(&leader)
                .and_then(|l| l.raft.committed_digest_chain().last().cloned())
        });
        if let Some(n) = self.nodes.get_mut(&node) {
            n.snapshot_install_interrupted = false;
            if let Some(d) = leader_digest {
                n.raft.push_applied_digest(d);
            }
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
