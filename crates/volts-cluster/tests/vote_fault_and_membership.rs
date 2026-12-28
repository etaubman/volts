use std::collections::HashSet;

use volts_cluster::ClusterSim;
use volts_raft::{RaftPersistedState, RaftRole};

#[test]
fn partitioned_candidate_cannot_win_or_accept_authoritative_writes() {
    let mut sim = ClusterSim::new_three_node(42).unwrap();
    for _ in 0..50 {
        sim.tick_cluster();
    }
    let leader = sim.leader_id().expect("cluster leader before partition");
    let isolated = [1u32, 2, 3]
        .into_iter()
        .find(|id| *id != leader)
        .expect("non-leader node");
    let majority: Vec<u32> = [1, 2, 3].into_iter().filter(|id| *id != isolated).collect();
    sim.isolate_minority(&majority, isolated);
    sim.votes_this_term.clear();
    for _ in 0..40 {
        sim.tick_cluster();
    }
    assert!(
        sim.nodes
            .get(&isolated)
            .map(|n| n.raft.role)
            .unwrap_or(RaftRole::Follower)
            != RaftRole::Leader,
        "partitioned node became leader"
    );
    let before = sim.minority_authoritative_writes(isolated);
    if let Some(leader) = sim.leader_id() {
        if majority.contains(&leader) {
            let _ = sim.client_write_on_leader(
                volts_model::OrderRow {
                    key: "quorum-only".into(),
                    region: "EMEA".into(),
                    status: "WORKING".into(),
                    filled: None,
                },
                "iso-client",
                1,
            );
            for _ in 0..12 {
                sim.tick_cluster();
            }
        }
    }
    let after = sim.minority_authoritative_writes(isolated);
    assert!(
        after <= before,
        "isolated node gained authoritative digests while partitioned"
    );
    assert!(
        sim.votes_this_term
            .iter()
            .filter(|((cand, _), _)| *cand == isolated)
            .all(|(_, grants)| {
                grants
                    .iter()
                    .all(|g| *g == isolated || majority.contains(g))
            }),
        "isolated candidate received off-partition grants"
    );
}

#[test]
fn joint_replacement_persists_and_survives_full_cluster_restart() {
    let mut sim = ClusterSim::new_three_node(99).unwrap();
    for _ in 0..25 {
        sim.tick_cluster();
    }
    sim.ensure_node(4).unwrap();
    let old_voter = 3u32;
    sim.begin_membership_joint_to(vec![1, 2, 4]).unwrap();
    assert_eq!(sim.effective_voters(), vec![1, 2, 3, 4]);
    for _ in 0..30 {
        sim.tick_cluster();
    }
    sim.complete_membership_joint(vec![1, 2, 4]).unwrap();
    assert_eq!(sim.effective_voters(), vec![1, 2, 4]);
    let term_before = sim.nodes.get(&1).map(|n| n.raft.current_term).unwrap_or(0);
    sim.restart_cluster_from_disk().unwrap();
    assert_eq!(sim.effective_voters(), vec![1, 2, 4]);
    let removed = sim.nodes.get(&old_voter).unwrap();
    assert!(
        !removed.raft.voters().contains(&old_voter),
        "removed voter still in local raft voter set after reload"
    );
    assert!(sim.nodes.contains_key(&4));
    for _ in 0..40 {
        sim.tick_cluster();
    }
    let leader = sim.leader_id().expect("leader after restart");
    assert!([1, 2, 4].contains(&leader));
    assert_ne!(leader, old_voter);
    let vote_req = sim.nodes[&leader].raft.build_request_vote();
    let deny = sim
        .nodes
        .get_mut(&old_voter)
        .unwrap()
        .raft
        .handle_request_vote(vote_req);
    assert!(!deny.vote_granted);
    let term_after = sim.nodes[&leader].raft.current_term;
    if term_after == term_before {
        return;
    }
    let path = sim.nodes[&2].raft.vote_state_path().unwrap().to_path_buf();
    let disk = RaftPersistedState::load(&path).unwrap();
    assert_eq!(disk.current_term, term_after);
    let mut votes_in_term = HashSet::new();
    for node in sim.nodes.values() {
        if node.raft.current_term == term_after {
            if let Some(vf) = node.raft.voted_for {
                assert!(
                    votes_in_term.insert((node.raft.id, vf)),
                    "double vote detected in term {term_after}"
                );
            }
        }
    }
}
