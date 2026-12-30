use volts_cluster::ClusterSim;
use volts_model::OrderRow;
use volts_raft::RaftRole;

#[test]
fn joint_configuration_blocks_commit_without_majorities_on_both_sets() {
    let mut sim = ClusterSim::new_three_node(7).unwrap();
    for _ in 0..120 {
        sim.tick_cluster();
        if let Some(id) = sim.leader_id() {
            if sim.nodes.get(&id).unwrap().raft.current_term >= 1 {
                break;
            }
        }
    }
    sim.ensure_node(4).unwrap();
    sim.ensure_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 4, 5]).unwrap();
    assert_joint_commit_stalls_with_one_c_old_voter_caught_up(&mut sim);
}

fn assert_joint_commit_stalls_with_one_c_old_voter_caught_up(sim: &mut ClusterSim) {
    for _ in 0..200 {
        sim.tick_cluster();
        if sim.leader_id().is_some() {
            break;
        }
    }
    let leader = sim.leader_id().expect("leader in joint configuration");
    for id in [1u32, 2, 3] {
        if id != leader {
            sim.pause_node(id, true);
        }
    }
    let ci_before = sim.nodes.get(&leader).unwrap().raft.commit_index;
    for seq in 1u64..=5 {
        let _ = sim
            .client_write_on_leader(
                OrderRow {
                    key: format!("joint-{seq}"),
                    region: "EMEA".into(),
                    status: "WORKING".into(),
                    filled: Some(seq as i64),
                },
                "joint-client",
                seq,
            )
            .unwrap();
        for _ in 0..3 {
            sim.tick_cluster();
        }
    }
    let leader_ci = sim.nodes.get(&leader).unwrap().raft.commit_index;
    let n4_ci = sim.nodes.get(&4).unwrap().raft.commit_index;
    let n5_ci = sim.nodes.get(&5).unwrap().raft.commit_index;
    assert_eq!(
        (leader_ci, n4_ci, n5_ci),
        (ci_before, ci_before, ci_before),
        "commit must not advance with only one C_old voter caught up"
    );
    let second_old = [1u32, 2, 3]
        .into_iter()
        .find(|id| *id != leader)
        .expect("another C_old voter");
    sim.pause_node(second_old, false);
    for _ in 0..200 {
        sim.tick_cluster();
        let l = sim.nodes.get(&leader).unwrap().raft.commit_index;
        let follower = sim.nodes.get(&second_old).unwrap().raft.commit_index;
        if follower > ci_before && l > ci_before {
            break;
        }
    }
    assert!(
        sim.nodes.get(&leader).unwrap().raft.commit_index > ci_before,
        "commit should advance after a second C_old voter catches up"
    );
}

#[test]
fn joint_dual_quorum_commit_survives_full_cluster_restart_from_disk() {
    let mut sim = ClusterSim::new_three_node(7).unwrap();
    for _ in 0..120 {
        sim.tick_cluster();
        if let Some(id) = sim.leader_id() {
            if sim.nodes.get(&id).unwrap().raft.current_term >= 1 {
                break;
            }
        }
    }
    sim.ensure_node(4).unwrap();
    sim.ensure_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 4, 5]).unwrap();
    for _ in 0..80 {
        sim.tick_cluster();
    }
    sim.restart_cluster_from_disk().unwrap();
    assert_eq!(sim.effective_voters(), vec![1, 2, 3, 4, 5]);
    assert_joint_commit_stalls_with_one_c_old_voter_caught_up(&mut sim);
}

#[test]
fn union_majority_without_dual_stays_candidate_in_joint_phase() {
    let mut sim = ClusterSim::new_three_node(11).unwrap();
    sim.ensure_node(4).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 4]).unwrap();
    for _ in 0..100 {
        sim.tick_cluster();
    }
    for node in sim.nodes.values() {
        if node.raft.role != RaftRole::Leader {
            continue;
        }
        if !sim.dual_quorum_met(node.raft.id, node.raft.current_term) {
            panic!("leader elected without dual majorities in joint phase");
        }
    }
    for node in sim.nodes.values() {
        if node.raft.role == RaftRole::Candidate {
            let term = node.raft.current_term;
            let grants = sim
                .votes_this_term
                .get(&(node.raft.id, term))
                .map(|g| g.len())
                .unwrap_or(1);
            let union = sim.effective_voters().len();
            if grants * 2 > union && !sim.dual_quorum_met(node.raft.id, term) {
                return;
            }
        }
    }
}

#[test]
fn isolated_new_voters_cannot_advance_epoch_or_log() {
    let mut sim = ClusterSim::new_three_node(41).unwrap();
    sim.ensure_node(4).unwrap();
    sim.ensure_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 4, 5]).unwrap();
    for id in [4, 5] {
        sim.pause_node(id, true);
        sim.nodes.get_mut(&id).unwrap().raft.paused = true;
    }
    let mut witnessed = false;
    for _ in 0..40 {
        sim.tick_cluster();
        for node in sim.nodes.values() {
            let n = &node.raft;
            if let Some(grants) = sim.votes_this_term.get(&(n.id, n.current_term)) {
                if grants.len() >= 3 {
                    witnessed = true;
                    assert!(!sim.dual_quorum_met(n.id, n.current_term));
                }
            }
            assert_ne!(n.role, RaftRole::Leader);
            assert_eq!((n.leader_epoch, n.log.last_index()), (0, 0));
        }
    }
    assert!(
        witnessed,
        "the schedule must actually reach a union majority"
    );
    for id in [4, 5] {
        sim.pause_node(id, false);
        sim.nodes.get_mut(&id).unwrap().raft.paused = false;
    }
    for _ in 0..100 {
        sim.tick_cluster();
        if let Some(leader) = sim.leader_id() {
            let n = &sim.nodes[&leader].raft;
            assert!(sim.dual_quorum_met(leader, n.current_term));
            assert_eq!((n.leader_epoch, n.log.last_index()), (1, 1));
            return;
        }
    }
    panic!("no joint leader after healing");
}
