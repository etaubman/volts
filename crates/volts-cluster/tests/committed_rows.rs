//! A Raft proposal must never mutate a durable partition without a quorum.
use volts_cluster::ClusterSim;
use volts_model::OrderRow;
use volts_raft::ClientRedirect;
use volts_storage::partition::DurablePartition;

fn elected() -> (ClusterSim, u32) {
    let mut sim = ClusterSim::new_three_node(7).unwrap();
    tick(&mut sim, 50);
    let id = sim.leader_id().unwrap();
    (sim, id)
}

fn tick(sim: &mut ClusterSim, n: usize) {
    for _ in 0..n {
        sim.tick_cluster();
    }
}

fn row(key: &str) -> OrderRow {
    OrderRow {
        key: key.into(),
        ..OrderRow::default()
    }
}

fn separate_read(sim: &ClusterSim, id: u32) -> (u64, String) {
    let node = &sim.nodes[&id];
    let copy =
        DurablePartition::open(node.partition_dir.path(), node.partition.generation).unwrap();
    (copy.store.committed_offset(), copy.state_digest())
}

fn converged(sim: &ClusterSim, count: u64) {
    let digest = sim.nodes[&1].partition.state_digest();
    for id in 1..=3 {
        let node = &sim.nodes[&id];
        assert_eq!(node.partition.store.committed_offset(), count);
        assert_eq!(node.partition.state_digest(), digest);
        assert_eq!(separate_read(sim, id), (count, digest.clone()));
    }
    assert_eq!(sim.majority_committed_digest().as_ref(), Some(&digest));
}

#[test]
fn isolated_leader_cannot_leak_to_disk_and_retries_apply_once() {
    let (mut sim, id) = elected();
    let peers: Vec<_> = (1..=3).filter(|n| *n != id).collect();
    sim.isolate_minority(&peers, id);
    let before = sim.nodes[&id].raft.log.last_index();
    let first = separate_read(&sim, id);
    for _ in 0..2 {
        let resp = sim
            .client_write_on_leader(row("pending"), "orders", 1)
            .unwrap();
        assert!(matches!(resp, Some(ClientRedirect::NotLeader { .. })));
        assert_eq!(sim.nodes[&id].raft.log.last_index(), before + 1);
        assert_eq!(separate_read(&sim, id), first);
        assert_eq!(sim.nodes[&id].partition.store.committed_offset(), 0);
    }
    assert!(sim
        .client_write_on_leader(row("changed"), "orders", 1)
        .is_err());
    sim.clear_partitions();
    tick(&mut sim, 30);
    converged(&sim, 1);
    let retry = sim
        .client_write_on_leader(row("pending"), "orders", 1)
        .unwrap();
    assert!(matches!(retry,Some(ClientRedirect::Ok{log_index,..}) if log_index==before+1));
    assert!(sim
        .client_write_on_leader(row("changed"), "orders", 1)
        .is_err());
    tick(&mut sim, 10);
    converged(&sim, 1);
}

#[test]
fn disk_pressure_rejection_has_no_local_effect() {
    let (mut sim, id) = elected();
    let first = separate_read(&sim, id);
    let before = sim.nodes[&id].raft.log.last_index();
    sim.set_disk_pressure(id, true);
    let resp = sim
        .client_write_on_leader(row("refused"), "orders", 1)
        .unwrap();
    assert!(!matches!(resp, Some(ClientRedirect::Ok { .. })));
    assert_eq!(sim.nodes[&id].raft.log.last_index(), before);
    assert_eq!(separate_read(&sim, id), first);
    sim.set_disk_pressure(id, false);
    sim.client_write_on_leader(row("accepted"), "orders", 1)
        .unwrap();
    tick(&mut sim, 15);
    converged(&sim, 1);
}

#[test]
fn superseded_suffix_leaves_no_ghost_row() {
    let (mut sim, id) = elected();
    let peers: Vec<_> = (1..=3).filter(|n| *n != id).collect();
    sim.isolate_minority(&peers, id);
    sim.client_write_on_leader(row("ghost"), "orders", 1)
        .unwrap();
    sim.kill_leader();
    tick(&mut sim, 60);
    assert_ne!(sim.leader_id().unwrap(), id);
    sim.client_write_on_leader(row("winner"), "orders", 1)
        .unwrap();
    tick(&mut sim, 10);
    sim.clear_partitions();
    sim.restart_node(id);
    tick(&mut sim, 60);
    converged(&sim, 1);
    let mut clean = ClusterSim::new_three_node(7).unwrap();
    tick(&mut clean, 50);
    clean
        .client_write_on_leader(row("winner"), "orders", 1)
        .unwrap();
    tick(&mut clean, 20);
    assert_eq!(
        sim.nodes[&id].partition.state_digest(),
        clean.nodes[&id].partition.state_digest()
    );
}

#[test]
fn committed_retry_after_election_preserves_original_term_index_and_row() {
    let (mut sim, id) = elected();
    sim.client_write_on_leader(row("stable"), "orders", 1)
        .unwrap();
    tick(&mut sim, 20);
    let log_index = sim.nodes[&id].raft.commit_index;
    let term = sim.nodes[&id].raft.log.term_at(log_index).unwrap();
    sim.kill_leader();
    tick(&mut sim, 60);
    assert_ne!(sim.leader_id().unwrap(), id);
    let retry = sim
        .client_write_on_leader(row("stable"), "orders", 1)
        .unwrap();
    assert!(
        matches!(retry,Some(ClientRedirect::Ok{log_index:i,term:t}) if (i,t)==(log_index,term))
    );
    sim.restart_node(id);
    tick(&mut sim, 40);
    converged(&sim, 1);
}
#[test]
fn interrupted_application_catches_up_from_its_own_log() {
    let (mut sim, leader) = elected();
    let id = (1..=3).find(|id| *id != leader).unwrap();
    sim.interrupt_snapshot_install(id);
    let before = sim.nodes[&id].partition_applied;
    for seq in 1..=5 {
        sim.client_write_on_leader(row(&format!("k{seq}")), "orders", seq)
            .unwrap();
    }
    tick(&mut sim, 15);
    assert_eq!(sim.nodes[&id].partition_applied, before);
    assert!(sim.nodes[&id].raft.commit_index >= before + 5);
    assert_eq!(separate_read(&sim, id).0, 0);
    sim.resume_snapshot_install(id);
    assert_eq!(
        sim.nodes[&id].partition_applied,
        sim.nodes[&id].raft.commit_index
    );
    converged(&sim, 5);
}

#[test]
fn an_unreadable_committed_entry_fences_application_at_the_last_good_index() {
    use volts_raft::Command;
    let (mut sim, leader) = elected();
    let id = (1..=3).find(|id| *id != leader).unwrap();
    sim.isolate_minority(
        &[1, 2, 3]
            .into_iter()
            .filter(|n| *n != id)
            .collect::<Vec<_>>(),
        id,
    );
    let n = sim.nodes.get_mut(&id).unwrap();
    let before = n.partition_applied;
    assert_eq!(before, n.raft.log.last_index());
    n.raft.log.append(
        n.raft.current_term,
        vec![Command::Apply {
            client_id: "bad".into(),
            idempotency_key: 1,
            payload: b"{".to_vec(),
        }],
    );
    n.raft.commit_index = before + 1;
    tick(&mut sim, 1);
    assert_eq!(sim.nodes[&id].partition_applied, before);
    assert!(sim.nodes[&id].application_error.is_some());
    sim.restart_node(id);
    assert!(sim.nodes[&id].raft.crashed);
    assert_eq!(separate_read(&sim, id).0, 0);
}
