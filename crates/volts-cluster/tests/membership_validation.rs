use volts_cluster::persist::CLUSTER_METADATA_FILE;
use volts_cluster::{ClusterMetadata, ClusterSim};

#[test]
fn complete_outside_joint_phase_is_rejected() {
    let mut sim = ClusterSim::new_three_node(1).unwrap();
    let err = sim.complete_membership_joint(vec![1, 2, 3]).unwrap_err();
    assert!(err.to_string().contains("joint"));
}

#[test]
fn complete_with_mismatched_voters_is_rejected() {
    let mut sim = ClusterSim::new_three_node(2).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 3]).unwrap();
    let err = sim.complete_membership_joint(vec![1, 3]).unwrap_err();
    assert!(err.to_string().contains("transition_target"));
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert!(meta.joint_voters.is_some());
}

#[test]
fn complete_empty_voter_set_is_rejected() {
    let mut sim = ClusterSim::new_three_node(3).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 3]).unwrap();
    let err = sim.complete_membership_joint(vec![]).unwrap_err();
    assert!(err.to_string().contains("empty"));
}

#[test]
fn begin_empty_target_is_rejected() {
    let mut sim = ClusterSim::new_three_node(4).unwrap();
    let err = sim.begin_membership_joint_to(vec![]).unwrap_err();
    assert!(err.to_string().contains("empty"));
}

#[test]
fn metadata_persist_failure_leaves_joint_state_unchanged() {
    let mut sim = ClusterSim::new_three_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 4]).unwrap();
    let meta_path = sim
        .nodes
        .get(&1)
        .unwrap()
        .partition_dir
        .path()
        .join(CLUSTER_METADATA_FILE);
    // Root (common in CI) ignores read-only directory permissions. A file path that is a
    // directory makes the atomic rename fail with EISDIR on every Unix UID.
    if meta_path.is_file() {
        std::fs::remove_file(&meta_path).unwrap();
    }
    std::fs::create_dir(&meta_path).unwrap();
    std::fs::write(meta_path.join("blocker"), b"x").unwrap();
    let err = sim.complete_membership_joint(vec![1, 2, 4]).unwrap_err();
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("is a directory") || msg.contains("eisdir"),
        "expected EISDIR-style persist failure, got: {err}"
    );
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert!(meta.joint_voters.is_some());
    assert_eq!(
        meta.transition_target.as_deref(),
        Some([1, 2, 4].as_slice())
    );
}
