#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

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

#[cfg(unix)]
#[test]
fn metadata_persist_failure_leaves_joint_state_unchanged() {
    let mut sim = ClusterSim::new_three_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 4]).unwrap();
    let dir = sim
        .nodes
        .get(&1)
        .unwrap()
        .partition_dir
        .path()
        .to_path_buf();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    let err = sim.complete_membership_joint(vec![1, 2, 4]).unwrap_err();
    assert!(
        err.to_string().contains("Permission denied") || err.to_string().contains("permission")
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
