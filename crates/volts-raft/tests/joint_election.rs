//! Elections during a joint configuration require a majority of each voter set.
use volts_raft::{NodeAction, RaftNode, RaftRole, RequestVoteResponse};

fn candidate(old: &[u32], new: &[u32]) -> RaftNode {
    let mut voters = old.to_vec();
    voters.extend_from_slice(new);
    voters.sort_unstable();
    voters.dedup();
    let mut node = RaftNode::new(1, voters);
    node.set_joint_commit_quorum(old.to_vec(), new.to_vec());
    assert!(node.start_election());
    node
}

fn grant(node: &mut RaftNode, voter_id: u32) -> Option<NodeAction> {
    node.handle_request_vote_response_from(
        voter_id,
        RequestVoteResponse {
            voter_id,
            term: node.current_term,
            vote_granted: true,
        },
    )
}

fn unchanged(node: &RaftNode) {
    assert_eq!(node.role, RaftRole::Candidate);
    assert_eq!(node.leader_id, None);
    assert_eq!(node.leader_epoch, 0);
    assert_eq!(node.log.last_index(), 0);
    assert_eq!(node.commit_index, 0);
}

#[test]
fn one_sided_majority_never_appends_a_noop() {
    for (one, two, other) in [(2, 3, 4), (4, 5, 2)] {
        let mut n = candidate(&[1, 2, 3], &[1, 4, 5]);
        for id in [one, two, one, two, 1] {
            assert_eq!(grant(&mut n, id), None);
            unchanged(&n);
        }
        assert_eq!(grant(&mut n, other), Some(NodeAction::BroadcastAppend));
        assert_eq!(grant(&mut n, other), None);
        assert_eq!(
            (n.role, n.leader_epoch, n.log.last_index()),
            (RaftRole::Leader, 1, 1)
        );
    }
}

#[test]
fn overlapping_majorities_need_no_extra_union_vote() {
    let mut n = candidate(&[1, 2, 3], &[1, 2, 4]);
    assert_eq!(grant(&mut n, 2), Some(NodeAction::BroadcastAppend));
    assert_eq!(n.log.last_index(), 1);
}

#[test]
fn joint_driver_cannot_force_an_unearned_transition() {
    let mut n = candidate(&[1, 2, 3], &[1, 4, 5]);
    n.become_leader();
    unchanged(&n);
}

#[test]
fn stale_mismatched_rejected_and_unknown_grants_are_inert() {
    let mut n = candidate(&[1, 2, 3], &[1, 4, 5]);
    assert!(n.start_election());
    let term = n.current_term;
    for (from, id, t, granted) in [
        (4, 4, term - 1, true),
        (2, 4, term, true),
        (4, 4, term, false),
        (99, 99, term + 1, true),
    ] {
        assert_eq!(
            n.handle_request_vote_response_from(
                from,
                RequestVoteResponse {
                    voter_id: id,
                    term: t,
                    vote_granted: granted
                }
            ),
            None
        );
        unchanged(&n);
        assert_eq!(n.current_term, term);
    }
    assert_eq!(grant(&mut n, 2), None);
    unchanged(&n);
    assert_eq!(grant(&mut n, 4), Some(NodeAction::BroadcastAppend));
}

#[test]
fn every_grant_subset_obeys_the_two_majorities() {
    // Enumerate all pairs of non-empty configurations on five voters,
    // and every possible set of peer grants. Node one votes for itself.
    for old in 1_u32..32 {
        for new in 1_u32..32 {
            let union = old | new;
            if union & 1 == 0 || union == 1 {
                continue;
            }
            let list = |bits: u32| {
                (1..=5)
                    .filter(|id| bits & (1 << (id - 1)) != 0)
                    .collect::<Vec<u32>>()
            };
            for grants in (1_u32..32).step_by(2) {
                if grants & !union != 0 {
                    continue;
                }
                let mut n = candidate(&list(old), &list(new));
                let mut promoted = 0;
                for id in list(grants & !1) {
                    if grant(&mut n, id).is_some() {
                        promoted += 1;
                    }
                }
                let majority = |set: u32| (grants & set).count_ones() > set.count_ones() / 2;
                let elected = majority(old) && majority(new);
                assert_eq!(
                    n.role == RaftRole::Leader,
                    elected,
                    "old={old:b} new={new:b} grants={grants:b}"
                );
                assert_eq!(promoted, u64::from(elected));
                assert_eq!((n.leader_epoch, n.log.last_index()), (promoted, promoted));
            }
        }
    }
}

#[test]
fn duplicate_members_never_add_vote_weight() {
    let mut n = candidate(&[1, 2, 3], &[1, 1, 1, 4, 5]);
    assert_eq!(grant(&mut n, 2), None);
    assert_eq!(grant(&mut n, 3), None);
    unchanged(&n);
    assert_eq!(grant(&mut n, 4), Some(NodeAction::BroadcastAppend));
}
