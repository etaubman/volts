use volts_raft::{
    AppendEntriesResponse, ClientRedirect, ClientWrite, Command, NodeAction, RaftLog, RaftNode,
    RaftRole, RequestVote, RequestVoteResponse,
};

fn leader(voters: Vec<u32>) -> RaftNode {
    let mut node = RaftNode::new(1, voters);
    node.start_election();
    node.become_leader();
    node
}

fn ack(term: u64, match_index: u64) -> AppendEntriesResponse {
    AppendEntriesResponse {
        term,
        match_index,
        success: true,
    }
}

fn request(term: u64, epoch: u64) -> ClientWrite {
    ClientWrite {
        client_id: "client".into(),
        idempotency_key: 7,
        observed_term: term,
        observed_leader_epoch: epoch,
        payload: br#"{"digest":"first"}"#.to_vec(),
    }
}

#[test]
fn joint_commit_requires_majorities_on_both_voter_sets() {
    let mut node = leader(vec![1, 2, 3, 4, 5]);
    node.set_joint_commit_quorum(vec![1, 2, 3], vec![1, 4, 5]);
    node.handle_append_response(4, ack(1, 1));
    node.handle_append_response(5, ack(1, 1));
    assert_eq!(
        node.commit_index, 0,
        "C_new majority alone must not commit during joint configuration"
    );
    node.handle_append_response(2, ack(1, 1));
    node.handle_append_response(3, ack(1, 1));
    assert_eq!(node.commit_index, 1);
}

#[test]
fn only_current_voters_in_this_term_can_complete_a_strict_majority() {
    let mut node = leader(vec![1, 2, 3, 4]);
    node.handle_append_response(2, ack(1, 1));
    assert_eq!(node.commit_index, 0, "half of four is not a quorum");
    node.handle_append_response(3, ack(0, 1));
    node.handle_append_response(99, ack(1, 1));
    assert_eq!(node.commit_index, 0);
    node.handle_append_response(3, ack(1, 1));
    assert_eq!(node.commit_index, 1);
    node.handle_append_response(4, ack(2, 1));
    assert_eq!(node.role, RaftRole::Follower);
    assert_eq!(node.current_term, 2);
}

#[test]
fn delayed_ack_from_an_earlier_term_cannot_commit_a_new_leaders_write() {
    let mut node = leader(vec![1, 2, 3]);
    node.handle_append_response(2, ack(0, 1));
    assert_eq!(node.commit_index, 0);
    assert_eq!(node.build_append(2).prev_log_index, 0);
}

#[test]
fn retries_wait_for_commit_then_return_the_original_index_once() {
    let mut node = leader(vec![1, 2, 3]);
    let mut follower = RaftNode::new(2, node.voters().to_vec());
    let req = request(1, 1);
    for _ in 0..2 {
        assert!(matches!(
            node.client_write(req.clone()),
            ClientRedirect::NotLeader { .. }
        ));
        assert_eq!(node.log.last_index(), 2);
        assert!(node.committed_digest_chain().is_empty());
    }
    let response = follower.handle_append_entries(node.build_append(2));
    node.handle_append_response(2, response);
    assert_eq!(
        node.client_write(req),
        ClientRedirect::Ok {
            log_index: 2,
            term: 1
        }
    );
    assert_eq!(node.committed_digest_chain(), ["first"]);
    for _ in 0..2 {
        assert!(follower.handle_append_entries(node.build_append(2)).success);
    }
    assert_eq!(follower.committed_digest_chain(), ["first"]);
    assert_eq!(follower.last_applied, 2);
}

#[test]
fn stale_and_future_observations_do_not_consume_a_write_key() {
    let mut node = leader(vec![1]);
    for (term, epoch) in [(0, 1), (2, 1), (1, 0), (1, 2)] {
        assert_eq!(
            node.client_write(request(term, epoch)),
            ClientRedirect::StaleEpoch {
                current_term: 1,
                current_leader_epoch: 1
            }
        );
    }
    assert_eq!(node.log.last_index(), 1);
    assert_eq!(
        node.client_write(request(1, 1)),
        ClientRedirect::Ok {
            log_index: 2,
            term: 1
        }
    );
    node.crashed = true;
    assert!(matches!(
        node.client_write(request(1, 1)),
        ClientRedirect::NotLeader { .. }
    ));
}

#[test]
fn voting_checks_log_freshness_and_resets_only_for_new_terms() {
    let mut node = RaftNode::new(2, vec![1, 2, 3]);
    node.log.append(2, vec![Command::Noop; 2]);
    let mut vote = |candidate_id, term, last_log_term, last_log_index| {
        node.handle_request_vote(RequestVote {
            candidate_id,
            term,
            last_log_term,
            last_log_index,
        })
        .vote_granted
    };
    assert!(!vote(1, 3, 1, 100));
    assert!(!vote(1, 3, 2, 1));
    assert!(vote(1, 3, 2, 2));
    assert!(vote(1, 3, 2, 2));
    assert!(!vote(3, 3, 3, 3));
    assert!(vote(3, 4, 3, 1));
    let _ = node.take_pending_actions();
    node.paused = true;
    for _ in 0..5 {
        assert!(node.tick().is_empty());
    }
    node.paused = false;
    for _ in 0..4 {
        assert!(node.tick().is_empty());
    }
    let actions = node.tick();
    assert!(actions.contains(&NodeAction::BroadcastRequestVote));
    assert!(actions.contains(&NodeAction::Persist));
    assert_eq!(node.role, RaftRole::Candidate);
    for (term, vote_granted) in [(4, true), (5, false), (6, true)] {
        assert!(node
            .handle_request_vote_response(RequestVoteResponse {
                term,
                vote_granted,
                voter_id: 3,
            })
            .is_none());
    }
    assert_eq!(node.role, RaftRole::Follower);
    assert_eq!(node.voted_for, None);
    assert_eq!(node.current_term, 6);
}

#[test]
fn snapshots_retain_absolute_indices_across_append_read_and_truncate() {
    let mut log = RaftLog::default();
    log.append(2, vec![Command::Noop; 2]);
    log.install_snapshot_truncate(40, 5);
    assert_eq!(log.last_index(), 40);
    assert_eq!(log.term_at(39), None);
    assert_eq!(log.term_at(40), Some(5));
    let added = log.append(6, vec![Command::Noop; 2]);
    assert_eq!(added[0].index, 41);
    assert_eq!(log.entries_from(41), added);
    let mut seen = vec![];
    log.committed_apply(41, |entry| seen.push(entry.index));
    assert_eq!(seen, [40, 41]);
    log.truncate_suffix(42);
    assert_eq!(log.last_index(), 41);
    assert_eq!(log.entries_from(0).len(), 2);
    log.truncate_suffix(0);
    assert_eq!(log.last_index(), 0);
    log.install_snapshot_truncate(0, 0);
    assert!(log.entries_from(0).is_empty());
}

#[test]
fn a_delayed_heartbeat_cannot_discard_a_committed_suffix_or_regress_progress() {
    let mut primary = leader(vec![1, 2, 3]);
    let mut follower = RaftNode::new(2, primary.voters().to_vec());
    let first = follower.handle_append_entries(primary.build_append(2));
    primary.handle_append_response(2, first);
    let heartbeat = primary.build_append(2);
    primary.client_write(request(1, 1));
    let update = follower.handle_append_entries(primary.build_append(2));
    primary.handle_append_response(2, update);
    follower.handle_append_entries(primary.build_append(2));
    let stale = follower.handle_append_entries(heartbeat);
    assert!(stale.success);
    assert_eq!(stale.match_index, 1);
    assert_eq!(follower.log.last_index(), 2);
    assert_eq!(follower.commit_index, 2);
    assert_eq!(follower.committed_digest_chain(), ["first"]);
    primary.handle_append_response(2, stale);
    assert_eq!(primary.build_append(2).prev_log_index, 2);

    // Even a conflicting higher-term request cannot replace committed data.
    let mut conflict = primary.build_append(3);
    conflict.term = 2;
    conflict.entries[1].term = 2;
    assert!(!follower.handle_append_entries(conflict).success);
    assert_eq!(follower.log.term_at(2), Some(1));
}

#[test]
fn overwriting_an_uncommitted_proposal_releases_its_idempotency_key() {
    let mut node = leader(vec![1, 2, 3]);
    node.client_write(request(1, 1));
    let mut replacement = node.build_append(2);
    replacement.term = 2;
    replacement.leader_id = 2;
    replacement.entries[1].term = 2;
    replacement.entries[1].command = Command::Apply {
        payload: br#"{"digest":"replacement"}"#.to_vec(),
        client_id: String::new(),
        idempotency_key: 0,
    };
    replacement.leader_commit = 2;
    assert!(node.handle_append_entries(replacement).success);
    assert_eq!(node.committed_digest_chain(), ["replacement"]);

    node.start_election();
    node.become_leader();
    let retry = request(node.current_term, node.leader_epoch);
    assert!(matches!(
        node.client_write(retry.clone()),
        ClientRedirect::NotLeader { .. }
    ));
    assert_eq!(node.log.last_index(), 4);
    node.handle_append_response(3, ack(node.current_term, 4));
    assert!(matches!(
        node.client_write(retry),
        ClientRedirect::Ok { log_index: 4, .. }
    ));
    assert_eq!(node.committed_digest_chain(), ["replacement", "first"]);
}

#[test]
fn a_new_voter_installs_the_compacted_prefix_before_the_retained_suffix() {
    let mut primary = leader(vec![1]);
    primary.client_write(request(1, 1));
    primary.log.install_snapshot_truncate(2, 1);
    let mut next = request(1, 1);
    next.idempotency_key = 8;
    next.payload = br#"{"digest":"tail"}"#.to_vec();
    primary.client_write(next);
    primary.set_voters(vec![1, 2]);
    let mut follower = RaftNode::new(2, vec![1, 2]);
    let append = primary.build_append(2);
    assert_eq!(append.prev_log_index, 2);
    assert_eq!(append.snapshot_digest.as_deref(), Some("first"));

    let mut gap = append.clone();
    gap.entries[0].index += 1;
    assert!(!follower.handle_append_entries(gap).success);
    assert_eq!(follower.log.last_index(), 0);
    let mut missing = append.clone();
    missing.snapshot_digest = None;
    assert!(!follower.handle_append_entries(missing).success);
    for _ in 0..2 {
        let response = follower.handle_append_entries(append.clone());
        assert!(response.success);
        assert_eq!(response.match_index, 3);
        assert_eq!(follower.log.term_at(1), None);
        assert_eq!(follower.log.term_at(2), Some(1));
        assert_eq!(follower.last_applied, 3);
        assert_eq!(follower.committed_digest_chain(), ["first", "tail"]);
    }
}
