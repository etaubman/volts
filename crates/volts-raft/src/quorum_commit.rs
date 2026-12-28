use crate::types::Term;

/// Index at which a strict majority of voters have confirmed replication.
/// `match_indices` must list one confirmed index per active voter (zeros count).
pub fn majority_replicated_index(match_indices: &[u64], voter_count: usize) -> Option<u64> {
    if voter_count == 0 {
        return None;
    }
    let mut sorted = match_indices.to_vec();
    sorted.sort_unstable_by(|a, b| b.cmp(a));
    sorted.get(voter_count / 2).copied()
}

/// A majority count may advance `commit_index` only for entries in `current_term`.
pub fn commit_index_if_current_term(
    majority_idx: u64,
    commit_index: u64,
    current_term: Term,
    term_at: impl Fn(u64) -> Option<Term>,
) -> Option<u64> {
    if majority_idx > commit_index && term_at(majority_idx) == Some(current_term) {
        Some(majority_idx)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn majority_uses_nth_highest_match() {
        assert_eq!(majority_replicated_index(&[1, 2, 3, 0], 4), Some(1));
        assert_eq!(majority_replicated_index(&[1, 1, 2], 3), Some(1));
    }

    #[test]
    fn commit_requires_current_term_entry() {
        let term_at = |idx| if idx == 2 { Some(1) } else { Some(0) };
        assert_eq!(commit_index_if_current_term(2, 1, 1, term_at), Some(2));
        assert_eq!(commit_index_if_current_term(2, 1, 2, term_at), None);
    }
}
