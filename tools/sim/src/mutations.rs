use volts_model::{OrderRow, StateMutation};

use crate::generator::splitmix64;

/// Deterministic state mutations for network demos and V03 (seed-driven).
pub fn generate_state_mutations(seed: u64, count: usize) -> Vec<StateMutation> {
    state_mutations(seed).take(count).collect()
}

/// Advance the seed once per event when simulating a whole sequence.
pub(crate) fn state_mutations(mut seed: u64) -> impl Iterator<Item = StateMutation> {
    std::iter::from_fn(move || {
        seed = splitmix64(seed);
        Some(mutation(seed))
    })
}

/// Return the zero-based mutation at `index`. This uses constant space
/// but advances the generator from the beginning on each call. For a
/// contiguous range, use [`generate_state_mutations`] once instead.
pub fn generate_state_mutation_at(seed: u64, index: usize) -> StateMutation {
    let mut state = seed;
    for _ in 0..=index {
        state = splitmix64(state);
    }
    mutation(state)
}

fn mutation(state: u64) -> StateMutation {
    let regions = ["EMEA", "AMER", "APAC"];
    let statuses = ["WORKING", "FILLED", "CANCELLED"];
    let key = format!("K{}", state % 10_000);
    let region = regions[(state % 3) as usize].to_string();
    let status = statuses[((state >> 8) % 3) as usize].to_string();
    let filled = ((state >> 16) % 100) as i64;
    let delete = state % 17 == 0;
    if delete {
        StateMutation::Delete { key }
    } else {
        StateMutation::Replace(OrderRow {
            key,
            region,
            status,
            filled: Some(filled),
        })
    }
}
