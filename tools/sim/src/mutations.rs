use volts_model::{OrderRow, StateMutation};

use crate::generator::splitmix64;

/// Deterministic state mutations for network demos and V03 (seed-driven).
pub fn generate_state_mutations(seed: u64, count: usize) -> Vec<(u64, StateMutation)> {
    let regions = ["EMEA", "AMER", "APAC"];
    let statuses = ["WORKING", "FILLED", "CANCELLED"];
    let mut state = seed;
    let mut out = Vec::with_capacity(count);
    for offset in 1..=count as u64 {
        state = splitmix64(state);
        let key = format!("K{}", state % 10_000);
        let region = regions[(state % 3) as usize].to_string();
        let status = statuses[((state >> 8) % 3) as usize].to_string();
        let filled = ((state >> 16) % 100) as i64;
        let delete = state % 17 == 0;
        if delete {
            out.push((offset, StateMutation::Delete { key }));
        } else {
            out.push((
                offset,
                StateMutation::Replace(OrderRow {
                    key,
                    region,
                    status,
                    filled: Some(filled),
                }),
            ));
        }
    }
    out
}
