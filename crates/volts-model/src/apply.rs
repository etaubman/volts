use volts_types::VoltsError;

use crate::oracle::PartitionOracle;
use crate::record::StateMutation;

/// Apply mutations, skipping no-op deletes and failed preconditions (no offset published).
pub fn apply_mutations(
    oracle: &mut PartitionOracle,
    mutations: &[StateMutation],
) -> Result<usize, VoltsError> {
    let mut applied = 0usize;
    for mutation in mutations {
        if oracle.state().inner().try_prepare(mutation)?.is_none() {
            continue;
        }
        let offset = oracle.state().committed_offset() + 1;
        oracle.commit(offset, mutation.clone())?;
        applied += 1;
    }
    Ok(applied)
}
