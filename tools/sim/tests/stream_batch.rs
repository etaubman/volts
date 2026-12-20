use volts_sim::{generate_state_mutation_at, generate_state_mutations};

#[test]
fn mutation_at_matches_prefix_of_full_vec() {
    let seed = 77_u64;
    let small = generate_state_mutations(seed, 1_000);
    let large = generate_state_mutations(seed, 10_000);
    assert_eq!(small.len(), 1_000);
    for i in 0..1_000 {
        let one = generate_state_mutation_at(seed, i);
        assert_eq!(format!("{one:?}"), format!("{:?}", small[i]));
        assert_eq!(format!("{one:?}"), format!("{:?}", large[i]));
    }
}
