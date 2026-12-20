use volts_sim::{canonical_logical_digest, generate_logical_records, SynthConfig};

#[test]
fn v02_deterministic_generator() {
    let cfg = SynthConfig::default();
    let a = generate_logical_records(&cfg, 10_000);
    let b = generate_logical_records(&cfg, 10_000);
    assert_eq!(canonical_logical_digest(&a), canonical_logical_digest(&b));

    let other = generate_logical_records(
        &SynthConfig {
            seed: 99,
            ..Default::default()
        },
        10_000,
    );
    assert_ne!(
        canonical_logical_digest(&a),
        canonical_logical_digest(&other)
    );
}
