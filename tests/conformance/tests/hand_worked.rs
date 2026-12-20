use volts_model::run_hand_worked_f0_trace;

#[test]
fn section_21_hand_worked_trace() {
    let outcome = run_hand_worked_f0_trace();
    assert_eq!(outcome.final_visible.len(), 1);
    assert_eq!(outcome.cut_after_invalid, 7);
    assert_eq!(outcome.idempotent_second_apply, 0);
}
