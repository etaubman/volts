use tempfile::tempdir;
use volts_model::{OrderRow, StateMutation};
use volts_storage::{
    extras::CLIENT_PRODUCER_PREFIX,
    partition::{DurableError, WriteAck},
    DurablePartition, ProducerLedger,
};

fn submit(part: &mut DurablePartition, seq: u64) -> Result<WriteAck, DurableError> {
    let row = OrderRow {
        key: format!("row-{seq}"),
        ..Default::default()
    };
    part.durable_write(
        StateMutation::Replace(row),
        &format!("{CLIENT_PRODUCER_PREFIX}drill"),
        7,
        seq,
        seq,
        seq,
    )
}

#[test]
fn evicted_retry_is_never_applied_again() {
    let dir = tempdir().unwrap();
    let mut part = DurablePartition::open(dir.path(), [7; 16]).unwrap();
    part.ledger = ProducerLedger::new(1, 4096);
    for seq in 1..=2 {
        assert_eq!(submit(&mut part, seq).unwrap().offset, seq);
    }
    part.flush_wal().unwrap();
    assert!(matches!(
        submit(&mut part, 1),
        Err(DurableError::Producer("OUTCOME_UNKNOWN"))
    ));
    assert_eq!(submit(&mut part, 2).unwrap().offset, 2);
    assert_eq!(part.committed_offset(), 2);
    assert!(matches!(submit(&mut part, 4), Err(DurableError::Volts(_))));
    assert_eq!(part.committed_offset(), 2);
    assert_eq!(submit(&mut part, 3).unwrap().offset, 3);
}
