//! Stream-qualified replication bookmarks (V05): one replica must cover both streams.

use std::time::Duration;

use volts_broker::replication::ReplicationState;
use volts_storage::ReceiptLevel;

#[tokio::test]
async fn split_replicas_cannot_satisfy_coherent_bookmark_wait() {
    let dir = tempfile::tempdir().unwrap();
    let repl = ReplicationState::new(
        None,
        Some(Duration::from_millis(80)),
        "ws://leader".into(),
        "ws://leader".into(),
        Some(dir.path()),
    );
    let data_replica = repl.register_replica();
    let bookmark_replica = repl.register_replica();
    repl.confirm(data_replica, "orders", 40, ReceiptLevel::Written);
    repl.confirm_bookmarks(bookmark_replica, 2, ReceiptLevel::Written);
    assert!(
        repl.await_coherent_bookmark("orders", 40, 2, ReceiptLevel::Written)
            .await
            .is_err(),
        "split streams on different replicas must not commit"
    );
    repl.confirm_bookmarks(data_replica, 2, ReceiptLevel::Written);
    repl.await_coherent_bookmark("orders", 40, 2, ReceiptLevel::Written)
        .await
        .expect("one replica holding both streams succeeds");
}
