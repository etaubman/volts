//! Wave 9 protocol hot-path codecs and bookmark framing.

mod bench;
mod bookmark_fast;
mod reusable_codec;

pub use bench::{
    assert_protocol_wave9_budget, bench_reusable_binary_encode, BUDGET_BIN_REUSABLE_ENCODE_P99_US,
    MIN_BIN_REUSABLE_ENCODE_OPS,
};
pub use bookmark_fast::{FastBookmark, ReplayFramingScratch};
pub use reusable_codec::{parse_borrowed, BorrowedFrame, ReusableFrameBuffer};
