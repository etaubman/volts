//! Wire fast lane: pooled frames, sharded topic routing, and fan-out coalescing (Wave 9).

mod bench;
mod fanout_coalesce;
mod frame_pool;
mod topic_shards;

pub use bench::{
    assert_broker_wave9_budget, bench_fanout_coalesce, bench_shared_subscription_remove,
    bench_subscription_router_candidates, bench_topic_shard_lookup, BUDGET_FANOUT_COALESCE_P99_US,
    BUDGET_SUB_ROUTER_CANDIDATES_P99_US, MIN_SUB_ROUTER_OPS,
};
pub use fanout_coalesce::SowFanoutCoalescer;
pub use frame_pool::{BodyBufferPool, WirePrefixScratch};
pub use topic_shards::{ShardedTopicEngines, TOPIC_SHARD_COUNT};
