//! Wave 9 agent-bus hot-path helpers.

mod bench;
mod dispatch_scratch;

pub use bench::{
    assert_agent_wave9_budget, bench_agent_dispatch_scratch, BUDGET_AGENT_DISPATCH_P99_US,
    MIN_AGENT_DISPATCH_OPS,
};
pub use dispatch_scratch::AgentDispatchScratch;
