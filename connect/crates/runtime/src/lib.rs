//! Bounded Connect runtime: sources, sinks, checkpoints and fenced ownership.

mod schedule;
mod supervisor;

pub use connect_contract::{CompiledRoute, Direction, RouteManifest};
pub use schedule::{retry_delay_ms, ByteScheduler};
pub use supervisor::{
    apply_reader_cut, persist_intent, recover_successes, settle_durable, Checkpoint, Credits,
    FixtureSink, MemoryCheckpoint, MemorySink, MemorySource, Record, Runtime, RuntimeError, Sink,
    Source, Submit,
};
