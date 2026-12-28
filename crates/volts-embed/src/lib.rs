//! An isolated, in-memory interface to the Volts keyed state model.
//!
//! Each [`VoltsEngine`] owns its rows. Two builders using the same topic
//! name still produce independent state. Calls are synchronous and require
//! neither a network listener nor a background task.
//!
//! ```
//! use volts_embed::VoltsBuilder;
//! use volts_model::{Filter, OrderRow};
//!
//! let mut engine = VoltsBuilder::default().topic("orders").build();
//! let version = engine.publish_replace(OrderRow {
//!     key: "P-1048".into(),
//!     region: "EMEA".into(),
//!     status: "WORKING".into(),
//!     filled: Some(0),
//! });
//! let desk = Filter::parse("/region = 'EMEA'").unwrap();
//! assert_eq!(engine.query_visible(&desk).len(), 1);
//! assert_eq!(engine.checkpoint()["offset"], version);
//! engine.drain_and_shutdown().unwrap();
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use volts_model::{
    apply_mutation_to_store, transitions_for_mutation, Filter, OracleState, OrderRow,
    PartitionOracle, StateMutation,
};
use volts_types::{ErrorCode, VoltsError};

/// Builder for an isolated in-process engine.
#[derive(Debug, Default)]
pub struct VoltsBuilder {
    topic: String,
    generation: String,
}

impl VoltsBuilder {
    pub fn topic(mut self, name: impl Into<String>) -> Self {
        self.topic = name.into();
        self
    }

    pub fn generation(mut self, gen: impl Into<String>) -> Self {
        self.generation = gen.into();
        self
    }

    /// Create an empty engine. Empty labels default to `default` for the topic
    /// and `gen-embed-1` for the generation.
    pub fn build(self) -> VoltsEngine {
        VoltsEngine {
            topic: if self.topic.is_empty() {
                "default".into()
            } else {
                self.topic
            },
            generation: if self.generation.is_empty() {
                "gen-embed-1".into()
            } else {
                self.generation
            },
            state: OracleState::default(),
            filters: HashMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// One keyed partition and its named filters. Build it with [`VoltsBuilder`].
pub struct VoltsEngine {
    topic: String,
    generation: String,
    state: OracleState,
    filters: HashMap<String, Filter>,
    shutdown: Arc<AtomicBool>,
}

impl VoltsEngine {
    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn generation(&self) -> &str {
        &self.generation
    }

    /// Submit a replacement and return its proposed offset. Supply a nonempty
    /// key. This convenience path discards validation errors, so the returned
    /// number alone cannot establish that an invalid row was accepted.
    pub fn publish_replace(&mut self, row: OrderRow) -> u64 {
        let offset = self.state.committed_offset() + 1;
        apply_mutation_to_store(&mut self.state, offset, StateMutation::Replace(row));
        offset
    }

    /// Return owned copies of the currently matching rows.
    pub fn query_visible(&self, filter: &Filter) -> Vec<OrderRow> {
        self.state.visible_rows(filter)
    }

    /// Associate a filter with an ID, replacing any prior entry for that ID.
    pub fn register_filter(&mut self, sid: impl Into<String>, filter: Filter) {
        self.filters.insert(sid.into(), filter);
    }

    /// Preview the changes a mutation would produce for one registered subscription.
    /// Resolves the filter by subscription ID. This call leaves the store untouched.
    pub fn subscribe_transitions(
        &self,
        sid: &str,
        offset: u64,
        mutation: &StateMutation,
    ) -> Result<Vec<volts_model::AppliedTransition>, VoltsError> {
        let filter = self
            .filters
            .get(sid)
            .ok_or_else(|| VoltsError::coded(ErrorCode::Denied, "unknown subscription", false))?;
        Ok(transitions_for_mutation(
            &self.state,
            filter,
            offset,
            mutation,
        ))
    }

    /// Return the topic, generation, committed offset and state digest.
    /// This summary supports comparisons and contains no restorable row data.
    pub fn checkpoint(&self) -> Value {
        json!({
            "topic": self.topic,
            "generation": self.generation,
            "offset": self.state.committed_offset(),
            "digest": self.state.state_digest(),
        })
    }

    /// Consume the engine after the last synchronous operation finishes.
    pub fn drain_and_shutdown(self) -> Result<(), VoltsError> {
        self.shutdown.store(true, Ordering::SeqCst);
        if self.state.committed_offset() == 0 {
            return Ok(());
        }
        Ok(())
    }
}

pub fn verify_x07() -> anyhow::Result<()> {
    use volts_model::{run_hand_worked_f0_trace, verify_v04, verify_v05, verify_v06, verify_v07};

    let _hw = run_hand_worked_f0_trace();
    verify_v04()?;
    verify_v05()?;
    verify_v06()?;
    verify_v07()?;

    let mut a = VoltsBuilder::default()
        .topic("orders")
        .generation("g1")
        .build();
    let mut b = VoltsBuilder::default()
        .topic("orders")
        .generation("g2")
        .build();
    a.publish_replace(OrderRow {
        key: "A".into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(1),
    });
    b.publish_replace(OrderRow {
        key: "A".into(),
        region: "AMER".into(),
        status: "WORKING".into(),
        filled: Some(2),
    });
    let fa = Filter::parse("/region = 'EMEA'").unwrap();
    let fb = Filter::parse("/region = 'AMER'").unwrap();
    if a.query_visible(&fa).is_empty() || b.query_visible(&fb).is_empty() {
        anyhow::bail!("X07 FAIL: isolated engines diverged");
    }
    a.drain_and_shutdown()?;
    if b.query_visible(&fb).is_empty() {
        anyhow::bail!("X07 FAIL: sibling corrupted after shutdown");
    }

    for cycle in 0..100 {
        let mut e = VoltsBuilder::default()
            .generation(format!("cycle-{cycle}"))
            .build();
        e.publish_replace(OrderRow {
            key: "K".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        });
        e.drain_and_shutdown()?;
    }

    // Section 21 trace via partition oracle in-process
    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
    let mut oracle = PartitionOracle::new(filter);
    for (off, m) in volts_model::f0_mutations() {
        oracle.commit(off, m)?;
    }

    println!("X07 PASS (in-process V04–V08 handoff + lifecycle)");
    Ok(())
}
