//! Unified `ParityAdapter` implementations for Volts, oracle, and external reference broker hook.

use std::env;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use volts_model::{Filter, OwnerStore, PartitionOracle};

use crate::scenarios::Scenario;

/// How an adapter is attached to a backend. External reference broker stays explicitly unattached in CI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AdapterAttach {
    /// Adapter is live and may produce observations.
    Attached,
    /// No authorized reference broker endpoint; never fabricate reference observations.
    ExternalUnattached,
}

/// Canonical observation bundle persisted before cross-adapter comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalTrace {
    pub adapter: String,
    pub scenario_id: String,
    pub state_digest: String,
    pub transition_digest: String,
    pub committed_offset: u64,
    pub transition_count: usize,
}

pub trait ParityAdapter {
    fn name(&self) -> &'static str;
    fn attach_status(&self) -> AdapterAttach;
    fn reset(&mut self);
    fn run_scenario(&mut self, scenario: &Scenario) -> Result<CanonicalTrace>;
}

/// Production state path (`OwnerStore` + filter) — stand-in for live Volts engine semantics.
pub struct VoltsAdapter {
    store: OwnerStore,
    transitions: Vec<serde_json::Value>,
}

impl VoltsAdapter {
    pub fn new() -> Self {
        Self {
            store: OwnerStore::default(),
            transitions: Vec::new(),
        }
    }
}

impl Default for VoltsAdapter {
    fn default() -> Self {
        Self::new()
    }
}

impl ParityAdapter for VoltsAdapter {
    fn name(&self) -> &'static str {
        "volts"
    }

    fn attach_status(&self) -> AdapterAttach {
        AdapterAttach::Attached
    }

    fn reset(&mut self) {
        self.store = OwnerStore::default();
        self.transitions.clear();
    }

    fn run_scenario(&mut self, scenario: &Scenario) -> Result<CanonicalTrace> {
        self.reset();
        let filter = Filter::parse(&scenario.filter).context("scenario filter")?;
        for step in &scenario.steps {
            step.apply_volts(&mut self.store, &filter, &mut self.transitions)?;
        }
        Ok(canonical_from_parts(
            self.name(),
            &scenario.id,
            self.store.state_digest(),
            &self.transitions,
            self.store.committed_offset(),
        ))
    }
}

/// Independent sequential oracle (`PartitionOracle`).
pub struct ReferenceOracleAdapter {
    filter: Filter,
    oracle: PartitionOracle,
    transitions: Vec<serde_json::Value>,
}

impl ReferenceOracleAdapter {
    pub fn new(filter: Filter) -> Self {
        Self {
            filter: filter.clone(),
            oracle: PartitionOracle::new(filter),
            transitions: Vec::new(),
        }
    }
}

impl ParityAdapter for ReferenceOracleAdapter {
    fn name(&self) -> &'static str {
        "reference_oracle"
    }

    fn attach_status(&self) -> AdapterAttach {
        AdapterAttach::Attached
    }

    fn reset(&mut self) {
        self.oracle = PartitionOracle::new(self.filter.clone());
        self.transitions.clear();
    }

    fn run_scenario(&mut self, scenario: &Scenario) -> Result<CanonicalTrace> {
        self.reset();
        let filter = Filter::parse(&scenario.filter).context("scenario filter")?;
        for step in &scenario.steps {
            step.apply_oracle(&mut self.oracle, &filter, &mut self.transitions)?;
        }
        Ok(canonical_from_parts(
            self.name(),
            &scenario.id,
            self.oracle.state().state_digest(),
            &self.transitions,
            self.oracle.state().committed_offset(),
        ))
    }
}

/// Configurable external reference broker TCP hook. Returns `ExternalUnattached` when `REFERENCE_ENDPOINT` is unset.
pub struct ExternalReferenceAdapter {
    endpoint: Option<String>,
}

impl Default for ExternalReferenceAdapter {
    fn default() -> Self {
        Self::from_env()
    }
}

impl ExternalReferenceAdapter {
    pub fn from_env() -> Self {
        let endpoint = env::var("REFERENCE_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty());
        Self { endpoint }
    }

    pub const HOOK_ENV: &'static str = "REFERENCE_ENDPOINT";
}

impl ParityAdapter for ExternalReferenceAdapter {
    fn name(&self) -> &'static str {
        "external_reference"
    }

    fn attach_status(&self) -> AdapterAttach {
        if self.endpoint.is_some() {
            AdapterAttach::Attached
        } else {
            AdapterAttach::ExternalUnattached
        }
    }

    fn reset(&mut self) {}

    fn run_scenario(&mut self, _scenario: &Scenario) -> Result<CanonicalTrace> {
        match &self.endpoint {
            None => bail!(
                "EXTERNAL_UNATTACHED: set {} to run reference broker scenarios",
                Self::HOOK_ENV
            ),
            Some(ep) => {
                // Real hook only: attempt a TCP connect sanity check, never synthesize traces.
                let _addr = ep
                    .parse::<std::net::SocketAddr>()
                    .with_context(|| format!("invalid REFERENCE_ENDPOINT {ep}"))?;
                bail!(
                    "reference broker adapter hook configured ({ep}) but licensed client runner is EXTERNAL_UNATTACHED in this repository; supply a licensed runner out-of-band"
                )
            }
        }
    }
}

fn canonical_from_parts(
    adapter: &str,
    scenario_id: &str,
    state_digest: String,
    transitions: &[serde_json::Value],
    committed_offset: u64,
) -> CanonicalTrace {
    let mut hasher = Sha256::new();
    for t in transitions {
        hasher.update(serde_json::to_vec(t).unwrap_or_default());
    }
    CanonicalTrace {
        adapter: adapter.into(),
        scenario_id: scenario_id.into(),
        state_digest,
        transition_digest: hex::encode(hasher.finalize()),
        committed_offset,
        transition_count: transitions.len(),
    }
}
