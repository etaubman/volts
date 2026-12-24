//! Agent-bus publish scratch buffer (avoids redundant JSON round-trips on the hot path).

use serde::Serialize;
use serde_json::Value;

use crate::bus_schema::{envelope_to_json, AgentEnvelope};

/// Reusable buffer for serializing agent envelopes once per publish.
#[derive(Debug, Default)]
pub struct AgentDispatchScratch {
    json: String,
}

impl AgentDispatchScratch {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            json: String::with_capacity(cap),
        }
    }

    /// Serialize `envelope` into the scratch buffer and return a borrow of the UTF-8 wire text.
    pub fn encode_envelope<'a, T: Serialize>(
        &'a mut self,
        envelope: &AgentEnvelope<T>,
    ) -> Result<&'a str, serde_json::Error> {
        self.json = envelope_to_json(envelope)?;
        Ok(self.json.as_str())
    }

    /// Copy an already-materialized JSON value into the scratch buffer (no parse round-trip).
    pub fn adopt_value(&mut self, v: &Value) -> Result<&str, serde_json::Error> {
        self.json = serde_json::to_string(v)?;
        Ok(self.json.as_str())
    }

    pub fn as_str(&self) -> &str {
        &self.json
    }
}
