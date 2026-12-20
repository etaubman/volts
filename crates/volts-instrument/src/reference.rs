//! Portable reference traits — scan interpreters and bounded paths remain authoritative
//! until compiled engines (X04+) prove equivalence.

use serde_json::Value;

/// Three-valued filter result per requirements §7.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriBool {
    True,
    False,
    Unknown,
}

impl TriBool {
    pub fn is_true(self) -> bool {
        matches!(self, TriBool::True)
    }

    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::False, _) | (_, TriBool::False) => TriBool::False,
            (TriBool::True, TriBool::True) => TriBool::True,
            _ => TriBool::Unknown,
        }
    }

    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (TriBool::True, _) | (_, TriBool::True) => TriBool::True,
            (TriBool::False, TriBool::False) => TriBool::False,
            _ => TriBool::Unknown,
        }
    }

    pub fn negate(self) -> Self {
        match self {
            TriBool::True => TriBool::False,
            TriBool::False => TriBool::True,
            TriBool::Unknown => TriBool::Unknown,
        }
    }
}

/// Reference filter evaluation on JSON rows (portable scan oracle).
pub trait FilterEvaluator {
    fn evaluate_row(&self, row: &Value) -> TriBool;
}

/// Primary expression engine trait (scan today; compiled bytecode in X04).
pub trait ExpressionEngine: FilterEvaluator {
    fn plan_id(&self) -> u64;
}

/// Portable scan implementation marker.
pub trait PortableFilterScan: ExpressionEngine {}

/// Apply committed state transitions for oracle tests.
pub trait StateMutationApplicator {
    type Error;
    fn apply_at_offset(&mut self, offset: u64) -> Result<Vec<String>, Self::Error>;
}

/// Hooks for driving X-cases by ID without coupling to the broker binary.
#[derive(Debug, Default)]
pub struct TestHooks {
    pub allocation_enabled: bool,
    pub portable_filter_only: bool,
}

impl TestHooks {
    pub fn for_verification_gate(gate_id: &str) -> Self {
        Self {
            allocation_enabled: gate_id.starts_with('X') || gate_id.starts_with('V'),
            portable_filter_only: true,
        }
    }
}
