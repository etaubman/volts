//! RFC-style ordered patch validation (SET / UNSET / INCREMENT).

use serde::{Deserialize, Serialize};
use volts_types::{ErrorCode, VoltsError};

use crate::record::{checked_add_i64, OrderRow};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PatchOp {
    Set {
        field: String,
        #[serde(default)]
        value: Option<serde_json::Value>,
    },
    Unset {
        field: String,
    },
    Increment {
        field: String,
        delta: i64,
    },
}

/// Wire patch body: `baseVersion` + ordered operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordPatch {
    pub key: String,
    #[serde(rename = "baseVersion")]
    pub base_version: u64,
    #[serde(default)]
    pub ops: Vec<PatchOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct PatchDraft {
    row: OrderRow,
    /// Distinct from UNSET when field is logically present as JSON null.
    filled_null: bool,
    note: Option<String>,
    note_null: bool,
}

/// Validate and apply `ops` to a copy of `base`. Invalid multi-op patches leave `base` unchanged.
pub fn apply_patch_ops(base: &OrderRow, ops: &[PatchOp]) -> Result<OrderRow, VoltsError> {
    let mut draft = PatchDraft {
        row: base.clone(),
        ..Default::default()
    };
    validate_and_apply_all(&mut draft, ops)?;
    Ok(draft.row)
}

fn validate_and_apply_all(draft: &mut PatchDraft, ops: &[PatchOp]) -> Result<(), VoltsError> {
    let snapshot = draft.clone();
    for op in ops {
        if let Err(e) = apply_one(draft, op) {
            *draft = snapshot;
            return Err(e);
        }
    }
    Ok(())
}

pub fn patch_semantics(
    base: &OrderRow,
    ops: &[PatchOp],
) -> Result<(OrderRow, bool, bool), VoltsError> {
    let mut draft = PatchDraft {
        row: base.clone(),
        ..Default::default()
    };
    validate_and_apply_all(&mut draft, ops)?;
    Ok((draft.row, draft.filled_null, draft.note_null))
}

fn apply_one(draft: &mut PatchDraft, op: &PatchOp) -> Result<(), VoltsError> {
    match op {
        PatchOp::Set { field, value } => set_field(draft, field, value.as_ref()),
        PatchOp::Unset { field } => unset_field(draft, field),
        PatchOp::Increment { field, delta } => increment_field(draft, field, *delta),
    }
}

fn set_field(
    draft: &mut PatchDraft,
    field: &str,
    value: Option<&serde_json::Value>,
) -> Result<(), VoltsError> {
    match field {
        "region" | "/region" => {
            draft.row.region = parse_string_value(value)?;
            Ok(())
        }
        "status" | "/status" => {
            draft.row.status = parse_string_value(value)?;
            Ok(())
        }
        "filled" | "/filled" => {
            if value.map(|v| v.is_null()).unwrap_or(true) {
                draft.row.filled = None;
                draft.filled_null = true;
            } else {
                draft.row.filled = Some(parse_i64_value(value)?);
                draft.filled_null = false;
            }
            Ok(())
        }
        "note" | "/note" => {
            if value.map(|v| v.is_null()).unwrap_or(true) {
                draft.note = None;
                draft.note_null = true;
            } else {
                draft.note = Some(parse_string_value(value)?);
                draft.note_null = false;
            }
            Ok(())
        }
        _ => Err(field_error(field)),
    }
}

fn unset_field(draft: &mut PatchDraft, field: &str) -> Result<(), VoltsError> {
    match field {
        "region" | "/region" => Err(field_error(field)),
        "filled" | "/filled" => {
            draft.row.filled = None;
            draft.filled_null = false;
            Ok(())
        }
        "note" | "/note" => {
            draft.note = None;
            draft.note_null = false;
            Ok(())
        }
        _ => Err(field_error(field)),
    }
}

fn increment_field(draft: &mut PatchDraft, field: &str, delta: i64) -> Result<(), VoltsError> {
    match field {
        "filled" | "/filled" => {
            let base = draft.row.filled.unwrap_or(0);
            draft.row.filled = Some(checked_add_i64(base, delta)?);
            draft.filled_null = false;
            Ok(())
        }
        _ => Err(field_error(field)),
    }
}

fn field_error(field: &str) -> VoltsError {
    VoltsError::Coded {
        code: ErrorCode::BadSchema,
        message: format!("unsupported patch field {field}"),
        retryable: false,
    }
}

fn parse_string_value(value: Option<&serde_json::Value>) -> Result<String, VoltsError> {
    let Some(v) = value else {
        return Err(VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "missing value".into(),
            retryable: false,
        });
    };
    v.as_str()
        .map(str::to_string)
        .ok_or_else(|| VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "expected string".into(),
            retryable: false,
        })
}

fn parse_i64_value(value: Option<&serde_json::Value>) -> Result<i64, VoltsError> {
    let Some(v) = value else {
        return Err(VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "missing value".into(),
            retryable: false,
        });
    };
    if let Some(i) = v.as_i64() {
        return Ok(i);
    }
    v.as_str()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "expected integer".into(),
            retryable: false,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_multi_op_rolls_back() {
        let base = OrderRow {
            key: "K1".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(10),
        };
        let ops = vec![
            PatchOp::Set {
                field: "filled".into(),
                value: Some(serde_json::json!(20)),
            },
            PatchOp::Increment {
                field: "filled".into(),
                delta: i64::MAX,
            },
        ];
        assert_eq!(
            apply_patch_ops(&base, &ops).unwrap_err().code(),
            ErrorCode::Overflow
        );
    }

    #[test]
    fn set_null_differs_from_unset() {
        let base = OrderRow {
            key: "K1".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(5),
        };
        let (null_row, filled_null, _) = patch_semantics(
            &base,
            &[PatchOp::Set {
                field: "filled".into(),
                value: Some(serde_json::Value::Null),
            }],
        )
        .unwrap();
        assert!(filled_null);
        assert!(null_row.filled.is_none());

        let (_, unset_filled_null, _) = patch_semantics(
            &base,
            &[PatchOp::Unset {
                field: "filled".into(),
            }],
        )
        .unwrap();
        assert!(!unset_filled_null);
    }
}
