//! Predicates on live view output (join and grouped rows).

use std::collections::HashSet;

use serde_json::Value;
use volts_model::{Expr, Filter};
use volts_types::{ErrorCode, VoltsError};

const JOIN_FIELDS: &[&str] = &[
    "orderKey",
    "desk",
    "currency",
    "instrumentId",
    "quantity",
    "securitySymbol",
    "securityPrice",
];

const GROUPED_FIELDS: &[&str] = &[
    "desk", "currency", "count", "sumQty", "minQty", "maxQty", "avgQty",
];

/// Reject filters that reference fields outside the view output schema.
pub fn validate_view_filter(sid: &str, filter: &Filter) -> Result<(), VoltsError> {
    validate_view_filter_fields(filter, sid.contains("join"))
}

fn validate_view_filter_fields(filter: &Filter, join: bool) -> Result<(), VoltsError> {
    if filter.is_match_all() {
        return Ok(());
    }
    let allowed: HashSet<&str> = if join {
        JOIN_FIELDS.iter().copied().collect()
    } else {
        GROUPED_FIELDS.iter().copied().collect()
    };
    let Some(expr) = filter.expr() else {
        return Ok(());
    };
    if !expr_paths_supported(expr, &allowed) {
        return Err(VoltsError::Coded {
            code: ErrorCode::BadFilter,
            message: if join {
                "filter must reference join view output fields only".into()
            } else {
                "filter must reference grouped view output fields only".into()
            },
            retryable: false,
        });
    }
    Ok(())
}

fn expr_paths_supported(expr: &Expr, allowed: &HashSet<&str>) -> bool {
    match expr {
        Expr::And(a, b) | Expr::Or(a, b) => {
            expr_paths_supported(a, allowed) && expr_paths_supported(b, allowed)
        }
        Expr::Not(inner) => expr_paths_supported(inner, allowed),
        Expr::Compare { path, .. }
        | Expr::In { path, .. }
        | Expr::IsNull { path, .. }
        | Expr::IsMissing { path, .. }
        | Expr::Like { path, .. } => path.len() == 1 && allowed.contains(path[0].as_str()),
        Expr::LikeValue { .. } | Expr::CompareValues { .. } => false,
    }
}

/// Whether a serialized view row passes the subscription filter.
pub fn view_row_matches(filter: &Filter, doc: &Value) -> bool {
    filter.is_match_all() || filter.matches_value(doc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grouped_view_filter_applies_to_output_shape() {
        let filter = Filter::parse("/desk = 'NYC'").unwrap();
        let lon = json!({"desk": "LON", "currency": "GBP", "count": 1, "sumQty": 10});
        let nyc = json!({"desk": "NYC", "currency": "USD", "count": 2, "sumQty": 20});
        assert!(!view_row_matches(&filter, &lon));
        assert!(view_row_matches(&filter, &nyc));
    }

    #[test]
    fn sow_only_fields_are_rejected_for_views() {
        let filter = Filter::parse("/region = 'EMEA'").unwrap();
        let err = validate_view_filter("view:grouped", &filter).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadFilter);
    }
}
