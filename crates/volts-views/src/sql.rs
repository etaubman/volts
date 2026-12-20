//! Bounded read-only SQL over authorized snapshots (F8.3).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::aggregate::scan_aggregate;
use crate::join::scan_join;
use crate::record::{GroupKey, SecurityRef, TradeOrder};
use volts_types::{ErrorCode, VoltsError};

#[derive(Debug, Clone, Copy)]
pub struct QueryBudget {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub timeout: Duration,
    pub max_concurrent: usize,
}

impl Default for QueryBudget {
    fn default() -> Self {
        Self {
            max_rows: 50_000,
            max_bytes: 256 * 1024 * 1024,
            timeout: Duration::from_secs(10),
            max_concurrent: 2,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlExplain {
    pub plan: String,
    pub scan_kind: String,
    pub estimated_rows: u64,
    pub residual: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlStmt {
    Explain(Box<SqlStmt>),
    SelectGroupSum {
        group_by_desk: bool,
        group_by_currency: bool,
    },
    SelectCount,
}

pub fn parse_sql(input: &str) -> Result<SqlStmt, VoltsError> {
    let s = input.trim();
    let upper = s.to_ascii_uppercase();
    if upper.starts_with("INSERT ")
        || upper.starts_with("UPDATE ")
        || upper.starts_with("DELETE ")
        || upper.starts_with("DROP ")
        || upper.starts_with("CREATE ")
    {
        return Err(VoltsError::Coded {
            code: ErrorCode::Denied,
            message: "mutating SQL rejected".into(),
            retryable: false,
        });
    }
    if upper.starts_with("EXPLAIN ") {
        let inner = parse_sql(&s[8..])?;
        return Ok(SqlStmt::Explain(Box::new(inner)));
    }
    if upper.contains("GROUP BY DESK") || upper.contains("GROUP BY") {
        return Ok(SqlStmt::SelectGroupSum {
            group_by_desk: upper.contains("DESK"),
            group_by_currency: upper.contains("CURRENCY"),
        });
    }
    if upper.starts_with("SELECT COUNT") {
        return Ok(SqlStmt::SelectCount);
    }
    if upper.starts_with("SELECT ") {
        return Ok(SqlStmt::SelectCount);
    }
    Err(VoltsError::Coded {
        code: ErrorCode::Unsupported,
        message: "unsupported SQL".into(),
        retryable: false,
    })
}

pub fn explain(stmt: &SqlStmt, orders: &BTreeMap<String, TradeOrder>) -> SqlExplain {
    let est = orders.len() as u64;
    match stmt {
        SqlStmt::Explain(inner) => explain(inner, orders),
        SqlStmt::SelectGroupSum { .. } => SqlExplain {
            plan: "AggregateScan".into(),
            scan_kind: "full_scan_grouped".into(),
            estimated_rows: est,
            residual: None,
        },
        SqlStmt::SelectCount => SqlExplain {
            plan: "CountScan".into(),
            scan_kind: "full_scan".into(),
            estimated_rows: est,
            residual: None,
        },
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SqlRow {
    pub values: BTreeMap<String, serde_json::Value>,
}

pub struct SnapshotReader {
    pub orders: BTreeMap<String, TradeOrder>,
    pub securities: BTreeMap<String, SecurityRef>,
    pub authorized: bool,
    pub cut_offset: u64,
}

pub fn execute(
    snap: &SnapshotReader,
    stmt: &SqlStmt,
    budget: QueryBudget,
    cancel: Arc<AtomicBool>,
    active_queries: usize,
) -> Result<Vec<SqlRow>, VoltsError> {
    if !snap.authorized {
        return Err(VoltsError::Coded {
            code: ErrorCode::Denied,
            message: "unauthorized snapshot".into(),
            retryable: false,
        });
    }
    if active_queries > budget.max_concurrent {
        return Err(VoltsError::Coded {
            code: ErrorCode::Busy,
            message: "query concurrency limit".into(),
            retryable: true,
        });
    }
    let start = Instant::now();
    let mut rows = Vec::new();
    match stmt {
        SqlStmt::Explain(inner) => {
            let plan = explain(inner, &snap.orders);
            let mut m = BTreeMap::new();
            m.insert("plan".into(), serde_json::json!(plan.plan));
            rows.push(SqlRow { values: m });
        }
        SqlStmt::SelectGroupSum {
            group_by_desk,
            group_by_currency,
        } => {
            let groups = scan_aggregate(&snap.orders);
            for (k, agg) in groups {
                if cancel.load(Ordering::Relaxed) {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::Unsupported,
                        message: "query cancelled".into(),
                        retryable: true,
                    });
                }
                if start.elapsed() > budget.timeout {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::Busy,
                        message: "query timeout".into(),
                        retryable: true,
                    });
                }
                if rows.len() >= budget.max_rows {
                    return Err(VoltsError::Coded {
                        code: ErrorCode::TooLarge,
                        message: "row budget exceeded".into(),
                        retryable: false,
                    });
                }
                let mut m = BTreeMap::new();
                if *group_by_desk {
                    m.insert("desk".into(), serde_json::json!(k.desk));
                }
                if *group_by_currency {
                    m.insert("currency".into(), serde_json::json!(k.currency));
                }
                m.insert("sum_qty".into(), serde_json::json!(agg.sum_qty));
                m.insert("count".into(), serde_json::json!(agg.count));
                rows.push(SqlRow { values: m });
            }
        }
        SqlStmt::SelectCount => {
            let joined = scan_join(&snap.orders, &snap.securities);
            for row in joined.values() {
                check_budget(start, &cancel, budget, rows.len())?;
                let mut m = BTreeMap::new();
                m.insert("order_key".into(), serde_json::json!(row.order_key));
                rows.push(SqlRow { values: m });
            }
        }
    }
    let bytes: usize = rows
        .iter()
        .map(|r| {
            serde_json::to_string(&r.values)
                .map(|s| s.len())
                .unwrap_or(0)
        })
        .sum();
    if bytes > budget.max_bytes {
        return Err(VoltsError::Coded {
            code: ErrorCode::TooLarge,
            message: "memory budget exceeded".into(),
            retryable: false,
        });
    }
    Ok(rows)
}

fn check_budget(
    start: Instant,
    cancel: &AtomicBool,
    budget: QueryBudget,
    row_count: usize,
) -> Result<(), VoltsError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(VoltsError::Coded {
            code: ErrorCode::Unsupported,
            message: "query cancelled".into(),
            retryable: true,
        });
    }
    if start.elapsed() > budget.timeout {
        return Err(VoltsError::Coded {
            code: ErrorCode::Busy,
            message: "query timeout".into(),
            retryable: true,
        });
    }
    if row_count >= budget.max_rows {
        return Err(VoltsError::Coded {
            code: ErrorCode::TooLarge,
            message: "row budget exceeded".into(),
            retryable: false,
        });
    }
    Ok(())
}

#[allow(dead_code)]
pub fn digest_groups(groups: &BTreeMap<GroupKey, crate::record::GroupAgg>) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for (k, agg) in groups {
        h.update(k.desk.as_bytes());
        h.update(k.currency.as_bytes());
        h.update(agg.count.to_le_bytes());
        h.update(agg.sum_qty.to_le_bytes());
    }
    hex::encode(h.finalize())
}
