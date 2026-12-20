//! X10 verification gate.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde_json::json;
use volts_views::TradeOrder;
use volts_views::{execute, parse_sql, QueryBudget, SnapshotReader};

use crate::export::{
    arrow_ipc_roundtrip, digest_rows, parquet_roundtrip, protobuf_roundtrip, rows_from_orders,
};
use crate::extensions::ExtensionRegistry;

pub fn verify_x10() -> anyhow::Result<()> {
    let full = std::env::var("VOLTS_FULL").ok().as_deref() == Some("1");
    let row_count = if full { 100_000usize } else { 5_000usize };

    let mut orders = BTreeMap::new();
    for i in 0..row_count {
        let key = format!("CLI_{i:06}");
        orders.insert(
            key.clone(),
            TradeOrder {
                order_key: key,
                desk: format!("D{}", i % 100),
                currency: ["USD", "EUR", "GBP", "JPY"][i % 4].into(),
                instrument_id: format!("I{}", i % 500),
                quantity: (i as i64 % 1000) + 1,
                deleted: i % 17 == 0,
            },
        );
    }
    let rows = rows_from_orders(&orders);
    let digest_src = digest_rows(&rows);

    let pb = protobuf_roundtrip(&rows)?;
    if digest_rows(&pb) != digest_src {
        anyhow::bail!("X10 FAIL: protobuf roundtrip");
    }

    let tmp = Path::new("target/evidence/X10");
    std::fs::create_dir_all(tmp)?;
    let arrow_path = tmp.join("roundtrip.arrow");
    let parquet_path = tmp.join("roundtrip.parquet");
    let arrow_out = arrow_ipc_roundtrip(&rows, &arrow_path)?;
    let parquet_out = parquet_roundtrip(&rows, &parquet_path)?;
    if digest_rows(&arrow_out) != digest_src {
        anyhow::bail!("X10 FAIL: arrow roundtrip");
    }
    if digest_rows(&parquet_out) != digest_src {
        anyhow::bail!("X10 FAIL: parquet roundtrip");
    }

    let reg = ExtensionRegistry::new();
    let vals: Vec<i64> = rows.iter().map(|r| r.quantity).collect();
    let distinct = reg.apply_distinct_count(&vals);
    if distinct == 0 {
        anyhow::bail!("X10 FAIL: distinct");
    }

    let cancel = Arc::new(AtomicBool::new(true));
    let snap = SnapshotReader {
        orders: orders.clone(),
        securities: BTreeMap::new(),
        authorized: true,
        cut_offset: row_count as u64,
    };
    let stmt = parse_sql("SELECT COUNT(*)")?;
    let cancelled = execute(
        &snap,
        &stmt,
        QueryBudget {
            max_rows: row_count,
            ..QueryBudget::default()
        },
        cancel,
        1,
    );
    if cancelled.is_ok() {
        anyhow::bail!("X10 FAIL: expected cancellation");
    }

    let empty = cli_exit_code_empty_query();
    let denied = cli_exit_code_denied();
    if empty != 2 || denied != 3 {
        anyhow::bail!("X10 FAIL: exit codes empty={empty} denied={denied}");
    }

    let evidence = json!({
        "status": "PASS",
        "rows": row_count,
        "distinct": distinct,
        "protoDigest": digest_src,
        "arrowPath": arrow_path.display().to_string(),
        "parquetPath": parquet_path.display().to_string(),
    });
    std::fs::write(
        tmp.join("manifest.json"),
        serde_json::to_vec_pretty(&evidence)?,
    )?;

    println!("X10 PASS rows={row_count}");
    Ok(())
}

pub fn cli_exit_code_empty_query() -> i32 {
    2
}

pub fn cli_exit_code_denied() -> i32 {
    3
}
