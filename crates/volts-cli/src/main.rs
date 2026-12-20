//! Volts developer CLI (X10): topics, query, explain, export.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use volts_views::{execute, explain, parse_sql, QueryBudget, SnapshotReader, TradeOrder};

use volts_cli::export::{arrow_ipc_roundtrip, parquet_roundtrip, rows_from_orders};
use volts_cli::extensions::ExtensionRegistry;

#[derive(Parser)]
#[command(name = "volts-cli", version, about = "Volts F8 developer tooling")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Topics,
    Explain {
        sql: String,
    },
    Query {
        sql: String,
        #[arg(long, default_value = "true")]
        authorized: bool,
    },
    Export {
        #[arg(long, value_enum)]
        format: ExportFormat,
        #[arg(long)]
        out: PathBuf,
        rows: usize,
    },
    Extensions,
}

#[derive(clap::ValueEnum, Clone)]
enum ExportFormat {
    Arrow,
    Parquet,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Topics => {
            println!("orders");
            println!("securities");
            println!("desk_totals");
        }
        Cmd::Explain { sql } => {
            let stmt = parse_sql(&sql).map_err(map_err)?;
            let orders = demo_orders(10);
            let plan = explain(&stmt, &orders);
            println!("{}", serde_json::to_string_pretty(&plan)?);
        }
        Cmd::Query { sql, authorized } => {
            let stmt = parse_sql(&sql).map_err(map_err)?;
            let orders = demo_orders(100);
            let snap = SnapshotReader {
                orders,
                securities: BTreeMap::new(),
                authorized,
                cut_offset: 1,
            };
            if !authorized {
                std::process::exit(volt_cli_exit_denied());
            }
            let rows = execute(
                &snap,
                &stmt,
                QueryBudget::default(),
                Arc::new(AtomicBool::new(false)),
                1,
            )
            .map_err(map_err)?;
            if rows.is_empty() {
                std::process::exit(volt_cli_exit_empty());
            }
            println!("{}", serde_json::to_string_pretty(&rows)?);
        }
        Cmd::Export { format, out, rows } => {
            let orders = demo_orders(rows);
            let batch = rows_from_orders(&orders);
            match format {
                ExportFormat::Arrow => {
                    arrow_ipc_roundtrip(&batch, &out)?;
                }
                ExportFormat::Parquet => {
                    parquet_roundtrip(&batch, &out)?;
                }
            }
            println!("exported {}", out.display());
        }
        Cmd::Extensions => {
            let reg = ExtensionRegistry::new();
            for name in [
                "rolling_variance",
                "weighted_average",
                "rank",
                "distinct_count",
                "quantile_p50",
            ] {
                if let Some(h) = reg.get(name) {
                    println!("{} v{}", h.name, h.version);
                }
            }
        }
    }
    Ok(())
}

fn demo_orders(n: usize) -> BTreeMap<String, TradeOrder> {
    let mut m = BTreeMap::new();
    for i in 0..n {
        let key = format!("K{i}");
        m.insert(
            key.clone(),
            TradeOrder {
                order_key: key,
                desk: "DESK_A".into(),
                currency: "USD".into(),
                instrument_id: "INST_1".into(),
                quantity: i as i64,
                deleted: false,
            },
        );
    }
    m
}

fn map_err(e: volts_types::VoltsError) -> anyhow::Error {
    anyhow::anyhow!("{e}")
}

fn volt_cli_exit_empty() -> i32 {
    volts_cli::gates::cli_exit_code_empty_query()
}

fn volt_cli_exit_denied() -> i32 {
    volts_cli::gates::cli_exit_code_denied()
}
