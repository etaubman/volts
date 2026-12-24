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
        #[arg(
            long,
            action = clap::ArgAction::Set,
            default_value_t = true,
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "true"
        )]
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
    PolicyCheck {
        #[arg(long)]
        tenant: String,
    },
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
        Cmd::PolicyCheck { tenant } => {
            use std::collections::BTreeMap;
            use volts_model::OrderRow;
            use volts_policy::{AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy};
            let mut tenants = BTreeMap::new();
            tenants.insert(
                "tenant-a".into(),
                TenantPolicy {
                    tenant: "tenant-a".into(),
                    allowed_topics: vec!["orders".into()],
                    readable_fields: vec!["region".into(), "status".into()],
                    writable_fields: vec!["region".into(), "status".into()],
                    row_predicate: Some("emea_only".into()),
                    deny_sort_fields: vec!["filled".into()],
                    deny_join: true,
                    deny_export: false,
                },
            );
            let store = PolicyStore::new(PolicyBundle {
                revision: 1,
                epoch: AuthEpoch(1),
                tenants,
            });
            let principal = volts_policy::Principal {
                id: "cli".into(),
                tenant: tenant.clone(),
                roles: vec![volts_policy::Role::Reader],
            };
            let row = OrderRow {
                key: "X".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(99),
            };
            let out = store
                .redact_row(&principal, &row)
                .ok_or_else(|| anyhow::anyhow!("row denied"))?;
            if out.filled.is_some() {
                anyhow::bail!("export policy leak: filled visible");
            }
            println!("policy_ok tenant={tenant} epoch={}", store.epoch().0);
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
