//! Volts developer CLI (X10): topics, query, explain, export.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use serde_json::json;
use volts_views::{execute, explain, parse_sql, QueryBudget, SnapshotReader, TradeOrder};

use volts_cli::export::{arrow_ipc_roundtrip, parquet_roundtrip, rows_from_orders};
use volts_cli::extensions::ExtensionRegistry;
use volts_cli::mode::DataMode;

#[derive(Parser)]
#[command(name = "volts-cli", version, about = "Volts F8 developer tooling")]
struct Cli {
    /// Use built-in sample fixtures (default when no `--admin-url`). Labels every output as demo mode.
    #[arg(long, global = true, action = clap::ArgAction::SetTrue, conflicts_with = "admin_url")]
    demo: bool,

    /// Broker admin HTTP base URL (alias: `--broker`). Enables broker-backed topics/query/explain.
    #[arg(
        long,
        global = true,
        visible_alias = "broker",
        default_missing_value = "http://127.0.0.1:9100",
        num_args = 0..=1
    )]
    admin_url: Option<String>,

    /// Bearer token for broker admin routes when the listener requires auth.
    #[arg(long, global = true)]
    admin_token: Option<String>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a JSON read or query on the application WebSocket using VOLTS_TOKEN.
    Data {
        #[arg(long, default_value = "ws://127.0.0.1:9000/v1/ws")]
        url: String,
        /// A single JSON request without rid, or - to read it from standard input.
        frame: String,
    },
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
    if let Cmd::Data { url, frame } = &cli.cmd {
        anyhow::ensure!(
            cli.admin_url.is_none() && cli.admin_token.is_none() && !cli.demo,
            "data accepts only application credentials"
        );
        return data_cmd(url, frame);
    }
    let mode = DataMode::resolve(cli.admin_url.clone(), cli.demo, cli.admin_url.is_some())?;
    let mode = match mode {
        DataMode::Broker(client) => DataMode::Broker(client.with_token(cli.admin_token)),
        other => other,
    };
    match cli.cmd {
        Cmd::Data { .. } => unreachable!(),
        Cmd::Topics => topics_cmd(&mode),
        Cmd::Explain { sql } => explain_cmd(&mode, &sql),
        Cmd::Query { sql, authorized } => query_cmd(&mode, &sql, authorized),
        Cmd::Export { format, out, rows } => export_cmd(&mode, format, &out, rows),
        Cmd::Extensions => extensions_cmd(&mode),
        Cmd::PolicyCheck { tenant } => policy_check_cmd(&mode, &tenant),
    }
}

fn data_cmd(url: &str, frame: &str) -> anyhow::Result<()> {
    use std::io::Read;
    use volts_client::failover::{FailoverClient, FailoverConfig};

    let request: serde_json::Value = if frame == "-" {
        let mut input = Vec::new();
        std::io::stdin().take(1_048_577).read_to_end(&mut input)?;
        anyhow::ensure!(input.len() <= 1_048_576, "request exceeds 1 MiB");
        serde_json::from_slice(&input)?
    } else {
        serde_json::from_str(frame)?
    };
    let mut config = FailoverConfig::new([url]);
    config.token = std::env::var("VOLTS_TOKEN").ok();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut client = FailoverClient::connect_dx(config).await?;
            let mut reply = client.read_request(request).await?;
            loop {
                println!("{reply}");
                if reply["op"] != "QUERY_PAGE" || reply["done"] == true {
                    break;
                }
                let cursor = reply["cursor"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("invalid query cursor"))?;
                reply = client
                    .read_request(json!({"op":"QUERY_NEXT","cursor":cursor}))
                    .await?;
            }
            Ok(())
        })
}

fn topics_cmd(mode: &DataMode) -> anyhow::Result<()> {
    match mode {
        DataMode::Demo => {
            println!("{}", mode.human_header());
            for name in ["orders", "securities", "desk_totals"] {
                println!("{name}");
            }
            Ok(())
        }
        DataMode::Broker(client) => {
            let body = client.topics()?;
            let topics = body
                .get("topics")
                .and_then(|t| t.as_array())
                .ok_or_else(|| anyhow::anyhow!("broker topics response missing `topics` array"))?;
            println!("{}", mode.human_header());
            for topic in topics {
                let name = topic
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("broker topic entry must be a string"))?;
                println!("{name}");
            }
            Ok(())
        }
    }
}

fn explain_cmd(mode: &DataMode, sql: &str) -> anyhow::Result<()> {
    match mode {
        DataMode::Demo => {
            let stmt = parse_sql(sql).map_err(map_err)?;
            let orders = demo_orders(10);
            let plan = explain(&stmt, &orders);
            let stamped = mode.stamp_json(serde_json::to_value(plan)?);
            println!("{}", serde_json::to_string_pretty(&stamped)?);
            Ok(())
        }
        DataMode::Broker(client) => {
            let body = client.sql(sql, true)?;
            if body.get("error").is_some() {
                anyhow::bail!(
                    "{}",
                    body.get("error")
                        .and_then(|e| e.as_str())
                        .unwrap_or("broker explain failed")
                );
            }
            let stamped = mode.stamp_broker_sql(client, body);
            println!("{}", serde_json::to_string_pretty(&stamped)?);
            Ok(())
        }
    }
}

fn query_cmd(mode: &DataMode, sql: &str, authorized: bool) -> anyhow::Result<()> {
    match mode {
        DataMode::Demo => {
            let stmt = parse_sql(sql).map_err(map_err)?;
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
            let stamped = mode.stamp_json(json!(rows));
            println!("{}", serde_json::to_string_pretty(&stamped)?);
            Ok(())
        }
        DataMode::Broker(client) => {
            if !authorized {
                std::process::exit(volt_cli_exit_denied());
            }
            let upper = sql.trim().to_uppercase();
            let explain = upper.starts_with("EXPLAIN ");
            let sql_text = if explain {
                sql.trim().strip_prefix("EXPLAIN ").unwrap_or(sql).trim()
            } else {
                sql.trim()
            };
            let body = client.sql(sql_text, false)?;
            if let Some(err) = body.get("error").and_then(|e| e.as_str()) {
                anyhow::bail!("{err}");
            }
            let row_count = body.get("rowCount").and_then(|n| n.as_u64()).unwrap_or(0);
            if row_count == 0 && !explain {
                std::process::exit(volt_cli_exit_empty());
            }
            let stamped = if explain {
                mode.stamp_broker_sql(
                    client,
                    json!({ "rows": [{ "values": { "plan": body.get("plan").cloned().unwrap_or(json!(null)) } }] }),
                )
            } else {
                let rows = body.get("rows").cloned().unwrap_or_else(|| json!([]));
                mode.stamp_broker_sql(client, json!({ "rows": rows, "rowCount": row_count }))
            };
            println!("{}", serde_json::to_string_pretty(&stamped)?);
            Ok(())
        }
    }
}

fn export_cmd(
    mode: &DataMode,
    format: ExportFormat,
    out: &Path,
    rows: usize,
) -> anyhow::Result<()> {
    match mode {
        DataMode::Broker(_) => {
            anyhow::bail!("export is only available in demo mode; omit --admin-url")
        }
        DataMode::Demo => {
            let orders = demo_orders(rows);
            let batch = rows_from_orders(&orders);
            match format {
                ExportFormat::Arrow => {
                    arrow_ipc_roundtrip(&batch, out)?;
                }
                ExportFormat::Parquet => {
                    parquet_roundtrip(&batch, out)?;
                }
            }
            println!("{}", mode.human_header());
            println!("exported {}", out.display());
            Ok(())
        }
    }
}

fn extensions_cmd(mode: &DataMode) -> anyhow::Result<()> {
    println!("{}", mode.human_header());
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
    Ok(())
}

fn policy_check_cmd(mode: &DataMode, tenant: &str) -> anyhow::Result<()> {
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
        tenant: tenant.to_string(),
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
    println!("{}", mode.human_header());
    println!("policy_ok tenant={tenant} epoch={}", store.epoch().0);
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
