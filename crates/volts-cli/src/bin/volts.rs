//! Application commands. Console/admin operations live in the legacy volts-cli binary.
#[path = "application/dev.rs"]
mod dev;
#[path = "application/plan.rs"]
mod plan;
#[path = "application/schema.rs"]
mod schema;
#[path = "application/session.rs"]
mod session;
#[path = "application/stream.rs"]
mod stream;

use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};
use session::Session;
use std::{path::PathBuf, process::ExitCode, time::Duration};

#[derive(Parser)]
#[command(version, about = "Volts application client and local development")]
struct Cli {
    #[arg(long, global = true, conflicts_with = "profile")]
    endpoint: Option<String>,
    #[arg(long, global = true, conflicts_with = "endpoint")]
    profile: Option<String>,
    #[arg(long, global = true, requires = "profile")]
    profiles_file: Option<PathBuf>,
    #[arg(long, global = true)]
    token_env: Option<String>,
    #[arg(long, global = true, value_enum, default_value = "json")]
    format: Format,
    /// Operation deadline in milliseconds. For watch this bounds the entire stream.
    #[arg(long,global=true,default_value_t=10000,value_parser=clap::value_parser!(u64).range(1..=300000))]
    deadline_ms: u64,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, ValueEnum)]
enum Format {
    Table,
    Json,
    Jsonl,
}
impl Format {
    fn print(&self, v: &Value) {
        if matches!(self, Self::Table) {
            if let Some(fields) = v.as_object() {
                for (name, value) in fields {
                    println!("{name:18} {value}");
                }
                return;
            }
        }
        println!("{v}");
    }
}

#[derive(Subcommand)]
enum Command {
    /// Scaffold an empty directory.
    Init {
        directory: PathBuf,
        #[arg(long, default_value="starter", value_parser=["starter", "trading"])]
        template: String,
    },
    /// Run an isolated broker until Ctrl-C or a newline on standard input.
    Dev {
        #[arg(long, default_value = "volts.yaml")]
        config: PathBuf,
        #[arg(long)]
        stop_on_input: bool,
    },
    Get {
        topic: String,
        key: String,
    },
    #[command(subcommand)]
    Topic(Topic),
    /// Manage local application schemas.
    #[command(subcommand)]
    Schema(schema::Schema),
    /// Read a consistent cut. Fail on overflow.
    Query {
        #[command(flatten)]
        query: plan::Query,
        #[arg(long,default_value_t=256,value_parser=clap::value_parser!(u32).range(1..=256))]
        page_size: u32,
        #[arg(long,default_value_t=10000,value_parser=clap::value_parser!(u32).range(1..=100000))]
        max_rows: u32,
    },
    Explain(plan::Query),
    /// Print a snapshot and live frames. Standard output is non-durable.
    Watch {
        #[command(flatten)]
        query: plan::Query,
        #[arg(long, conflicts_with = "stream")]
        limit: Option<u32>,
        #[arg(long)]
        snapshot_only: bool,
        #[command(flatten)]
        stream_options: stream::Options,
    },
    /// Print a bounded sorted viewport. Repeat --move for subsequent offsets.
    Viewport {
        #[command(flatten)]
        query: plan::Query,
        #[arg(long,default_value_t=80,value_parser=clap::value_parser!(u32).range(1..=256))]
        limit: u32,
        #[arg(long = "move")]
        move_to: Vec<u32>,
    },
    /// Read changes in (after, through] for one generation.
    Replay {
        topic: String,
        #[arg(long)]
        after: u64,
        #[arg(long)]
        through: u64,
        #[arg(long)]
        generation: String,
    },
    Inspect,
    Doctor,
    /// Publish one object. Use @path to read JSON from disk.
    Publish {
        topic: String,
        key: String,
        #[arg(long)]
        data: String,
        #[arg(long)]
        if_absent: bool,
        #[arg(long, requires = "producer_seq")]
        producer_id: Option<String>,
        #[arg(long,requires="producer_id",value_parser=clap::value_parser!(u64).range(1..))]
        producer_seq: Option<u64>,
        #[arg(long, value_enum, default_value = "memory")]
        guarantee: Guarantee,
    },
    /// Publish an array of {key,data} objects, one receipt per item.
    Batch {
        topic: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long, value_enum, default_value = "memory")]
        guarantee: Guarantee,
    },
}

#[derive(Subcommand)]
enum Topic {
    Describe { topic: String },
    List,
}

#[derive(Clone, Copy, ValueEnum)]
enum Guarantee {
    Memory,
    Journaled,
    LocalDurable,
}

#[derive(Debug)]
struct Failure(u8, &'static str);
const INPUT: Failure = Failure(2, "Invalid command, input or profile");
const DENIED: Failure = Failure(3, "Application access denied");
const REJECTED: Failure = Failure(4, "Request rejected");
const UNKNOWN: Failure = Failure(5, "Write outcome unknown or requested receipt unavailable");
const OFFLINE: Failure = Failure(6, "Connection unavailable or deadline exceeded");
const STALE: Failure = Failure(7, "Stream stale or range unavailable");
type Result<T> = std::result::Result<T, Failure>;

fn read_json(file: &std::path::Path) -> Result<Value> {
    use std::io::Read;
    let mut buf = Vec::new();
    std::fs::File::open(file)
        .map_err(|_| INPUT)?
        .take(1048577)
        .read_to_end(&mut buf)
        .map_err(|_| INPUT)?;
    if buf.len() > 1048576 {
        return Err(INPUT);
    }
    serde_json::from_slice(&buf).map_err(|_| INPUT)
}

fn writes(command: &Command) -> Result<(Guarantee, Vec<Value>)> {
    let (topic, guarantee, items) = match command {
        Command::Publish {
            topic,
            key,
            data,
            producer_id,
            producer_seq,
            guarantee,
            if_absent,
        } => {
            let data = if let Some(file) = data.strip_prefix('@') {
                read_json(file.as_ref())?
            } else {
                serde_json::from_str(data).map_err(|_| INPUT)?
            };
            let mut item = json!({"key":key,"data":data});
            if *if_absent {
                item["ifAbsent"] = json!(true)
            }
            if let (Some(id), Some(seq)) = (producer_id, producer_seq) {
                if id.is_empty() {
                    return Err(INPUT);
                }
                item["producerId"] = json!(id);
                item["producerSeq"] = json!(seq.to_string());
            }
            (topic, *guarantee, vec![item])
        }
        Command::Batch {
            topic,
            file,
            guarantee,
        } => {
            let Value::Array(items) = read_json(file)? else {
                return Err(INPUT);
            };
            (topic, *guarantee, items)
        }
        _ => return Ok((Guarantee::Memory, Vec::new())),
    };
    if items.is_empty() || items.len() > 256 {
        return Err(INPUT);
    }
    let mut frames = Vec::new();
    for (index, item) in items.into_iter().enumerate() {
        let key = item["key"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or(INPUT)?;
        if !item["data"].is_object()
            || (matches!(command, Command::Batch { .. })
                && !item.as_object().is_some_and(|m| {
                    m.keys()
                        .all(|k| matches!(k.as_str(), "key" | "data" | "ifAbsent"))
                }))
        {
            return Err(INPUT);
        }
        let mut frame = json!({"op":"PUBLISH","topic":topic,"rid":index.to_string(),"key":key,"data":item["data"]});
        if let Some(flag) = item.get("ifAbsent") {
            if flag != true {
                return Err(INPUT);
            }
            frame["ifAbsent"] = json!(true);
        }
        if item.get("producerId").is_some() {
            frame["producerId"] = item["producerId"].clone();
            frame["producerSeq"] = item["producerSeq"].clone();
        }
        if matches!(guarantee, Guarantee::LocalDurable) {
            frame["receipt"] = json!("DURABLE");
        }
        frames.push(frame);
    }
    Ok((guarantee, frames))
}

async fn run(cli: &Cli) -> Result<()> {
    use Command::*;
    if matches!(cli.command, Init { .. } | Dev { .. })
        && (cli.endpoint.is_some() || cli.profile.is_some() || cli.token_env.is_some())
    {
        return Err(INPUT);
    }
    match &cli.command {
        Schema(command) => return schema::run(command, &cli.format),
        Init {
            directory,
            template,
        } => return dev::init(directory, template, &cli.format),
        Dev {
            config,
            stop_on_input,
        } => return dev::start(config, *stop_on_input, &cli.format).await,
        Topic(crate::Topic::List) => {
            return Err(Failure(4, "Authorized topic catalog unsupported"))
        }
        _ => {}
    }
    let (guarantee, frames) = writes(&cli.command)?;
    let wait = Duration::from_millis(cli.deadline_ms);
    let (endpoint, token) = session::settings(cli)?;
    let mut session = tokio::time::timeout(wait, Session::open(&endpoint, token, guarantee))
        .await
        .map_err(|_| OFFLINE)??;
    for (i, frame) in frames.iter().enumerate() {
        let result = tokio::select! {
            reply=tokio::time::timeout(wait,session.publish(frame,guarantee))=>reply.unwrap_or(Err(UNKNOWN)),
            _=tokio::signal::ctrl_c()=>Err(UNKNOWN),
        };
        match result {
            Ok(ack) => cli.format.print(&ack),
            Err(error) if i > 0 => {
                eprintln!("Stopped at item {}. {}", i + 1, error.1);
                return Err(Failure(8, "Partial batch"));
            }
            Err(error) => return Err(error),
        }
    }
    let read = async {
        let request = match &cli.command {
            Inspect | Doctor => {
                let mut diagnostics = json!({"op":"INSPECT","version":env!("CARGO_PKG_VERSION"),"extensions":session.welcome["extensions"],"role":session.welcome["role"]});
                if matches!(cli.command, Doctor) {
                    diagnostics["ready"] = json!(true);
                    diagnostics["localTimeMs"] = json!(std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_err(|_| OFFLINE)?
                        .as_millis());
                }
                cli.format.print(&diagnostics);
                return Ok(());
            }
            Topic(crate::Topic::Describe { topic }) => json!({"op":"DESCRIBE_TOPIC","topic":topic}),
            Get { topic, key } => json!({"op":"GET","topic":topic,"key":key}),
            Explain(args) => args.request("EXPLAIN_QUERY")?,
            Query {
                query,
                page_size,
                max_rows,
            } => {
                return session
                    .pages(query, *page_size, *max_rows, &cli.format)
                    .await
            }
            Watch {
                query,
                limit,
                snapshot_only,
                stream_options,
            } => {
                if stream_options.stream {
                    if !matches!(cli.format, Format::Jsonl) || cli.endpoint.is_none() {
                        return Err(INPUT);
                    }
                    return stream::run(
                        &mut session,
                        &endpoint,
                        query,
                        *snapshot_only,
                        stream_options,
                    )
                    .await;
                }
                return session
                    .watch(
                        query,
                        limit.unwrap_or(100),
                        *snapshot_only,
                        &[],
                        &cli.format,
                    )
                    .await;
            }
            Viewport {
                query,
                limit,
                move_to,
            } => {
                return session
                    .watch(query, *limit, true, move_to, &cli.format)
                    .await
            }
            Replay {
                topic,
                after,
                through,
                generation,
            } => {
                return session
                    .replay(topic, *after, *through, generation, &cli.format)
                    .await
            }
            _ => return Ok(()),
        };
        cli.format.print(&session.request(request).await?);
        Ok(())
    };
    tokio::select! {
        reply=tokio::time::timeout(wait,read)=>reply.map_err(|_|OFFLINE)?,
        _=tokio::signal::ctrl_c()=>Err(Failure(130,"Cancelled")),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Cli::parse();
    match run(&args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure(code, message)) => {
            eprintln!("{message}");
            ExitCode::from(code)
        }
    }
}
