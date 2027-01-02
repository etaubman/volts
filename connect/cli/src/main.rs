use std::env;
use std::fs;
use std::process::ExitCode;

use connect_contract::{compile_plan, Diagnostic};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("validate") => validate(args.collect(), false),
        Some("inspect") => validate(args.collect(), true),
        _ => {
            eprintln!("usage: volts-connect <validate|inspect> <route.json>...");
            ExitCode::from(2)
        }
    }
}

fn validate(paths: Vec<String>, inspect: bool) -> ExitCode {
    if inspect && paths.len() > 500 {
        eprintln!("inspect supports up to 500 routes");
        return ExitCode::from(2);
    }
    if paths.is_empty() {
        eprintln!("usage: volts-connect <validate|inspect> <route.json>...");
        return ExitCode::from(2);
    }
    let mut inputs = Vec::new();
    for path in &paths {
        match fs::read_to_string(path) {
            Ok(text) => inputs.push((path.clone(), text)),
            Err(err) => {
                eprintln!("{path}: {err}");
                return ExitCode::from(2);
            }
        }
    }
    let borrowed: Vec<(&str, &str)> = inputs
        .iter()
        .map(|(path, text)| (path.as_str(), text.as_str()))
        .collect();
    match compile_plan(&borrowed) {
        Ok(routes) if inspect => {
            let mut summary = Vec::new();
            for route in routes {
                let m = route.manifest;
                if !public_name(&m.id) || !public_name(&m.volts.topic) {
                    eprintln!("unsupported public route ID or topic");
                    return ExitCode::from(1);
                }
                summary.push(serde_json::json!({
                    "id": m.id, "direction": m.direction, "topic": m.volts.topic,
                    "adapter": m.adapter, "profile": m.profile, "signature": route.signature
                }));
            }
            println!(
                "{}",
                serde_json::json!({"inspection": 1, "routes": summary})
            );
            ExitCode::SUCCESS
        }
        Ok(routes) => {
            for route in routes {
                println!("{} {}", route.manifest.id, route.signature);
            }
            ExitCode::SUCCESS
        }
        Err(diagnostics) if inspect => {
            for diagnostic in diagnostics {
                eprintln!("inspection refused: {}", diagnostic.code);
            }
            ExitCode::from(1)
        }
        Err(diagnostics) => {
            for Diagnostic {
                path,
                code,
                message,
            } in diagnostics
            {
                eprintln!("{path}: {code}: {message}");
            }
            ExitCode::from(1)
        }
    }
}

fn public_name(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
