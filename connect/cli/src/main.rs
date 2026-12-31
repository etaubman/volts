use std::env;
use std::fs;
use std::process::ExitCode;

use connect_contract::{compile_plan, Diagnostic};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("validate") => validate(args.collect()),
        _ => {
            eprintln!("usage: volts-connect validate <route.json>...");
            ExitCode::from(2)
        }
    }
}

fn validate(paths: Vec<String>) -> ExitCode {
    if paths.is_empty() {
        eprintln!("usage: volts-connect validate <route.json>...");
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
        Ok(routes) => {
            for route in routes {
                println!("{} {}", route.manifest.id, route.signature);
            }
            ExitCode::SUCCESS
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
