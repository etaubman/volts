use std::env;
use std::process::ExitCode;

use connect_control::{ControlConfig, ControlPlane};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("status") => {
            let plane = ControlPlane::new(ControlConfig::default()).expect("control plane");
            println!(
                "livez={} ready={:?} mutations=off bind={}",
                plane.livez(),
                plane.readyz(),
                ControlConfig::default().bind
            );
            ExitCode::SUCCESS
        }
        Some("validate") => match args.next() {
            Some(path) => match std::fs::read_to_string(&path) {
                Ok(text) => match connect_control::validate_route(&text) {
                    Ok(signature) => {
                        println!("{signature}");
                        ExitCode::SUCCESS
                    }
                    Err(err) => {
                        eprintln!("{err}");
                        ExitCode::from(1)
                    }
                },
                Err(err) => {
                    eprintln!("{path}: {err}");
                    ExitCode::from(2)
                }
            },
            None => {
                eprintln!("usage: connect-admin validate <route.json>");
                ExitCode::from(2)
            }
        },
        _ => {
            eprintln!("usage: connect-admin status|validate <route.json>");
            ExitCode::from(2)
        }
    }
}
