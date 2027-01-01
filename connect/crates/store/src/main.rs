use std::env;
use std::process::ExitCode;

use connect_store::{Store, StoreOptions};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    match (args.next().as_deref(), args.next(), args.next()) {
        (Some("inspect"), Some(path), None) => match Store::open(path, StoreOptions::default()) {
            Ok(store) => match store.inspect() {
                Ok(text) => {
                    println!("{text}");
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("{err}");
                    ExitCode::from(1)
                }
            },
            Err(err) => {
                eprintln!("{err}");
                ExitCode::from(1)
            }
        },
        (Some("backup"), Some(src), Some(dest)) => {
            match Store::open(&src, StoreOptions::default()).and_then(|store| store.backup(&dest)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("{err}");
                    ExitCode::from(1)
                }
            }
        }
        _ => {
            eprintln!("usage: connect-store inspect <db> | backup <db> <dest>");
            ExitCode::from(2)
        }
    }
}
