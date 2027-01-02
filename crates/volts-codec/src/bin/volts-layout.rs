//! Offline operator tool. Inputs are local paths, never URLs or broker handles.
use std::{env, error::Error, fs::File, io::Read, sync::Arc};
use volts_codec::{Codec, Layout};
use volts_schema::manifest::Compiled;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const USAGE: &str =
    "volts-layout MANIFEST [SIDECAR [xml | proto | inspect-sbe FILE | inspect-protobuf FILE]]";

fn read(path: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(65_537).read_to_end(&mut bytes)?;
    if bytes.len() > 65_536 {
        return Err("input exceeds 64 KiB".into());
    }
    Ok(bytes)
}

fn run() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let schema = Arc::new(Compiled::parse(&read(args.first().ok_or(USAGE)?)?)?);
    let Some(sidecar) = args.get(1) else {
        println!("{}", serde_json::to_string_pretty(&schema.describe())?);
        return Ok(());
    };
    let layout = Layout::compile(schema, &read(sidecar)?)?;
    match &args[2..] {
        [] => println!("{}", serde_json::to_string_pretty(&layout.report())?),
        [mode] if mode == "xml" => print!("{}", layout.sbe_xml()?),
        [mode] if mode == "proto" => print!("{}", layout.proto()?),
        [mode, path] => {
            let codec = match mode.as_str() {
                "inspect-sbe" => Codec::Sbe,
                "inspect-protobuf" => Codec::Protobuf,
                _ => return Err(USAGE.into()),
            };
            println!("{}", layout.decode(codec, &read(path)?)?.to_json());
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

fn main() {
    if let Err(err) = run() {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
