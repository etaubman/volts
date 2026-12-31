use super::{json, read_json, Failure, Format, Result, Value, INPUT};
use std::path::PathBuf;
use volts_schema::manifest::Compiled;

#[derive(clap::Subcommand)]
pub(super) enum Schema {
    /// Validate a manifest and, optionally, a JSON document and its key.
    Validate {
        manifest: PathBuf,
        #[arg(long, requires = "key")]
        record: Option<PathBuf>,
        #[arg(long, requires = "record")]
        key: Option<String>,
    },
    /// Emit deterministic bindings and conformance vectors into a dedicated directory.
    Generate {
        manifest: PathBuf,
        #[arg(long,value_delimiter=',',required=true,value_parser=clap::builder::PossibleValuesParser::new(volts_schema::bindings::LANGUAGES.iter().copied()))]
        lang: Vec<String>,
        #[arg(long)]
        out: PathBuf,
        #[arg(long, conflicts_with = "force")]
        check: bool,
        #[arg(long)]
        force: bool,
    },
    /// Classify changes for writers and consumers. A breaking diff exits 4.
    Diff { old: PathBuf, new: PathBuf },
}

fn load(path: &PathBuf) -> Result<Compiled> {
    use std::io::Read;
    let mut data = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(65537).read_to_end(&mut data))
        .map_err(|_| INPUT)?;
    Compiled::parse(&data).map_err(diagnostic)
}

fn diagnostic(error: volts_schema::SchemaGenerationError) -> Failure {
    eprintln!(
        "{}",
        json!({"code":error.code,"path":error.path,"detail":error.detail})
    );
    Failure(2, "Invalid manifest or record")
}

pub(super) fn run(cmd: &Schema, fmt: &Format) -> Result<()> {
    let result: Value = match cmd {
        Schema::Validate {
            manifest,
            record,
            key,
        } => {
            let compiled = load(manifest)?;
            if let (Some(path), Some(key)) = (record, key) {
                let value = read_json(path)?;
                compiled.validate(key, &value, None).map_err(diagnostic)?;
            }
            compiled.describe()
        }
        Schema::Generate {
            manifest,
            lang,
            out,
            check,
            force,
        } => {
            let files =
                volts_schema::bindings::generate(&load(manifest)?, lang).map_err(|_| INPUT)?;
            install(out, &files, *check, *force)?;
            json!({"checked":check,"files":files.keys().collect::<Vec<_>>()})
        }
        Schema::Diff { old, new } => load(old)?.diff(&load(new)?),
    };
    fmt.print(&result);
    if result["classification"] == "breaking" {
        return Err(Failure(4, "Migration needed"));
    }
    Ok(())
}

const MARKER: &str = ".volts-generated.json";
const UNSAFE: Failure = Failure(
    2,
    "Use a dedicated output directory without links or parent traversal",
);
const DRIFT: Failure = Failure(4, "Generated files differ");
const USER_FILE: Failure = Failure(
    2,
    "Unrecognized or modified output. Review before using --force",
);

fn reject_link(meta: &std::fs::Metadata) -> Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if meta.file_attributes() & 0x400 != 0 {
            return Err(UNSAFE);
        }
    }
    if meta.is_symlink() {
        return Err(UNSAFE);
    }
    Ok(())
}

fn install(
    out: &std::path::Path,
    files: &std::collections::BTreeMap<String, String>,
    check: bool,
    force: bool,
) -> Result<()> {
    use std::fs;
    use std::path::Component;
    if !matches!(out.components().next_back(), Some(Component::Normal(_)))
        || out.components().any(|c| matches!(c, Component::ParentDir))
    {
        return Err(UNSAFE);
    }
    for path in out.ancestors().filter(|a| !a.as_os_str().is_empty()) {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.is_dir() => reject_link(&meta)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(UNSAFE),
        }
    }
    // Validate every destination before creating the first file. Only paths
    // from the compiler are used. Never interpret marker contents as paths.
    let mut existing = std::collections::BTreeMap::new();
    for name in files.keys() {
        let path = out.join(name);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() => {
                reject_link(&meta)?;
                if meta.len() > 8 * 1024 * 1024 {
                    return Err(USER_FILE);
                }
                existing.insert(name.as_str(), fs::read(&path).map_err(|_| INPUT)?);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(UNSAFE),
        }
    }
    let previous = existing
        .get(MARKER)
        .and_then(|data| serde_json::from_slice::<Value>(data).ok());
    if !force && !check {
        if existing.contains_key(MARKER)
            && previous
                .as_ref()
                .is_none_or(|v| v["compiler"] != 1 || !v["files"].is_object())
        {
            return Err(USER_FILE);
        }
        for (&name, bytes) in &existing {
            if name == MARKER {
                continue;
            }
            let data = std::str::from_utf8(bytes).map_err(|_| USER_FILE)?;
            if previous
                .as_ref()
                .is_none_or(|v| v["files"][name] != volts_schema::digest_strings(&[data]))
            {
                return Err(USER_FILE);
            }
        }
    }
    if check
        && previous.as_ref().is_none_or(|v| {
            v["files"]
                .as_object()
                .is_none_or(|m| m.len() + 1 != files.len())
        })
    {
        return Err(DRIFT);
    }
    for (name, body) in files
        .iter()
        .filter(|(n, _)| *n != MARKER)
        .chain(std::iter::once(files.get_key_value(MARKER).unwrap()))
    {
        if existing
            .get(name.as_str())
            .is_some_and(|v| v == body.as_bytes())
        {
            continue;
        }
        if check {
            return Err(DRIFT);
        }
        fs::create_dir_all(out).map_err(|_| INPUT)?;
        use std::io::Write;
        let mut temporary = tempfile::NamedTempFile::new_in(out).map_err(|_| INPUT)?;
        temporary.write_all(body.as_bytes()).map_err(|_| INPUT)?;
        temporary.persist(out.join(name)).map_err(|_| INPUT)?;
    }
    Ok(())
}
