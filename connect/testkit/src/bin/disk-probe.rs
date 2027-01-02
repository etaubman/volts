//! For an isolated, disposable tmpfs supplied by the Docker fixture only.
use connect_runtime::{persist_intent, Record};
use connect_store::{Store, StoreOptions};
use std::{fs, io::Write, path::Path};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mount = fs::read_to_string("/proc/mounts")?;
    let bounded = mount.lines().any(|line| {
        let fields: Vec<_> = line.split_whitespace().collect();
        fields.get(1) == Some(&"/disk-lab")
            && fields.get(2) == Some(&"tmpfs")
            && fields[3].split(',').any(|v| v == "size=4096k")
    });
    if !bounded {
        return Err("requires a private 4 MiB tmpfs at /disk-lab".into());
    }
    let root = Path::new("/disk-lab");
    let db = root.join("inbox.sqlite");
    let mut store = Store::open(&db, StoreOptions::default())?;
    store.create_route("route", "generation", "cfg")?;
    let mut record = Record {
        lane: "orders".into(),
        key: "order".into(),
        bytes: vec![42; 16384],
        poison: false,
        ordinal: 1,
    };
    assert_eq!(
        persist_intent(&mut store, "route", "generation", "orders", &record, 1)?,
        1
    );
    let path = root.join("pressure");
    let mut file = fs::File::create_new(&path)?;
    let mut full = false;
    for _ in 0..1025 {
        if let Err(e) = file.write_all(&[0; 4096]) {
            if e.raw_os_error() != Some(28) {
                return Err(e.into());
            }
            full = true;
            break;
        }
    }
    assert!(full);
    record.ordinal = 2;
    let error =
        persist_intent(&mut store, "route", "generation", "orders", &record, 1).unwrap_err();
    assert!(
        error.to_string().contains("full"),
        "unexpected failure: {error}"
    );
    drop(file);
    fs::remove_file(&path)?;
    drop(store);
    let mut store = Store::open(&db, StoreOptions::default())?;
    assert_eq!(
        store.lane_progress("route", "generation", "orders")?,
        (1, 0)
    );
    assert_eq!(store.unresolved("route", "generation", "orders")?, [1]);
    assert_eq!(
        persist_intent(&mut store, "route", "generation", "orders", &record, 1)?,
        2
    );
    println!("ENOSPC rejected intent 2. Reopen preserved unresolved 1. Retry admitted 2.");
    Ok(())
}
