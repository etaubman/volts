use arrow::array::{Int64Array, StringArray, UInt64Array};
use connect_columnar::*;
use std::{fs, path::PathBuf, sync::Arc, time::Duration};

fn dir(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!("columnar-{label}-{}", std::process::id()))
}
fn cut() -> Cut {
    Cut {
        generation: "g1".into(),
        offset: 42,
    }
}
fn row(n: u64) -> Row {
    Row {
        id: n,
        order_key: format!("key-{n}"),
        desk: format!("d-{}", n / 32),
        quantity: Some(n as i64),
        delete: false,
    }
}
#[test]
fn completion_join_resume_and_cancel() -> Result<()> {
    let root = dir("join");
    let mut stage = Stage::build(&root, cut(), 600000, (0..16000).map(row))?;
    let mut receipts = stage.required();
    assert!(receipts.iter().any(|r| r.group == Some(1)));
    assert!(receipts.iter().any(|r| r.segment == 1));
    receipts.reverse();
    let last = receipts.pop().unwrap();
    for r in &receipts {
        stage.acknowledge(r)?;
        stage.acknowledge(r)?;
    }
    assert!(stage.publish().is_err());
    assert!(!root.join("manifest.json").exists());
    let mut bad = last.clone();
    bad.cut.offset += 1;
    assert!(stage.acknowledge(&bad).is_err());
    stage.acknowledge(&last)?;
    stage.publish()?;
    assert!(stage.publish().is_err());
    stage.publish_as("audit")?;
    assert!(Cursor::open_named(&root, "audit", &cut(), 0, None, Arc::default()).is_ok());
    let usage = Arc::new(Usage::default());
    let mut reader = Cursor::open(&root, &cut(), 7777, Some(vec![0, 2]), usage.clone())?;
    let batch = reader.advance()?.unwrap();
    assert_eq!(batch.num_columns(), 2);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        7777
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        7777
    );
    assert!(usage.current().0 > 0);
    assert_eq!(usage.current().1, 1);
    reader.cancel(Duration::from_secs(1))?;
    assert_eq!(usage.current(), (0, 0));
    let mut reader = Cursor::open(&root, &cut(), 15999, None, usage.clone())?;
    assert_eq!(reader.advance()?.unwrap().num_rows(), 1);
    assert!(reader.advance()?.is_none());
    assert_eq!(usage.current(), (0, 0));
    assert!(Cursor::open(&root, &bad.cut, 0, None, usage).is_err());
    Ok(())
}

#[test]
fn damaged_part_blocks_publication() -> Result<()> {
    for file in ["0.arrow", "0.parquet"] {
        let root = dir(file);
        let mut stage = Stage::build(&root, cut(), 4096, (0..80).map(row))?;
        for part in stage.required() {
            stage.acknowledge(&part)?;
        }
        let path = root.join(file);
        let mut bytes = fs::read(&path)?;
        bytes.pop();
        fs::write(path, bytes)?;
        assert!(stage.publish().is_err());
        assert!(!root.join("manifest.json").exists());
        for name in ["audit", "replay"] {
            assert!(stage.publish_as(name).is_err());
            assert!(!root.join(format!("{name}.json")).exists());
        }
    }
    Ok(())
}

#[test]
fn empty_and_oversize() -> Result<()> {
    let root = dir("empty");
    Stage::build(&root, cut(), 512, [])?.publish()?;
    assert!(Cursor::open(&root, &cut(), 0, None, Arc::default())?
        .advance()?
        .is_none());
    assert!(Stage::build(&dir("oversize"), cut(), 2, [row(0)]).is_err());
    Ok(())
}

#[test]
fn cli_trade_projection() -> Result<()> {
    // Same B, A, deleted C fixture as crates/volts-cli/src/export.rs.
    let root = dir("cli");
    let rows = ["A", "B", "C"].into_iter().enumerate().map(|(i, key)| Row {
        id: i as u64,
        order_key: key.into(),
        desk: "東京".into(),
        quantity: (key != "C").then_some(i64::MIN),
        delete: key == "C",
    });
    let mut stage = Stage::build(&root, cut(), 2048, rows)?;
    for part in stage.required() {
        stage.acknowledge(&part)?;
    }
    stage.publish()?;
    let mut reader = Cursor::open(&root, &cut(), 0, None, Arc::default())?;
    let batch = reader.advance()?.unwrap();
    let keys = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let qty = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let live: Vec<_> = keys
        .iter()
        .zip(qty.iter())
        .filter_map(|(k, q)| Some((k?, q?)))
        .collect();
    assert_eq!(live, [("A", i64::MIN), ("B", i64::MIN)]);
    Ok(())
}
