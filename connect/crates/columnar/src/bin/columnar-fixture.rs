use connect_columnar::{Cut, Result, Row, Stage};
use std::path::Path;
fn row(i: u64) -> Row {
    let delete = i % 17 == 0;
    Row {
        id: u64::MAX - i,
        order_key: if i % 10 != 0 {
            "hot".into()
        } else {
            format!("order-{i}")
        },
        desk: format!("東京-{}", i / 3000),
        quantity: if delete || i % 13 == 0 {
            None
        } else if i % 2 == 0 {
            Some(i64::MIN + i as i64)
        } else {
            Some(i64::MAX - i as i64)
        },
        delete,
    }
}
fn main() -> Result<()> {
    let dest = std::env::args()
        .nth(1)
        .ok_or("provide a new output directory")?;
    let root = Path::new(&dest);
    std::fs::create_dir(root)?;
    for count in [0, 1_000_000u64] {
        let mut stage = Stage::build(
            &root.join(count.to_string()),
            Cut {
                generation: "fixture-v1".into(),
                offset: count,
            },
            1 << 20,
            (0..count).map(row),
        )?;
        for receipt in stage.required().iter().rev() {
            stage.acknowledge(receipt)?;
        }
        stage.publish()?;
        println!(
            "{}",
            serde_json::json!({"rows":count,"metrics":stage.metrics})
        );
    }
    Ok(())
}
