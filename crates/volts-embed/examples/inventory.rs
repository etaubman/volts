//! Offline inventory sample for embedded Volts (X07).
use volts_embed::{VoltsBuilder, VoltsEngine};
use volts_model::{Filter, OrderRow};

fn main() {
    let mut engine: VoltsEngine = VoltsBuilder::default().topic("inventory").build();
    engine.register_filter(
        "working",
        Filter::parse("/status = 'WORKING'").expect("filter"),
    );
    engine.publish_replace(OrderRow {
        key: "SKU-1".into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(10),
    });
    let filter = Filter::parse("/status = 'WORKING'").expect("filter");
    let visible = engine.query_visible(&filter);
    println!("visible_count={}", visible.len());
    println!("checkpoint={}", engine.checkpoint());
    engine.drain_and_shutdown().expect("shutdown");
}
