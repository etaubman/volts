//! Protobuf, Arrow IPC and Parquet round-trip helpers.

use std::collections::BTreeMap;
use std::path::Path;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use prost::Message;

use volts_views::TradeOrder;

use crate::pb::TradeRow;

/// Project active orders in key order. Security prices require a separate join.
pub fn rows_from_orders(orders: &BTreeMap<String, TradeOrder>) -> Vec<TradeRow> {
    orders
        .values()
        .filter(|o| !o.deleted)
        .map(|o| TradeRow {
            order_key: o.order_key.clone(),
            desk: o.desk.clone(),
            currency: o.currency.clone(),
            instrument_id: o.instrument_id.clone(),
            quantity: o.quantity,
            security_price: None,
        })
        .collect()
}

/// Encode and decode each row separately. The per-row buffer supplies
/// message boundaries without a length prefix on a shared stream.
pub fn protobuf_roundtrip(rows: &[TradeRow]) -> anyhow::Result<Vec<TradeRow>> {
    let mut out = Vec::new();
    for row in rows {
        let mut buf = Vec::new();
        row.encode(&mut buf)?;
        out.push(TradeRow::decode(buf.as_slice())?);
    }
    Ok(out)
}

/// Replace `path` with a two-column Arrow IPC file and read it back.
/// Only the order key and quantity participate in this interchange check.
/// Other fields of the returned rows are empty.
pub fn arrow_ipc_roundtrip(rows: &[TradeRow], path: &Path) -> anyhow::Result<Vec<TradeRow>> {
    let schema = Schema::new(vec![
        Field::new("order_key", DataType::Utf8, false),
        Field::new("quantity", DataType::Int64, false),
    ]);
    let keys: StringArray = rows.iter().map(|r| Some(r.order_key.as_str())).collect();
    let qty: Int64Array = rows.iter().map(|r| Some(r.quantity)).collect();
    let batch = RecordBatch::try_new(
        std::sync::Arc::new(schema.clone()),
        vec![std::sync::Arc::new(keys), std::sync::Arc::new(qty)],
    )?;
    {
        let file = std::fs::File::create(path)?;
        let mut writer = FileWriter::try_new(file, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
    }
    let file = std::fs::File::open(path)?;
    let reader = arrow::ipc::reader::FileReader::try_new(file, None)?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch?;
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("key column"))?;
        let qty = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("qty column"))?;
        for i in 0..batch.num_rows() {
            out.push(TradeRow {
                order_key: keys.value(i).to_string(),
                desk: String::new(),
                currency: String::new(),
                instrument_id: String::new(),
                quantity: qty.value(i),
                security_price: None,
            });
        }
    }
    Ok(out)
}

/// Write and reopen the same key and quantity projection as
/// [`arrow_ipc_roundtrip`]. Closing the writer emits the Parquet footer
/// the reader uses to discover the file’s row groups.
pub fn parquet_roundtrip(rows: &[TradeRow], path: &Path) -> anyhow::Result<Vec<TradeRow>> {
    let schema = Schema::new(vec![
        Field::new("order_key", DataType::Utf8, false),
        Field::new("quantity", DataType::Int64, false),
    ]);
    let keys: StringArray = rows.iter().map(|r| Some(r.order_key.as_str())).collect();
    let qty: Int64Array = rows.iter().map(|r| Some(r.quantity)).collect();
    let batch = RecordBatch::try_new(
        std::sync::Arc::new(schema.clone()),
        vec![std::sync::Arc::new(keys), std::sync::Arc::new(qty)],
    )?;
    {
        let file = std::fs::File::create(path)?;
        let mut writer = ArrowWriter::try_new(file, std::sync::Arc::new(schema), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let reader = builder.build()?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch?;
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("key column"))?;
        let qty = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("qty column"))?;
        for i in 0..batch.num_rows() {
            out.push(TradeRow {
                order_key: keys.value(i).to_string(),
                desk: String::new(),
                currency: String::new(),
                instrument_id: String::new(),
                quantity: qty.value(i),
                security_price: None,
            });
        }
    }
    Ok(out)
}

pub fn digest_rows(rows: &[TradeRow]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for r in rows {
        h.update(r.order_key.as_bytes());
        h.update(r.quantity.to_le_bytes());
    }
    hex::encode(h.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protobuf_preserves_all_live_fields_including_optional_zero_prices() {
        let order = |key: &str, deleted| TradeOrder {
            order_key: key.into(),
            desk: "東京".into(),
            currency: "JPY".into(),
            instrument_id: "I-3".into(),
            quantity: i64::MIN,
            deleted,
        };
        let orders = BTreeMap::from([
            ("B".into(), order("B", false)),
            ("A".into(), order("A", false)),
            ("C".into(), order("C", true)),
        ]);
        let mut rows = rows_from_orders(&orders);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].order_key, "A");
        assert_eq!(rows[1].order_key, "B");
        assert!(rows[0].security_price.is_none());
        rows[1].security_price = Some(0);
        assert_eq!(protobuf_roundtrip(&rows).unwrap(), rows);
        let digest = digest_rows(&rows);
        rows.reverse();
        assert_ne!(digest_rows(&rows), digest);
    }
}
