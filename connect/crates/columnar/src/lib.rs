//! Spill a cut to paired immutable Arrow IPC and Parquet files.
//! Ordinals are zero-based stream positions, independent of event IDs.
use arrow::{
    array::{BooleanArray, Int64Array, StringArray, StringDictionaryBuilder, UInt64Array},
    datatypes::{DataType, Field, Int32Type, Schema},
    ipc::{reader::FileReader, writer::FileWriter},
    record_batch::RecordBatch,
};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    file::properties::WriterProperties,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub const GROUP: usize = 4096;
#[derive(Clone, Debug)]
pub struct Row {
    pub id: u64,
    pub order_key: String,
    pub desk: String,
    pub quantity: Option<i64>,
    pub delete: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cut {
    pub generation: String,
    pub offset: u64,
}

fn schema(cut: &Cut, first: u64) -> Schema {
    Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("order_key", DataType::Utf8, false),
            Field::new("quantity", DataType::Int64, true),
            Field::new("delete", DataType::Boolean, false),
            Field::new(
                "desk",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ],
        HashMap::from([
            ("connect.version".into(), "1".into()),
            ("connect.generation".into(), cut.generation.clone()),
            ("connect.cut".into(), cut.offset.to_string()),
            ("connect.first".into(), first.to_string()),
        ]),
    )
}

fn convert(rows: &[Row], cut: &Cut, first: u64) -> Result<RecordBatch> {
    let mut desk = StringDictionaryBuilder::<Int32Type>::new();
    for row in rows {
        desk.append(&row.desk)?;
    }
    Ok(RecordBatch::try_new(
        Arc::new(schema(cut, first)),
        vec![
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.order_key),
            )),
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.quantity))),
            Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.delete)))),
            Arc::new(desk.finish()),
        ],
    )?)
}
fn sha(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut state = Sha256::new();
    let mut buf = [0; 32768];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        state.update(&buf[..n]);
    }
    Ok(hex::encode(state.finalize()))
}

#[derive(Debug, Serialize, Deserialize)]
struct Segment {
    first: u64,
    rows: u64,
    ipc: String,
    parquet: String,
    groups: Vec<u64>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    version: u32,
    cut: Cut,
    rows: u64,
    segments: Vec<Segment>,
}
#[derive(Debug, Default, Serialize)]
pub struct Metrics {
    pub conversion_ns: u128,
    pub spill_ns: u128,
    pub peak_arrow_bytes: usize,
    pub peak_input_bytes: usize,
}

fn paths(root: &Path, index: usize) -> (PathBuf, PathBuf) {
    (
        root.join(format!("{index}.arrow")),
        root.join(format!("{index}.parquet")),
    )
}
impl Segment {
    fn check(&self, root: &Path, index: usize, cut: &Cut) -> Result<()> {
        let (ipc, pq) = paths(root, index);
        if sha(&ipc)? != self.ipc || sha(&pq)? != self.parquet {
            return Err("segment checksum mismatch".into());
        }
        let expected = schema(cut, self.first);
        let mut reader = FileReader::try_new(File::open(ipc)?, None)?;
        if reader.schema().as_ref() != &expected
            || reader.num_batches() != 1
            || reader.next().ok_or("empty IPC")??.num_rows() as u64 != self.rows
        {
            return Err("IPC footer mismatch".into());
        }
        let parquet = ParquetRecordBatchReaderBuilder::try_new(File::open(pq)?)?;
        let groups: Vec<_> = parquet
            .metadata()
            .row_groups()
            .iter()
            .map(|g| g.num_rows() as u64)
            .collect();
        if parquet.schema().as_ref() != &expected
            || groups != self.groups
            || groups.iter().sum::<u64>() != self.rows
        {
            return Err("Parquet footer mismatch".into());
        }
        Ok(())
    }
}
impl Manifest {
    fn check(&self, root: &Path) -> Result<()> {
        if self.version != 1 || self.cut.generation.is_empty() {
            return Err("unsupported snapshot".into());
        }
        let mut next = 0;
        for (i, segment) in self.segments.iter().enumerate() {
            if segment.first != next || segment.rows == 0 {
                return Err("noncontiguous segment".into());
            }
            segment.check(root, i, &self.cut)?;
            next += segment.rows;
        }
        if self.rows != next {
            return Err("incomplete manifest".into());
        }
        Ok(())
    }
}

/// A receipt binds a completed part to its original bytes and cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub segment: usize,
    pub group: Option<usize>,
    pub digest: String,
    pub cut: Cut,
}
pub struct Stage {
    root: PathBuf,
    manifest: Manifest,
    completed: BTreeSet<(usize, Option<usize>)>,
    pub metrics: Metrics,
}
impl Stage {
    pub fn build(
        root: &Path,
        cut: Cut,
        budget: usize,
        rows: impl IntoIterator<Item = Row>,
    ) -> Result<Self> {
        if cut.generation.is_empty() || budget == 0 || budget > i32::MAX as usize {
            return Err("invalid cut or byte limit".into());
        }
        fs::create_dir(root)?;
        let mut stage = Self {
            root: root.into(),
            manifest: Manifest {
                version: 1,
                cut,
                rows: 0,
                segments: Vec::new(),
            },
            completed: BTreeSet::new(),
            metrics: Metrics::default(),
        };
        let mut chunk = Vec::new();
        let mut bytes = 0;
        for row in rows {
            let cost = std::mem::size_of::<Row>() + row.order_key.capacity() + row.desk.capacity();
            if row.order_key.is_empty() || row.delete && row.quantity.is_some() || cost > budget {
                return Err("invalid or oversized row".into());
            }
            if bytes + cost > budget {
                stage.spill(&chunk)?;
                chunk.clear();
                bytes = 0;
            }
            bytes += cost;
            stage.metrics.peak_input_bytes = stage.metrics.peak_input_bytes.max(bytes);
            chunk.push(row);
        }
        if !chunk.is_empty() {
            stage.spill(&chunk)?;
        }
        Ok(stage)
    }

    fn spill(&mut self, rows: &[Row]) -> Result<()> {
        let first = self.manifest.rows;
        let start = Instant::now();
        let batch = convert(rows, &self.manifest.cut, first)?;
        self.metrics.conversion_ns += start.elapsed().as_nanos();
        self.metrics.peak_arrow_bytes = self
            .metrics
            .peak_arrow_bytes
            .max(batch.get_array_memory_size());
        let start = Instant::now();
        let (ipc, pq) = paths(&self.root, self.manifest.segments.len());
        let schema = batch.schema();
        let output = File::create_new(&ipc)?;
        let mut writer = FileWriter::try_new(&output, &schema)?;
        writer.write(&batch)?;
        writer.finish()?;
        output.sync_all()?;
        let output = File::create_new(&pq)?;
        // Some clients project only Parquet key/value metadata on read.
        let metadata = schema
            .metadata()
            .iter()
            .map(|(k, v)| parquet::format::KeyValue::new(k.clone(), v.clone()))
            .collect();
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(metadata))
            .set_max_row_group_size(GROUP)
            .build();
        let mut writer = ArrowWriter::try_new(&output, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        output.sync_all()?;
        self.manifest.segments.push(Segment {
            first,
            rows: rows.len() as u64,
            ipc: sha(&ipc)?,
            parquet: sha(&pq)?,
            groups: rows.chunks(GROUP).map(|g| g.len() as u64).collect(),
        });
        self.manifest.rows += rows.len() as u64;
        self.metrics.spill_ns += start.elapsed().as_nanos();
        Ok(())
    }

    pub fn required(&self) -> Vec<Receipt> {
        let mut out = Vec::new();
        for (i, s) in self.manifest.segments.iter().enumerate() {
            out.push(Receipt {
                segment: i,
                group: None,
                digest: s.ipc.clone(),
                cut: self.manifest.cut.clone(),
            });
            for group in 0..s.groups.len() {
                out.push(Receipt {
                    segment: i,
                    group: Some(group),
                    digest: s.parquet.clone(),
                    cut: self.manifest.cut.clone(),
                });
            }
        }
        out
    }
    pub fn acknowledge(&mut self, r: &Receipt) -> Result<()> {
        if r.cut != self.manifest.cut {
            return Err("wrong cut".into());
        }
        let s = self
            .manifest
            .segments
            .get(r.segment)
            .ok_or("unknown segment")?;
        match r.group {
            None if r.digest == s.ipc => {}
            Some(g) if g < s.groups.len() && r.digest == s.parquet => {}
            _ => return Err("unknown or mismatched part".into()),
        }
        self.completed.insert((r.segment, r.group));
        Ok(())
    }

    pub fn publish(&self) -> Result<()> {
        self.publish_as("manifest")
    }

    /// Validate all shared inputs immediately before publishing each dependent manifest.
    pub fn publish_as(&self, name: &str) -> Result<()> {
        let dest = manifest_path(&self.root, name)?;
        if dest.try_exists()? {
            return Err("manifest already published".into());
        }
        if self.required().len() != self.completed.len() {
            return Err("outstanding parts".into());
        }
        self.manifest.check(&self.root)?;
        let tmp = dest.with_extension("pending");
        let mut file = File::create_new(&tmp)?;
        serde_json::to_writer(&mut file, &self.manifest)?;
        file.sync_all()?;
        File::open(&self.root)?.sync_all()?;
        fs::hard_link(&tmp, dest)?;
        fs::remove_file(tmp)?;
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

fn manifest_path(root: &Path, name: &str) -> Result<PathBuf> {
    if name.is_empty()
        || name.len() > 96
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid manifest name".into());
    }
    Ok(root.join(format!("{name}.json")))
}

/// Only the cursor owns the current batch. Consumers borrow it until advance.
/// Explicit Arrow clones held by the consumer are outside the cursor budget.
#[derive(Default)]
pub struct Usage {
    bytes: AtomicUsize,
    pins: AtomicUsize,
}
impl Usage {
    pub fn current(&self) -> (usize, usize) {
        (
            self.bytes.load(Ordering::SeqCst),
            self.pins.load(Ordering::SeqCst),
        )
    }
}
pub struct Cursor {
    root: PathBuf,
    manifest: Manifest,
    next: u64,
    batch: Option<RecordBatch>,
    usage: Arc<Usage>,
    projection: Option<Vec<usize>>,
}
impl Cursor {
    pub fn open(
        root: &Path,
        cut: &Cut,
        ordinal: u64,
        projection: Option<Vec<usize>>,
        usage: Arc<Usage>,
    ) -> Result<Self> {
        Self::open_named(root, "manifest", cut, ordinal, projection, usage)
    }
    pub fn open_named(
        root: &Path,
        name: &str,
        cut: &Cut,
        ordinal: u64,
        projection: Option<Vec<usize>>,
        usage: Arc<Usage>,
    ) -> Result<Self> {
        let manifest: Manifest = serde_json::from_reader(File::open(manifest_path(root, name)?)?)?;
        if &manifest.cut != cut
            || ordinal > manifest.rows
            || projection
                .as_ref()
                .is_some_and(|p| p.is_empty() || p.iter().any(|i| *i >= 5))
        {
            return Err("invalid resume".into());
        }
        manifest.check(root)?;
        Ok(Self {
            root: root.into(),
            manifest,
            next: ordinal,
            batch: None,
            usage,
            projection,
        })
    }
    fn release(&mut self) {
        if let Some(batch) = self.batch.take() {
            let bytes = batch.get_array_memory_size();
            drop(batch);
            self.usage.bytes.fetch_sub(bytes, Ordering::SeqCst);
            self.usage.pins.fetch_sub(1, Ordering::SeqCst);
        }
    }
    pub fn advance(&mut self) -> Result<Option<&RecordBatch>> {
        self.release();
        let i = self
            .manifest
            .segments
            .partition_point(|s| s.first + s.rows <= self.next);
        let Some(s) = self.manifest.segments.get(i) else {
            return Ok(None);
        };
        let path = paths(&self.root, i).0;
        if sha(&path)? != s.ipc {
            return Err("changed segment".into());
        }
        let mut reader = FileReader::try_new(File::open(path)?, self.projection.clone())?;
        let offset = (self.next - s.first) as usize;
        let batch = reader
            .next()
            .ok_or("missing batch")??
            .slice(offset, s.rows as usize - offset);
        self.next = s.first + s.rows;
        self.usage
            .bytes
            .fetch_add(batch.get_array_memory_size(), Ordering::SeqCst);
        self.usage.pins.fetch_add(1, Ordering::SeqCst);
        self.batch = Some(batch);
        Ok(self.batch.as_ref())
    }
    pub fn cancel(mut self, deadline: Duration) -> Result<()> {
        let start = Instant::now();
        self.release();
        if start.elapsed() > deadline {
            return Err("drain timeout".into());
        }
        Ok(())
    }
}
impl Drop for Cursor {
    fn drop(&mut self) {
        self.release();
    }
}
