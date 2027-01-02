//! Admission for the standalone native format. No directory under an R2
//! partition is reused, even if it has no recognized native records.

use super::{header, invalid, NativeJournal, FORMAT_VERSION};
use crate::checkpoint::sync_dir;
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tempfile::{Builder, TempDir};

const SCHEMAS: &str = "topic-schemas-v1.json";
const GUARD: &str = "segment-00000000.log";

/// The directory catalog is immutable. A child holds a clone of the root
/// lock, even if the caller drops the root after distributing the journals.
#[derive(Debug)]
pub struct NativeRoot {
    dir: PathBuf,
    topics: BTreeMap<String, (usize, Vec<u8>)>,
    read_only: bool,
    lock: Arc<Guard>,
}

impl NativeRoot {
    /// Values are canonical identities including generation, profile, schema
    /// and layout fingerprint. Do not use client-controlled path components.
    /// Explicitly activate a new, empty root. An existing catalog is refused.
    pub fn create(dir: &Path, catalog: &BTreeMap<String, String>) -> io::Result<Self> {
        Self::admit(dir, catalog, false, true)
    }

    /// A missing or empty root is always an error, even for a writer.
    pub fn open_existing(
        dir: &Path,
        catalog: &BTreeMap<String, String>,
        read_only: bool,
    ) -> io::Result<Self> {
        Self::admit(dir, catalog, read_only, false)
    }

    fn admit(
        dir: &Path,
        catalog: &BTreeMap<String, String>,
        read_only: bool,
        allow_create: bool,
    ) -> io::Result<Self> {
        if !(1..=10_000).contains(&catalog.len())
            || catalog
                .iter()
                .any(|(k, v)| !(1..=1024).contains(&k.len()) || !(1..=16_384).contains(&v.len()))
        {
            return Err(invalid("invalid native catalog"));
        }
        let manifest = descriptor("catalog", catalog)?;
        let topics = catalog
            .iter()
            .enumerate()
            .map(|(index, (name, id))| {
                Ok((name.clone(), (index, descriptor("topic", (name, id))?)))
            })
            .collect::<io::Result<BTreeMap<_, _>>>()?;
        if let Some(stage) = begin(dir, allow_create)? {
            for (index, topic) in topics.values() {
                let path = stage.path().join(format!("topic-{index:05}"));
                fs::create_dir(&path)?;
                fs::create_dir(path.join("partition.lock"))?;
                initialize_files(&path, topic)?;
            }
            activate(stage.path(), &manifest)?;
            publish(stage, dir)?;
        } else if allow_create {
            return Err(invalid("native creation requires an empty directory"));
        }
        let lock = Arc::new(verify(dir, &manifest)?);
        // Check *all* identities before allowing any active tail repair.
        for (index, topic) in topics.values() {
            verify(&dir.join(format!("topic-{index:05}")), topic)?;
        }
        Ok(Self {
            dir: dir.into(),
            topics,
            read_only,
            lock,
        })
    }

    pub fn journal(&self, topic: &str) -> io::Result<NativeJournal> {
        let (index, manifest) = self
            .topics
            .get(topic)
            .ok_or_else(|| invalid("unregistered native topic"))?;
        let path = self.dir.join(format!("topic-{index:05}"));
        NativeJournal::load(&path, manifest, self.read_only, Some(self.lock.clone()))
    }
}

impl NativeJournal {
    /// Open a self-contained single-topic root. A journal in a multi-topic
    /// root is accessible only through the matching [NativeRoot].
    pub fn open(dir: &Path, identity: &str, read_only: bool) -> io::Result<Self> {
        if !(1..=16_384).contains(&identity.len()) {
            return Err(invalid("invalid native identity"));
        }
        let manifest = descriptor("single", identity)?;
        if let Some(stage) = begin(dir, !read_only)? {
            initialize_files(stage.path(), &manifest)?;
            publish(stage, dir)?;
        }
        Self::load(dir, &manifest, read_only, None)
    }
}

fn descriptor(role: &str, identity: impl serde::Serialize) -> io::Result<Vec<u8>> {
    // Stable field order even when a downstream crate enables serde_json's
    // preserve_order feature. The identity map is sorted before encoding.
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Manifest<'a, T> {
        format: &'static str,
        version: u32,
        minimum_reader: u32,
        role: &'a str,
        identity: T,
    }
    let manifest = serde_json::to_vec(&Manifest {
        format: "volts-native",
        version: FORMAT_VERSION,
        minimum_reader: FORMAT_VERSION,
        role,
        identity,
    })?;
    if manifest.len() > 16 * 1024 * 1024 {
        return Err(invalid("native catalog exceeds 16 MiB"));
    }
    Ok(manifest)
}

fn initialize_files(dir: &Path, manifest: &[u8]) -> io::Result<()> {
    let id = Sha256::digest(manifest).into();
    create(&dir.join(super::FRONTIER), &header(b"VNFR", &id, [0; 3]))?;
    create(
        &dir.join(super::wal_name(1)),
        &header(b"VNWL", &id, [1, 0, 0]),
    )?;
    activate(dir, manifest)
}

// Three independent old-reader barriers: the legacy broker needs a regular
// partition.lock, the embedded runtime compares SCHEMAS, and the legacy
// partition reader checks the VLOG version on a nonempty segment. In
// particular, the guard must be longer than the 48-byte R2 header.
fn activate(dir: &Path, manifest: &[u8]) -> io::Result<()> {
    let guard = header(b"VLOG", &Sha256::digest(manifest).into(), [0; 3]);
    create(&dir.join(GUARD), &guard)?;
    create(&dir.join(SCHEMAS), manifest)?;
    sync_dir(dir)
}

fn create(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create_new(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn parent(dir: &Path) -> &Path {
    dir.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

// The entire catalog, every segment and all old-reader guards are durable
// in a sibling staging directory before the target name becomes visible.
fn begin(dir: &Path, allow_create: bool) -> io::Result<Option<TempDir>> {
    check_dirs(dir, allow_create)?;
    if !allow_create || dir.read_dir()?.next().transpose()?.is_some() {
        return Ok(None);
    }
    let stage = Builder::new()
        .prefix(".volts-new-")
        .tempdir_in(parent(dir))?;
    fs::create_dir(stage.path().join("partition.lock"))?;
    Ok(Some(stage))
}

fn publish(stage: TempDir, dir: &Path) -> io::Result<()> {
    super::fail(crate::failpoint::FailPoint::BeforeNativeActivation)?;
    // POSIX rename replaces an empty target. If any writer won the
    // activation race and populated it first, this must fail.
    fs::rename(stage.path(), dir)?;
    let _ = stage.keep();
    sync_dir(parent(dir))?;
    super::fail(crate::failpoint::FailPoint::AfterNativeActivation)
}

// Native roots are provisioned in operator-owned directories. Reject links
// at every level, including the final file, instead of canonicalizing them.
fn check_dirs(dir: &Path, create: bool) -> io::Result<()> {
    let mut path = PathBuf::new();
    for component in dir.components() {
        if component == Component::ParentDir {
            return Err(invalid("native path cannot contain .."));
        }
        path.push(component);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_dir() => (),
            Ok(_) => return Err(invalid("expected native directory without symlinks")),
            Err(e) if create && e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&path)?;
                sync_dir(parent(&path))?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub(super) fn regular(path: &Path) -> io::Result<File> {
    if !fs::symlink_metadata(path)?.file_type().is_file() {
        return Err(invalid("expected regular native file without symlinks"));
    }
    File::open(path)
}

fn compare(mut file: &File, expected: &[u8]) -> io::Result<()> {
    let mut actual = vec![0; expected.len()];
    if file.metadata()?.len() != expected.len() as u64
        || file.read_exact(&mut actual).is_err()
        || actual != expected
    {
        return Err(invalid("native catalog or reader floor mismatch"));
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct Guard(File);

impl Drop for Guard {
    fn drop(&mut self) {
        // Do not leave the lease held by a descriptor inherited between
        // fork and exec on another thread. Close remains the crash fallback.
        let _ = FileExt::unlock(&self.0);
    }
}

pub(super) fn verify(dir: &Path, manifest: &[u8]) -> io::Result<Guard> {
    check_dirs(&dir.join("partition.lock"), false)?;
    for entry in dir.read_dir()? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_symlink() {
            return Err(invalid("symlink in native root"));
        }
        // The broker may persist revocations alongside the catalog. It must
        // never open a device or block on a FIFO at either auth path.
        if !kind.is_file()
            && matches!(
                entry.file_name().to_str(),
                Some("auth_state.json" | "auth_state.json.tmp")
            )
        {
            return Err(invalid("expected regular native auth state"));
        }
    }
    let lock = regular(&dir.join(GUARD))?;
    FileExt::try_lock_exclusive(&lock)?;
    compare(
        &lock,
        &header(b"VLOG", &Sha256::digest(manifest).into(), [0; 3]),
    )?;
    compare(&regular(&dir.join(SCHEMAS))?, manifest)?;
    Ok(Guard(lock))
}
