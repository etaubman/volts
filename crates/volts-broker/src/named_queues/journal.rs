//! Dedicated queue WAL. Replaying an accepted event runs the same state
//! transition, including its recorded logical clock and token entropy.
use super::{Event, Ledger, QueueSpec, State};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use volts_storage::{
    checkpoint::sync_dir,
    format::{unwrap_record, wrap_record},
    work_queue::WorkQueueSnapshot,
    WorkQueue,
};

const MAX_EVENT: u64 = 32 * 1024;
const MAX_IMAGE: u64 = 256 * 1024 * 1024;
const ROTATE: u64 = 32 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Image {
    version: u8,
    spec: QueueSpec,
    queue: WorkQueueSnapshot,
    ledger: Ledger,
}

pub(super) struct Journal {
    path: PathBuf,
    file: File,
    length: u64,
    delta_bytes: u64,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "named queue journal failed validation",
    )
}

fn open_append(path: &Path) -> io::Result<File> {
    // This file has a single owner. Use explicit write access for torn-tail
    // truncation, which requires GENERIC_WRITE on Windows.
    let mut file = OpenOptions::new().write(true).read(true).open(path)?;
    file.seek(SeekFrom::End(0))?;
    Ok(file)
}

fn write_frame(file: &mut File, record: &impl Serialize, limit: u64) -> io::Result<u64> {
    let encoded = serde_json::to_vec(record).map_err(|_| invalid())?;
    if encoded.len() as u64 > limit {
        return Err(invalid());
    }
    let frame = wrap_record(&encoded);
    file.write_all(&frame)?;
    file.sync_all()?;
    Ok(frame.len() as u64)
}

impl Journal {
    pub(super) fn bytes(&self) -> u64 {
        self.length
    }
    fn checkpoint(path: &Path, state: &State) -> io::Result<(File, u64)> {
        let temp = path.with_extension("pending");
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut sink = options
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        let data = Image {
            version: 1,
            spec: state.spec.clone(),
            queue: state.engine.snapshot(),
            ledger: state.ledger.clone(),
        };
        let length = write_frame(&mut sink, &data, MAX_IMAGE)?;
        drop(sink);
        std::fs::rename(&temp, path)?;
        sync_dir(path.parent().ok_or_else(invalid)?)?;
        Ok((open_append(path)?, length))
    }

    pub(super) fn open(root: &Path, spec: &QueueSpec) -> io::Result<(Self, State)> {
        let dir = root.join("queues-v1");
        std::fs::create_dir_all(&dir)?;
        sync_dir(root)?;
        let path = dir.join(format!(
            "{}.wal",
            hex::encode(sha2::Sha256::digest(
                serde_json::to_vec(&(&spec.tenant, &spec.name)).map_err(|_| invalid())?
            ))
        ));
        if !path.try_exists()? {
            let state = State {
                spec: spec.clone(),
                engine: WorkQueue::new(spec.config()),
                ledger: Ledger::default(),
            };
            let (file, length) = Self::checkpoint(&path, &state)?;
            return Ok((
                Self {
                    file,
                    path,
                    length,
                    delta_bytes: 0,
                },
                state,
            ));
        }
        let mut file = open_append(&path)?;
        file.rewind()?;
        let end = file.metadata()?.len();
        let mut valid = 0u64;
        let mut image_bytes = 0;
        let mut restored = None;
        while valid < end {
            if end - valid < 4 {
                break;
            }
            let mut prefix = [0; 4];
            file.read_exact(&mut prefix)?;
            let n = u32::from_le_bytes(prefix) as u64;
            let limit = if valid == 0 { MAX_IMAGE } else { MAX_EVENT };
            if n == 0 || n > limit {
                return Err(invalid());
            }
            if end - valid < n + 8 {
                break;
            }
            let mut frame = vec![0; n as usize + 8];
            frame[..4].copy_from_slice(&prefix);
            file.read_exact(&mut frame[4..])?;
            let payload = unwrap_record(&frame).map_err(|_| invalid())?;
            if valid == 0 {
                let image: Image = serde_json::from_slice(payload).map_err(|_| invalid())?;
                if image.spec != *spec || image.version != 1 {
                    return Err(invalid());
                }
                restored = Some(State {
                    spec: spec.clone(),
                    engine: WorkQueue::restore(image.queue, spec.config()),
                    ledger: image.ledger,
                });
                image_bytes = n + 8;
            } else {
                let event: Event = serde_json::from_slice(payload).map_err(|_| invalid())?;
                let state = restored.as_mut().ok_or_else(invalid)?;
                state.apply(&event).map_err(|_| invalid())?;
                if state.ledger.serial != event.serial {
                    return Err(invalid());
                }
            }
            valid += n + 8;
        }
        let state = restored.ok_or_else(invalid)?;
        if valid < end {
            file.set_len(valid)?;
            file.seek(SeekFrom::End(0))?;
            file.sync_all()?;
        }
        Ok((
            Self {
                file,
                path,
                length: valid,
                delta_bytes: valid - image_bytes,
            },
            state,
        ))
    }

    pub(super) fn commit(&mut self, event: &Event, state: &State) -> io::Result<()> {
        if self.delta_bytes >= ROTATE {
            // Include the pending command in the checkpoint before replacing
            // the live file. A crash sees either a whole prior log or the new cut.
            let (file, length) = Self::checkpoint(&self.path, state)?;
            self.file = file;
            self.length = length;
            self.delta_bytes = 0;
        } else {
            let bytes = write_frame(&mut self.file, event, MAX_EVENT)?;
            self.delta_bytes += bytes;
            self.length += bytes;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::named_queues::{Command, Owner};
    use serde_json::json;
    use tempfile::tempdir;

    fn spec() -> QueueSpec {
        QueueSpec {
            name: "tasks".into(),
            tenant: "desk".into(),
            max_jobs: 6,
            max_bytes: 4096,
            max_identities: 12,
            max_attempts: 3,
            max_lease_ms: 5000,
        }
    }
    fn submit() -> Command {
        Command::Enqueue {
            job_id: "sample".into(),
            producer_id: "pub".into(),
            producer_seq: "1".into(),
            payload: json!({"seq":1}),
            receipt: "local-durable".into(),
        }
    }
    fn claim() -> Command {
        Command::Claim {
            max: 1,
            lease_ms: 4500,
        }
    }

    #[test]
    fn image_replacement_and_torn_append_preserve_held_jobs_and_fences() {
        let dir = tempdir().unwrap();
        let path;
        let first;
        let second;
        {
            let mut queue = Owner::open(dir.path(), &spec()).unwrap();
            queue.execute("producer".into(), submit()).unwrap();
            path = queue.log.path.clone();
            queue.log.delta_bytes = ROTATE;
            first = queue.execute("alice".into(), claim()).unwrap();
            assert_eq!(queue.log.delta_bytes, 0);
            assert_eq!(first["jobs"][0]["attempt"], 1);
        }
        let stable = std::fs::metadata(&path).unwrap().len();
        let mut tail = OpenOptions::new().append(true).open(&path).unwrap();
        tail.write_all(&[25, 0, 0, 0, 123, 72]).unwrap();
        drop(tail);
        {
            let mut queue = Owner::open(dir.path(), &spec()).unwrap();
            assert_eq!(queue.log.bytes(), stable);
            second = queue.execute("alice".into(), claim()).unwrap();
            assert_eq!(second["jobs"][0]["attempt"], 2);
            assert_ne!(
                first["jobs"][0]["leaseToken"],
                second["jobs"][0]["leaseToken"]
            );
            assert_eq!(second["jobs"][0]["payload"], json!({"seq":1}));
            queue.log.delta_bytes = ROTATE;
            queue
                .execute(
                    "alice".into(),
                    Command::Complete {
                        job_id: "sample".into(),
                        lease_token: second["jobs"][0]["leaseToken"].as_str().unwrap().into(),
                        result_hash: None,
                    },
                )
                .unwrap();
        }
        let mut queue = Owner::open(dir.path(), &spec()).unwrap();
        assert!(queue.execute("alice".into(), claim()).unwrap()["jobs"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(
            queue.execute("producer".into(), submit()).unwrap()["duplicate"],
            true
        );
        assert_eq!(queue.state.ledger.bytes, 0);
        assert_eq!(queue.state.ledger.retained, 0);
    }

    #[test]
    fn corrupt_complete_frame_and_incompatible_declarations_fail_startup() {
        let root = tempdir().unwrap();
        let path;
        {
            let mut queue = Owner::open(root.path(), &spec()).unwrap();
            queue.execute("producer".into(), submit()).unwrap();
            path = queue.log.path.clone();
        }
        let mut changed = spec();
        changed.max_attempts += 1;
        assert!(Owner::open(root.path(), &changed).is_err());
        let mut bytes = std::fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        assert!(Owner::open(root.path(), &spec()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
}
