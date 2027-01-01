//! Nightly Q02. One observer ledger per disposable broker directory.
#[path = "support/node.rs"]
mod node;
use node::{next, send, Broker, Ws};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{net::TcpListener, path::Path, time::Duration};

struct Host {
    _lease: TcpListener,
    port: u16,
    dir: tempfile::TempDir,
}

impl Drop for Host {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.dir.disable_cleanup(true);
            eprintln!("retained failed journal at {}", self.dir.path().display());
        }
    }
}

impl Host {
    fn new() -> Self {
        let bind = |id| TcpListener::bind(("127.0.0.1", node::ports::port(id)));
        for port in (37350..37440).step_by(3) {
            if let Ok(lease) = bind(port) {
                if bind(port + 1).is_ok() && bind(port + 2).is_ok() {
                    return Self {
                        _lease: lease,
                        port,
                        dir: match std::env::var_os("VOLTS_CRASH_EVIDENCE") {
                            Some(parent) => tempfile::tempdir_in(parent).unwrap(),
                            None => tempfile::tempdir().unwrap(),
                        },
                    };
                }
            }
        }
        panic!("no available test ports");
    }

    fn start(&self, boundary: &str) -> Broker {
        Broker::start_with_env(
            "strict writer",
            self.port + 1,
            self.port + 2,
            Some(self.dir.path()),
            &[],
            &[
                ("TOKIO_WORKER_THREADS", "2"),
                ("VOLTS_WAL_SYNC_MODE", "background"),
                ("VOLTS_WAL_SEGMENT_BYTES", "4096"),
                ("VOLTS_TEST_ROOT", self.dir.path().to_str().unwrap()),
                ("VOLTS_TEST_BOUNDARY", boundary),
            ],
        )
    }
}

async fn session(b: &Broker) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(b.ws_url()).await.unwrap();
    send(
        &mut ws,
        &json!({"op":"HELLO","versions":[1],"rid":"h",
        "capabilities":["dx_extensions_v1","strict_receipt"]}),
    )
    .await;
    let v = next(&mut ws).await.unwrap();
    assert_eq!(v["op"], "WELCOME", "{v}");
    assert_eq!(v["generation"], "g1", "{v}");
    assert_eq!(v["extensions"]["strict_receipt"]["floor"], "DURABLE", "{v}");
    ws
}

fn request(topic: &str, seq: u64, pad: usize) -> Value {
    let producer = format!("observer-{topic}");
    json!({"op":"PUBLISH","rid":seq.to_string(),"topic":topic,"key":format!("key-{seq}"),
        "producerId":producer,"producerSeq":seq.to_string(),"receipt":"DURABLE",
        "data":{"topic":topic,"generation":"g1","producer":producer,"seq":seq,"pad":"z".repeat(pad)}})
}

async fn success(ws: &mut Ws, request: &Value, duplicate: bool) {
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&request["data"]).unwrap(),
    ));
    let ack = next(ws).await.expect("strict reply");
    eprintln!(
        "{}",
        json!({
            "case": std::thread::current().name(),
            "generation":request["data"]["generation"], "topic":request["topic"],
            "producer":request["producerId"], "sequence":request["producerSeq"],
            "payloadSha256":digest, "receipt":ack
        })
    );
    assert_eq!(ack["rid"], request["rid"], "{ack}");
    assert_eq!(ack["op"], "ACK", "{ack}");
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    assert_eq!(ack["achieved"], "DURABLE", "{ack}");
    assert_eq!(ack["offset"], request["producerSeq"], "{ack}");
    assert_eq!(
        ack["duplicate"].as_bool().unwrap_or(false),
        duplicate,
        "{ack}"
    );
}

async fn replay(b: &Broker, topic: &str, entries: &[&Value]) {
    let expected: Vec<_> = entries
        .iter()
        .map(|v| (v["key"].as_str().unwrap().to_owned(), v["data"].clone()))
        .collect();
    // A dropped socket may still own its SID until the server processes
    // the disconnect. Each independent observer needs a distinct identity.
    let mut reader = node::session(&b.ws_url()).await;
    let sid = uuid::Uuid::new_v4().to_string();
    send(
        &mut reader,
        &json!({"op":"SUBSCRIBE", "rid":"replay", "topic":topic,
        "sid":sid,"bookmark":"EPOCH"}),
    )
    .await;
    node::expect_log(&mut reader, "REPLAY_END", &expected).await;
}

async fn interrupted(boundary: &str) {
    let host = Host::new();
    let b = host.start(boundary);
    let mut writer = session(&b).await;
    let pending = request("orders", 1, 8);
    send(&mut writer, &pending).await;
    let marker = host.dir.path().join(boundary);
    node::wait_for(Duration::from_secs(10), boundary, || marker.exists());
    let peer = request("independent", 1, 8);
    if boundary == "written" {
        let mut other = session(&b).await;
        send(&mut other, &peer).await;
        success(&mut other, &peer, false).await;
    }
    b.crash();
    // Consume the old socket through EOF, including any buffered early ACK.
    assert!(
        next(&mut writer).await.is_none(),
        "reply escaped before {boundary} kill"
    );
    eprintln!("{boundary} killed before receipt for {pending}");
    let b = host.start("");
    if boundary == "written" {
        replay(&b, "independent", &[&peer]).await;
    }
    let present = boundary != "buffered";
    // Process kill preserves written page cache. This is not a power-loss test.
    if present {
        replay(&b, "orders", &[&pending]).await;
    } else {
        assert_eq!(b.committed("orders"), 0);
    }
    let mut retry = session(&b).await;
    send(&mut retry, &pending).await;
    success(&mut retry, &pending, present).await;
    replay(&b, "orders", &[&pending]).await;
    drop(retry);
    b.stop();
}

#[tokio::test]
async fn q02_05_kill_after_append_before_write() {
    interrupted("buffered").await;
}

#[tokio::test]
async fn q02_06_kill_after_write_while_peer_progresses() {
    interrupted("written").await;
}

#[tokio::test]
async fn q02_07_kill_after_sync_before_receipt() {
    interrupted("synced").await;
}

fn segments(root: &Path) -> usize {
    root.join("partition")
        .read_dir()
        .unwrap()
        .flatten()
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.starts_with("segment-") && name.ends_with(".log")
        })
        .count()
}

#[tokio::test]
async fn q02_08_kill_on_rotation_ack_then_append_and_restart() {
    let host = Host::new();
    let b = host.start("");
    let mut ws = session(&b).await;
    let before = segments(host.dir.path());
    let rotating = request("orders", 1, 8192);
    send(&mut ws, &rotating).await;
    success(&mut ws, &rotating, false).await;
    b.crash();
    assert!(
        segments(host.dir.path()) > before,
        "expected a real segment rotation"
    );
    let b = host.start("");
    replay(&b, "orders", &[&rotating]).await;
    let mut ws = session(&b).await;
    let sentinel = request("orders", 2, 8);
    send(&mut ws, &sentinel).await;
    success(&mut ws, &sentinel, false).await;
    b.crash();
    let b = host.start("");
    replay(&b, "orders", &[&rotating, &sentinel]).await;
    b.stop();
}
