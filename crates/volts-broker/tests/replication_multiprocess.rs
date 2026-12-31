//! Primary → replica WAL shipping across processes: catch-up, live streaming, read-only
//! replica, manual and automatic promotion, and the promoted replica's durability.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[path = "support/ports.rs"]
mod ports;

type WsRead = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;
type WsWrite = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;

fn broker_exe() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_volts-broker"))
}

struct Broker {
    child: Child,
    ws_port: u16,
    admin_port: u16,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    fn spawn(data_dir: &Path, ws_port: u16, admin_port: u16, extra: &[&str]) -> Self {
        Self::spawn_env(data_dir, ws_port, admin_port, extra, &[])
    }

    fn spawn_env(
        data_dir: &Path,
        ws_port: u16,
        admin_port: u16,
        extra: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        let (ws_port, admin_port) = (ports::port(ws_port), ports::port(admin_port));
        let child = Command::new(broker_exe())
            .envs(env.iter().copied())
            .arg("--ws-bind")
            .arg(format!("127.0.0.1:{ws_port}"))
            .arg("--admin-bind")
            .arg(format!("127.0.0.1:{admin_port}"))
            .arg("--data-dir")
            .arg(data_dir)
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn broker");
        let broker = Self {
            child,
            ws_port,
            admin_port,
        };
        wait_for(Duration::from_secs(10), "admin and WS up", || {
            http_json(broker.admin_port, "GET", "/admin/v1/replication").is_ok()
                && TcpStream::connect(("127.0.0.1", broker.ws_port)).is_ok()
        });
        broker
    }

    fn ws_url(&self) -> String {
        format!("ws://127.0.0.1:{}/v1/ws", self.ws_port)
    }

    fn admin_ws(&self) -> String {
        format!("ws://127.0.0.1:{}", self.admin_port)
    }

    fn get(&self, path: &str) -> Value {
        http_json(self.admin_port, "GET", path).expect("admin GET")
    }

    fn committed(&self) -> u64 {
        self.get("/admin/v1/stats?topic=orders")["topics"][0]["committedOffset"]
            .as_u64()
            .unwrap()
    }

    fn replication(&self) -> Value {
        self.get("/admin/v1/replication")
    }

    fn rows(&self) -> Vec<Value> {
        let mut rows = self.get("/admin/v1/sow?topic=orders&limit=10000")["rows"]
            .as_array()
            .unwrap()
            .clone();
        rows.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        rows
    }
}

fn http_json(port: u16, method: &str, path: &str) -> Result<Value, ()> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).map_err(|_| ())?;
    stream
        .write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .map_err(|_| ())?;
    let mut buf = String::new();
    stream.read_to_string(&mut buf).ok();
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body.trim()).map_err(|_| ())
}

fn wait_for(timeout: Duration, what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {what}");
}

/// Next non-heartbeat frame; panics after 5 s without one (heartbeats do not extend it).
async fn read_json(read: &mut WsRead) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let msg = tokio::time::timeout_at(deadline, read.next())
            .await
            .expect("frame within 5 s")
            .expect("open")
            .expect("frame");
        let v: Value = serde_json::from_str(&msg.into_text().unwrap()).unwrap();
        if v["op"] != "HEARTBEAT" {
            return v;
        }
    }
}

async fn session(url: &str) -> (WsWrite, WsRead) {
    let (ws, _) = connect_async(url).await.expect("connect");
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(read_json(&mut read).await["op"], "WELCOME");
    (write, read)
}

async fn publish(write: &mut WsWrite, read: &mut WsRead, key: &str, delete: bool) -> Value {
    let mut frame = json!({"op":"PUBLISH","rid":key,"topic":"orders","key":key});
    if delete {
        frame["delete"] = json!(true);
    } else {
        frame["data"] = json!({"region":"EMEA","status":"WORKING","filled":"1","desk":"rates"});
    }
    write.send(Message::Text(frame.to_string())).await.unwrap();
    read_json(read).await
}

fn caught_up(primary: &Broker, replica: &Broker) -> bool {
    let head = primary.committed();
    replica.replication()["topics"]["orders"]["appliedOffset"].as_u64() == Some(head)
        && replica.committed() == head
}

#[test]
fn replica_catches_up_streams_live_rejects_writes_and_takes_over() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37401, 37411, &[]);
    rt.block_on(async {
        let (mut w, mut r) = session(&primary.ws_url()).await;
        for i in 0..50 {
            let ack = publish(&mut w, &mut r, &format!("K{i:02}"), false).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
        }
        assert_eq!(publish(&mut w, &mut r, "K00", true).await["op"], "ACK");
    });
    assert_eq!(primary.replication()["role"], "primary");

    let replica = Broker::spawn(
        rdir.path(),
        37402,
        37412,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "replica catch-up", || {
        caught_up(&primary, &replica)
    });
    assert_eq!(replica.rows(), primary.rows());
    assert_eq!(replica.rows().len(), 49);
    let status = replica.replication();
    assert_eq!(status["role"], "replica");
    assert_eq!(status["connected"], true);
    assert_eq!(primary.replication()["replicasConnected"], 1);

    let head = rt.block_on(async {
        let (mut sw, mut sr) = session(&replica.ws_url()).await;
        sw.send(Message::Text(
            json!({"op":"SUBSCRIBE","rid":"s","sid":"s1","topic":"orders","mode":"snapshot_live"})
                .to_string(),
        ))
        .await
        .unwrap();
        let mut snapshot_rows = 0;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(Instant::now() < deadline, "no SNAPSHOT_END");
            let f = read_json(&mut sr).await;
            match f["op"].as_str() {
                Some("SNAPSHOT_END") => break,
                Some("ROWS") => {
                    for row in f["rows"].as_array().unwrap() {
                        assert_eq!(row["data"]["desk"], "rates", "documents replicate");
                        snapshot_rows += 1;
                    }
                }
                _ => {}
            }
        }
        assert_eq!(snapshot_rows, 49);

        let (mut pw, mut pr) = session(&primary.ws_url()).await;
        let ack = publish(&mut pw, &mut pr, "LIVE", false).await;
        let deadline = Instant::now() + Duration::from_secs(30);
        let live = loop {
            assert!(Instant::now() < deadline, "live UPSERT not delivered");
            let f = read_json(&mut sr).await;
            if f["op"] == "UPSERT" {
                break f;
            }
        };
        assert_eq!(live["key"], "LIVE");
        assert_eq!(
            live["offset"], ack["offset"],
            "replica keeps primary offsets"
        );

        let (mut rw, mut rr) = session(&replica.ws_url()).await;
        let err = publish(&mut rw, &mut rr, "NOPE", false).await;
        assert_eq!(err["code"], "NOT_LEADER", "{err}");
        assert_eq!(err["leaderWs"], primary.ws_url());
        ack["offset"].as_str().unwrap().parse::<u64>().unwrap()
    });
    wait_for(Duration::from_secs(5), "live catch-up", || {
        caught_up(&primary, &replica)
    });

    drop(primary);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        replica.replication()["role"],
        "replica",
        "no auto-promotion"
    );
    let promoted =
        http_json(replica.admin_port, "POST", "/admin/v1/replication/promote").expect("promote");
    assert_eq!(promoted["promoted"], true);
    assert_eq!(promoted["status"]["role"], "promoted");
    let next = rt.block_on(async {
        let (mut w, mut r) = session(&replica.ws_url()).await;
        let ack = publish(&mut w, &mut r, "AFTER", false).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        ack["offset"].as_str().unwrap().parse::<u64>().unwrap()
    });
    assert_eq!(next, head + 1, "offsets continue after failover");
    let rows_before = replica.rows();
    drop(replica);

    let restarted = Broker::spawn(rdir.path(), 37402, 37412, &[]);
    assert_eq!(restarted.rows(), rows_before);
    assert_eq!(restarted.committed(), next);
}

#[test]
fn replica_promotes_itself_when_configured_and_primary_disappears() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn(pdir.path(), 37403, 37413, &[]);
    rt.block_on(async {
        let (mut w, mut r) = session(&primary.ws_url()).await;
        for i in 0..5 {
            assert_eq!(
                publish(&mut w, &mut r, &format!("A{i}"), false).await["op"],
                "ACK"
            );
        }
    });
    let replica = Broker::spawn(
        rdir.path(),
        37404,
        37414,
        &[
            "--replicate-from",
            &primary.admin_ws(),
            "--promote-after-ms",
            "500",
        ],
    );
    wait_for(Duration::from_secs(10), "replica catch-up", || {
        caught_up(&primary, &replica)
    });
    drop(primary);
    wait_for(Duration::from_secs(10), "automatic promotion", || {
        replica.replication()["role"] == "promoted"
    });
    rt.block_on(async {
        let (mut w, mut r) = session(&replica.ws_url()).await;
        let ack = publish(&mut w, &mut r, "A5", false).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["offset"], "6");
    });
}

#[test]
fn replica_bootstraps_from_snapshot_when_primary_wal_is_compacted() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let small_wal = [
        ("VOLTS_WAL_SEGMENT_BYTES", "4096"),
        ("VOLTS_WAL_RETAIN_ENTRIES", "20"),
    ];
    let primary = Broker::spawn_env(
        pdir.path(),
        37405,
        37415,
        &["--checkpoint-interval-secs", "1"],
        &small_wal,
    );
    rt.block_on(async {
        let (mut w, mut r) = session(&primary.ws_url()).await;
        for i in 0..300 {
            let ack = publish(&mut w, &mut r, &format!("S{:02}", i % 40), false).await;
            assert_eq!(ack["op"], "ACK", "{ack}");
        }
    });
    wait_for(Duration::from_secs(15), "checkpoint and compaction", || {
        primary.get("/admin/v1/stats?topic=orders")["topics"][0]["durable"]["walEarliestOffset"]
            .as_u64()
            .is_some_and(|e| e > 100)
    });

    let replica = Broker::spawn(
        rdir.path(),
        37406,
        37416,
        &["--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(10), "replica catch-up", || {
        caught_up(&primary, &replica)
    });
    assert_eq!(replica.rows(), primary.rows());
    let durable = &replica.get("/admin/v1/stats?topic=orders")["topics"][0]["durable"];
    assert!(
        durable["recoveryStatus"]
            .as_str()
            .unwrap()
            .starts_with("installed_snapshot_"),
        "{durable}"
    );
    rt.block_on(async {
        let (mut w, mut r) = session(&primary.ws_url()).await;
        assert_eq!(publish(&mut w, &mut r, "S99", false).await["op"], "ACK");
    });
    wait_for(
        Duration::from_secs(5),
        "live catch-up after bootstrap",
        || caught_up(&primary, &replica),
    );
    assert_eq!(replica.rows(), primary.rows());
}

/// A follower checkpoints what it applies on the same schedule as a primary, so its journal
/// stays bounded and the last entries before a quiet spell do not wait for the next one.
#[test]
fn a_follower_checkpoints_and_trims_its_journal_and_recovers_alone() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    const WINDOW: u64 = 250;
    let env = [
        ("VOLTS_WAL_SEGMENT_BYTES", "4096"),
        ("VOLTS_WAL_RETAIN_ENTRIES", "200"),
    ];
    let every_second = ["--checkpoint-interval-secs", "1"];
    let primary = Broker::spawn_env(pdir.path(), 37423, 37433, &every_second, &env);
    let follow = primary.admin_ws();
    let mut args = every_second.to_vec();
    args.extend(["--replicate-from", &follow]);
    let replica = Broker::spawn_env(rdir.path(), 37424, 37434, &args, &env);
    let durable = || replica.get("/admin/v1/stats?topic=orders")["topics"][0]["durable"].clone();

    let mut most_bytes = 0;
    for window in 0..3 {
        rt.block_on(async {
            let (mut w, mut r) = session(&primary.ws_url()).await;
            for i in 0..WINDOW {
                let key = format!("K{:02}", (window + i) % 40);
                let ack = publish(&mut w, &mut r, &key, i % 9 == 8).await;
                assert_eq!(ack["op"], "ACK", "{ack}");
            }
        });
        wait_for(Duration::from_secs(15), "covering checkpoint", || {
            caught_up(&primary, &replica) && durable()["uncheckpointedEntries"] == 0
        });
        most_bytes = most_bytes.max(durable()["walBytes"].as_u64().unwrap());
    }
    let head = primary.committed();
    wait_for(Duration::from_secs(5), "journal trimmed", || {
        // The older of the two checkpoints kept, one window back, needs what follows it. A
        // segment holds fewer than 50 of these entries.
        durable()["walEarliestOffset"].as_u64().unwrap() + WINDOW + 50 > head
    });
    let settled = durable();
    assert_eq!(settled["checkpointOffset"], head);
    assert_eq!(settled["checkpointError"], Value::Null);
    let bytes = settled["walBytes"].as_u64().unwrap();
    assert!(bytes <= most_bytes, "{bytes} after {most_bytes}");

    let taken = || replica.get("/metrics")["checkpoints"].as_u64().unwrap();
    let before = taken();
    std::thread::sleep(Duration::from_millis(1_800));
    assert_eq!(taken(), before, "nothing new to checkpoint");

    let rows = primary.rows();
    drop((replica, primary));
    let alone = Broker::spawn_env(rdir.path(), 37425, 37435, &every_second, &env);
    assert_eq!(alone.committed(), head);
    assert_eq!(alone.rows(), rows);
}

async fn paired_order(url: &str, sequence: u64) -> Value {
    let (ws, _) = connect_async(url).await.expect("connect");
    let (mut write, mut read) = ws.split();
    let hello = json!({"op":"HELLO","rid":"h","versions":[1],"client":"atomic-follower",
        "capabilities":["dx_extensions_v1","dx_txn_v1"]});
    write.send(Message::Text(hello.to_string())).await.unwrap();
    let welcome = read_json(&mut read).await;
    assert_eq!(
        welcome["extensions"]["dx_txn_v1"]["version"], 1,
        "{welcome}"
    );
    let tx = json!({"op":"TRANSACT","rid":"commit","topic":"orders","producerId":"desk",
        "producerSeq":sequence.to_string(),"txnId":format!("pair-{sequence}"),"receipt":"local-durable",
        "entries":[{"kind":"put","key":"left","data":{"qty":sequence}},
                   {"kind":"put","key":"right","data":{"qty":sequence*2}}]});
    // A concurrent WAL sync can reject admission. Retry only explicit backpressure
    // with the identical producer sequence and body, preserving duplicate checks.
    let deadline = Instant::now() + Duration::from_secs(5);
    let receipt = loop {
        write.send(Message::Text(tx.to_string())).await.unwrap();
        let reply = read_json(&mut read).await;
        if reply["op"] != "ERROR" || reply["code"] != "BUSY" || reply["retryable"] != true {
            break reply;
        }
        assert!(Instant::now() < deadline, "transaction still busy: {reply}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(receipt["outcome"], "applied", "{receipt}");
    assert_eq!(receipt["achieved"], "DURABLE");
    receipt
}

#[test]
fn transaction_snapshot_install_atomic_tail_promote_and_restart_keep_the_receipt() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pdir, rdir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let primary = Broker::spawn_env(
        pdir.path(),
        37841,
        37842,
        &["--transactions", "--checkpoint-interval-secs", "1"],
        &[
            ("VOLTS_WAL_SEGMENT_BYTES", "4096"),
            ("VOLTS_WAL_RETAIN_ENTRIES", "20"),
        ],
    );
    rt.block_on(async {
        let (mut w, mut r) = session(&primary.ws_url()).await;
        for i in 0..75 {
            assert_eq!(
                publish(&mut w, &mut r, &format!("seed-{i}"), false).await["op"],
                "ACK"
            );
        }
        let receipt = paired_order(&primary.ws_url(), 1).await;
        assert_eq!(receipt["cut"]["offset"], "77");
        for i in 0..100 {
            assert_eq!(
                publish(&mut w, &mut r, &format!("seed-{}", i % 50), false).await["op"],
                "ACK"
            );
        }
    });
    wait_for(
        Duration::from_secs(20),
        "checkpoint covering envelope",
        || {
            primary.get("/admin/v1/stats?topic=orders")["topics"][0]["durable"]["walEarliestOffset"]
                .as_u64()
                .is_some_and(|v| v > 77)
        },
    );
    let replica = Broker::spawn(
        rdir.path(),
        37843,
        37844,
        &["--transactions", "--replicate-from", &primary.admin_ws()],
    );
    wait_for(Duration::from_secs(12), "checkpoint transfer", || {
        caught_up(&primary, &replica)
    });
    assert_eq!(replica.rows(), primary.rows());
    let durable = &replica.get("/admin/v1/stats?topic=orders")["topics"][0]["durable"];
    assert!(durable["recoveryStatus"]
        .as_str()
        .unwrap()
        .starts_with("installed_snapshot_"));
    let base = replica.committed();
    let from_snapshot = rt.block_on(paired_order(&primary.ws_url(), 1));
    assert_eq!(from_snapshot["duplicate"], true, "{from_snapshot}");
    // The checkpoint must preserve the first producer decision across reboot.
    drop(replica);
    let replica = Broker::spawn(
        rdir.path(),
        37843,
        37844,
        &["--transactions", "--replicate-from", &primary.admin_ws()],
    );
    wait_for(
        Duration::from_secs(12),
        "restart from transferred checkpoint",
        || replica.replication()["connected"] == true && caught_up(&primary, &replica),
    );
    assert_eq!(replica.rows(), primary.rows());
    let receipt = rt.block_on(paired_order(&primary.ws_url(), 2));
    assert_eq!(receipt["cut"]["offset"], (base + 2).to_string());
    wait_for(Duration::from_secs(10), "one atomic catch-up", || {
        let current = replica.committed();
        assert!(
            current == base || current == base + 2,
            "exposed prefix at {current}"
        );
        caught_up(&primary, &replica)
    });
    let rows = primary.rows();
    assert_eq!(replica.rows(), rows);
    drop(primary);
    wait_for(Duration::from_secs(5), "disconnection", || {
        replica.replication()["connected"] == false
    });
    let promoted = http_json(replica.admin_port, "POST", "/admin/v1/replication/promote").unwrap();
    assert_eq!(promoted["promoted"], true, "{promoted}");
    let original = rt.block_on(paired_order(&replica.ws_url(), 1));
    assert_eq!(original["entries"], from_snapshot["entries"]);
    assert_eq!(original["duplicate"], true);
    let retry = rt.block_on(paired_order(&replica.ws_url(), 2));
    assert_eq!(retry["duplicate"], true, "{retry}");
    assert_eq!(receipt["entries"], retry["entries"]);
    assert_eq!(replica.committed(), base + 2);
    drop(replica);
    let restored = Broker::spawn(rdir.path(), 37843, 37844, &["--transactions"]);
    assert_eq!(restored.rows(), rows);
    assert_eq!(restored.committed(), base + 2);
    assert_eq!(
        rt.block_on(paired_order(&restored.ws_url(), 2))["duplicate"],
        true
    );
    assert_eq!(
        rt.block_on(paired_order(&restored.ws_url(), 3))["cut"]["offset"],
        (base + 4).to_string()
    );
}
