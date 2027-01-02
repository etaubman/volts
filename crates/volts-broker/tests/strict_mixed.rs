//! Q02-12. Run via scripts/strict-mixed.sh on an isolated host.
#[path = "support/node.rs"]
mod node;

use node::{next, send, Broker, Ws};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, net::TcpListener, time::Instant};
use tokio::sync::Barrier;

async fn connect(b: &Broker, strict: bool) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(b.ws_url()).await.unwrap();
    let mut caps = vec!["dx_extensions_v1"];
    if strict {
        caps.push("strict_receipt");
    }
    send(
        &mut ws,
        &json!({"op":"HELLO","versions":[1],"rid":"h","capabilities":caps}),
    )
    .await;
    let welcome = next(&mut ws).await.unwrap();
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    assert_eq!(welcome["generation"], "g1");
    assert_eq!(
        welcome["extensions"]["strict_receipt"]["floor"] == "DURABLE",
        strict
    );
    ws
}

struct Entry {
    offset: u64,
    key: String,
    data: Value,
    durable: bool,
}

async fn publish(
    mut ws: Ws,
    strict: bool,
    depth: usize,
    count: usize,
    gate: &Barrier,
) -> Vec<Entry> {
    let producer = if strict { "strict" } else { "advisory" };
    let mut ledger = Vec::new();
    let mut times = Vec::new();
    let mut outcomes = BTreeMap::<String, usize>::new();
    let mut peak = 0;
    for start in (1..=count).step_by(depth) {
        let mut pending = Vec::new();
        gate.wait().await;
        let mut bytes = 0;
        for seq in start..start + depth {
            let key = format!("{producer}-{seq}");
            let data = json!({"generation":"g1","producer":producer,"seq":seq,"topic":"orders","pad":"x".repeat(128)});
            let mut req = json!({"op":"PUBLISH","topic":"orders","key":key,"rid":seq.to_string(),"producerId":producer,"producerSeq":seq.to_string(),"data":data});
            if strict {
                req["receipt"] = json!("DURABLE");
            }
            bytes += req.to_string().len();
            let sent = Instant::now();
            send(&mut ws, &req).await;
            pending.push((seq, key, data, sent));
        }
        peak = peak.max(bytes);
        for (seq, key, data, sent) in pending {
            let reply = next(&mut ws).await.unwrap_or(Value::Null);
            let micros = sent.elapsed().as_micros();
            let hash = hex::encode(Sha256::digest(serde_json::to_vec(&data).unwrap()));
            eprintln!(
                "{}",
                json!({"depth":depth,"producer":producer,"seq":seq,"generation":"g1","key":key,"topic":"orders","sha256":hash,"us":micros,"reply":reply})
            );
            if reply["op"] != "ACK" {
                *outcomes.entry("unknown".into()).or_default() += 1;
                continue;
            }
            assert_eq!(reply["rid"], seq.to_string());
            assert_eq!(reply["level"], "APPLIED");
            let achieved = reply["achieved"].as_str().unwrap();
            *outcomes.entry(achieved.into()).or_default() += 1;
            if strict {
                assert_eq!(achieved, "DURABLE");
            }
            let offset = reply["offset"].as_str().unwrap().parse().unwrap();
            ledger.push(Entry {
                offset,
                key,
                data,
                durable: achieved == "DURABLE",
            });
            times.push(micros);
        }
    }
    times.sort_unstable();
    let quantile = |q: usize| {
        times
            .get((times.len() * q).div_ceil(1000).saturating_sub(1))
            .copied()
    };
    eprintln!(
        "{}",
        json!({"producer":producer,"depth":depth,"actual":outcomes,"unknown":count-ledger.len(),"peakClientPendingBytes":peak,"ackP99us":quantile(990),"ackP999us":quantile(999)})
    );
    ledger
}

#[tokio::test]
#[ignore = "Q02-12 dedicated host only"]
async fn mixed_sessions() {
    let depth: usize = std::env::var("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH")
        .unwrap()
        .parse()
        .unwrap();
    assert!([1, 8, 32].contains(&depth));
    let count: usize = std::env::var("Q02_ROWS")
        .unwrap_or_else(|_| "1024".into())
        .parse()
        .unwrap();
    assert!(count >= depth && count % depth == 0);
    let mut dir = tempfile::tempdir_in(std::env::var_os("Q02_DIR").unwrap()).unwrap();
    dir.disable_cleanup(true);
    eprintln!("journal {:?}", dir.path());
    let bind = |p| TcpListener::bind(("127.0.0.1", node::ports::port(p)));
    let (port, _lease) = (37440..37530)
        .step_by(3)
        .find_map(|p| {
            let lease = bind(p).ok()?;
            let _ws = bind(p + 1).ok()?;
            let _admin = bind(p + 2).ok()?;
            Some((p, lease))
        })
        .unwrap();
    let start = || Broker::start("mixed", port + 1, port + 2, Some(dir.path()), &[]);
    let b = start();
    let strict = connect(&b, true).await;
    let advisory = connect(&b, false).await;
    let gate = Barrier::new(2);
    let (mut rows, other) = tokio::join!(
        publish(strict, true, depth, count, &gate),
        publish(advisory, false, depth, count, &gate)
    );
    rows.extend(other);
    assert_eq!(
        rows.len(),
        2 * count,
        "unknown receipts require reconciliation"
    );
    rows.sort_by_key(|r| r.offset);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.offset, i as u64 + 1);
    }
    let stats = b.get("/admin/v1/stats?topic=orders");
    let sync = &stats["topics"][0]["durable"]["walSync"];
    eprintln!("{}", json!({"depth":depth,"sync":sync}));
    assert!(sync.is_object(), "{stats}");
    b.crash();
    let before = Instant::now();
    let b = start();
    let recovered = b.committed("orders");
    let required = rows
        .iter()
        .filter(|r| r.durable)
        .map(|r| r.offset)
        .max()
        .unwrap();
    assert!((required..=rows.len() as u64).contains(&recovered));
    let mut reader = node::session(&b.ws_url()).await;
    send(
        &mut reader,
        &json!({"op":"SUBSCRIBE","rid":"read","sid":"audit","topic":"orders","bookmark":"EPOCH"}),
    )
    .await;
    let expected: Vec<_> = rows
        .into_iter()
        .take(recovered as usize)
        .map(|r| (r.key, r.data))
        .collect();
    node::expect_log(&mut reader, "REPLAY_END", &expected).await;
    let mut sentinel = connect(&b, true).await;
    send(&mut sentinel,&json!({"op":"PUBLISH","topic":"orders","rid":"sentinel","key":"sentinel","receipt":"DURABLE","data":{"sentinel":true}})).await;
    let ack = next(&mut sentinel).await.unwrap();
    assert_eq!(ack["op"], "ACK");
    assert_eq!(ack["level"], "APPLIED");
    assert_eq!(ack["achieved"], "DURABLE");
    assert_eq!(ack["offset"], (recovered + 1).to_string());
    eprintln!(
        "{}",
        json!({"depth":depth,"recovered":recovered,"restartThroughReplayAndAppendUs":before.elapsed().as_micros()})
    );
    drop((reader, sentinel));
    b.stop();
    dir.close().unwrap();
}
