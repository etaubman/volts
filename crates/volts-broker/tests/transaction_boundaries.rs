//! Q11 transaction decisions over independent sessions and recovered journals.
#[path = "support/node.rs"]
mod node;
use node::{next, send, Broker, Ws};
use serde_json::{json, Value};
use std::net::TcpListener;

struct Host {
    _lease: TcpListener,
    port: u16,
    dir: tempfile::TempDir,
}
impl Host {
    fn new() -> Self {
        let bind = |p| TcpListener::bind(("127.0.0.1", node::ports::port(p)));
        for port in (37530..37620).step_by(3) {
            if let Ok(lease) = bind(port) {
                if bind(port + 1).is_ok() && bind(port + 2).is_ok() {
                    return Self {
                        _lease: lease,
                        port,
                        dir: tempfile::tempdir().unwrap(),
                    };
                }
            }
        }
        panic!("no available transaction fixture ports")
    }
    fn start(&self) -> Broker {
        Broker::start(
            "local transactions",
            self.port + 1,
            self.port + 2,
            Some(self.dir.path()),
            &["--transactions"],
        )
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.dir.disable_cleanup(true);
            eprintln!("failed journal {:?}", self.dir.path());
        }
    }
}

async fn call(ws: &mut Ws, request: Value) -> Value {
    send(ws, &request).await;
    let v = next(ws).await.expect("broker reply");
    assert_eq!(v["rid"], request["rid"], "{v}");
    v
}

async fn client(b: &Broker) -> Ws {
    let (mut ws, _) = tokio_tungstenite::connect_async(b.ws_url()).await.unwrap();
    let hello=call(&mut ws,json!({"op":"HELLO","rid":"h","versions":[1],"capabilities":["dx_extensions_v1","dx_read_v1","dx_txn_v1","strict_receipt"]})).await;
    assert_eq!(hello["extensions"]["dx_txn_v1"]["version"], 1, "{hello}");
    ws
}

fn transaction(n: usize) -> Value {
    let entries: Vec<_> = (0..n)
        .map(|i| json!({"kind":"put","key":format!("K{i}"),"data":{"qty":i+1}}))
        .collect();
    json!({"op":"TRANSACT","rid":"tx","topic":"orders","producerId":"writer","producerSeq":"1","txnId":"group","receipt":"local-durable","entries":entries})
}

fn committed(v: &Value, n: usize, base: usize) {
    assert_eq!(v["outcome"], "applied", "{v}");
    assert_eq!(v["achieved"], "DURABLE");
    assert_eq!(v["cut"]["offset"], (base + n).to_string());
    assert_eq!(v["entries"].as_array().unwrap().len(), n);
    for i in 0..n {
        assert_eq!(v["entries"][i]["key"], format!("K{i}"));
        assert_eq!(v["entries"][i]["offset"], (base + i + 1).to_string());
    }
}

async fn snapshot(ws: &mut Ws, offset: usize, rows: &[Option<usize>]) {
    let keys: Vec<_> = (0..rows.len()).map(|i| format!("K{i}")).collect();
    let v = call(
        ws,
        json!({"op":"GET_MANY","rid":"read","topic":"orders","keys":keys}),
    )
    .await;
    assert_eq!(v["cut"]["offset"], offset.to_string(), "{v}");
    assert_eq!(v["items"].as_array().unwrap().len(), rows.len());
    for (i, qty) in rows.iter().enumerate() {
        let item = &v["items"][i];
        assert_eq!(item["key"], keys[i]);
        assert_eq!(item["found"], qty.is_some(), "{item}");
        if let Some(q) = qty {
            assert_eq!(item["row"]["data"]["qty"], *q, "{item}");
        }
    }
}

#[tokio::test]
async fn q11_01_distinct_member_boundary() {
    for n in [63, 64] {
        let host = Host::new();
        let b = host.start();
        let mut writer = client(&b).await;
        let mut reader = client(&b).await;
        let mut duplicate = transaction(64);
        duplicate["entries"][63]["key"] = json!("K0");
        let mut rows = vec![None; 65];
        snapshot(&mut reader, 0, &rows).await;
        for rejected in [transaction(65), duplicate] {
            let reply = call(&mut writer, rejected).await;
            assert_eq!(reply["code"], "BAD_SCHEMA", "{reply}");
            snapshot(&mut reader, 0, &rows).await;
        }
        committed(&call(&mut writer, transaction(n)).await, n, 0);
        for (i, qty) in rows.iter_mut().take(n).enumerate() {
            *qty = Some(i + 1);
        }
        snapshot(&mut reader, n, &rows).await;
        b.crash();
        let recovered = host.start();
        snapshot(&mut client(&recovered).await, n, &rows).await;
        recovered.stop();
    }
}

fn publish(n: usize, qty: usize) -> Value {
    json!({"op":"PUBLISH","rid":"p","topic":"orders","key":format!("K{}",n-1),"receipt":"DURABLE","data":{"qty":qty}})
}

#[tokio::test]
async fn q11_02_last_member_publish_race() {
    for n in [2, 16, 64] {
        let host = Host::new();
        let b = host.start();
        let mut writer = client(&b).await;
        let mut plain = client(&b).await;
        let mut reader = client(&b).await;
        let seed = call(&mut plain, publish(n, 100)).await;
        assert_eq!(seed["achieved"], "DURABLE", "{seed}");
        assert_eq!(seed["offset"], "1");
        let mut rows = vec![None; n];
        rows[n - 1] = Some(100);
        snapshot(&mut reader, 1, &rows).await;
        let mut tx = transaction(n);
        tx["entries"][n - 1]["expectedVersion"] = json!("1");
        let (decision, ack) = tokio::join!(
            call(&mut writer, tx.clone()),
            call(&mut plain, publish(n, 200))
        );
        assert_eq!(ack["achieved"], "DURABLE", "{ack}");
        let end = if decision["outcome"] == "applied" {
            committed(&decision, n, 1);
            for (i, qty) in rows.iter_mut().enumerate() {
                *qty = Some(i + 1);
            }
            n + 2
        } else {
            // Admission can be busy while the ordinary WAL install owns the lane.
            // Verify no partial state, then require a distinct stale-version decision.
            if decision["code"] == "BUSY" {
                assert_eq!(decision["op"], "ERROR");
            } else {
                conflict(&decision, n);
            }
            2
        };
        rows[n - 1] = Some(200);
        assert_eq!(ack["offset"], end.to_string());
        snapshot(&mut reader, end, &rows).await;
        tx["producerId"] = json!("stale-control");
        tx["txnId"] = json!("control");
        conflict(&call(&mut writer, tx).await, n);
        snapshot(&mut reader, end, &rows).await;
        b.crash();
        let recovered = host.start();
        snapshot(&mut client(&recovered).await, end, &rows).await;
        recovered.stop();
    }
}

fn conflict(v: &Value, n: usize) {
    assert_eq!(v["outcome"], "aborted", "{v}");
    assert_eq!(v["code"], "VERSION_CONFLICT", "{v}");
    assert_eq!(v["index"], n - 1);
}
