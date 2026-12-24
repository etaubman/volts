//! The benchmark's loss gate must fail when delivery is wrong. Each control takes the frames
//! a real broker process delivered, which pass, damages them in one way, and requires the
//! gate to fail for exactly that reason.

use std::sync::Arc;

use serde_json::{json, Value};

#[path = "../src/bin/volts_stress_bench/manifest.rs"]
#[allow(dead_code)]
mod manifest;
#[path = "support/node.rs"]
mod node;

use manifest::{audit_rows, body_pair, Ledger, Plan, Sow, Submitted, Verdict};
use node::{next_text, publish, send, session, Broker, Ws};

const TOPIC: &str = "orders";
const MESSAGES: u64 = 4;

/// A load and what a live subscription and a later snapshot delivered of it.
struct Run {
    plan: Plan,
    live: Vec<String>,
    snapshot: Vec<String>,
}

impl Run {
    fn live(&self, frames: &[String]) -> Verdict {
        let mut ledger = Ledger::new(TOPIC, &self.plan.manifests);
        for frame in frames {
            ledger.observe(frame);
        }
        let submitted = Submitted {
            sent: MESSAGES,
            refused: Vec::new(),
        };
        ledger.settle(&self.plan.expect(&[submitted], |_, _| true))
    }

    fn rows(&self, frames: &[String]) -> Verdict {
        let mut sow = Sow::new();
        self.plan.apply(&mut sow);
        audit_rows(frames, &sow, None)
    }
}

async fn subscribe(ws: &mut Ws, sid: &str) -> Vec<String> {
    let sub =
        json!({"op": "SUBSCRIBE", "rid": "s", "sid": sid, "topic": TOPIC, "mode": "snapshot_live"});
    send(ws, &sub).await;
    let mut rows = Vec::new();
    loop {
        let frame = next_text(ws).await.expect("snapshot");
        assert!(!frame.contains("\"op\":\"ERROR\""), "{frame}");
        if frame.contains("\"op\":\"ROWS\"") {
            rows.push(frame);
        } else if frame.contains("\"op\":\"SNAPSHOT_END\"") {
            return rows;
        }
    }
}

/// Publish the same four documents, under a new epoch, and capture what is delivered.
async fn run(broker: &Broker) -> Run {
    let plan = Plan::new(TOPIC, 1, MESSAGES, |_, manifest| {
        Arc::new(move |n, _, key, data| {
            key.clear();
            key.push_str("K");
            key.push_str(&n.to_string());
            data.clear();
            data.push_str("{");
            data.push_str(&manifest.member(n));
            data.push_str(&format!(",\"n\":{n},\"px\":\"10{n}.5\"}}"));
        })
    });
    let mut reader = session(&broker.ws_url()).await;
    subscribe(&mut reader, "live").await;
    let mut writer = session(&broker.ws_url()).await;
    let body = plan.body(0);
    let mut live = Vec::new();
    for n in 0..MESSAGES {
        let (key, doc) = body_pair(&body, n, 0);
        let doc: Value = serde_json::from_str(&doc).unwrap();
        let ack = publish(&mut writer, TOPIC, &key, &doc).await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        live.push(next_text(&mut reader).await.expect("live frame"));
    }
    let snapshot = subscribe(&mut session(&broker.ws_url()).await, "later").await;
    Run {
        plan,
        live,
        snapshot,
    }
}

/// `verdict` failed, and found nothing but `found`.
fn assert_fails(verdict: &Verdict, found: Verdict) {
    assert!(verdict.failure().is_some(), "the gate passed: {verdict:?}");
    let counts = Verdict {
        examples: Vec::new(),
        ..verdict.clone()
    };
    let found = Verdict {
        expected: MESSAGES,
        ..found
    };
    assert_eq!(counts, found, "{:?}", verdict.examples);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_loss_gate_fails_on_every_kind_of_wrong_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start("broker", 38720, 38820, Some(dir.path()), &[]);
    let earlier = run(&broker).await;
    let run = run(&broker).await;
    broker.stop();

    let clean = Verdict {
        expected: MESSAGES,
        received: MESSAGES,
        ..Verdict::default()
    };
    assert_eq!(run.live(&run.live), clean, "undamaged stream");
    assert_eq!(run.rows(&run.snapshot), clean, "undamaged snapshot");

    // Expected 0,1,2,3.
    let live = |ids: &[usize]| -> Verdict {
        let frames: Vec<String> = ids.iter().map(|i| run.live[*i].clone()).collect();
        run.live(&frames)
    };
    let one_lost = Verdict {
        received: 3,
        missing: 1,
        gaps: 1,
        ..Verdict::default()
    };
    assert_fails(&live(&[1, 2, 3]), one_lost.clone());
    assert_fails(&live(&[0, 1, 2]), one_lost.clone());
    assert_fails(&live(&[0, 2, 3]), one_lost.clone());

    // An old duplicate, in place of the last message and after it.
    let replaced = Verdict {
        duplicates: 1,
        ..one_lost.clone()
    };
    assert_fails(&live(&[0, 1, 2, 0]), replaced);
    let repeated = Verdict {
        received: 4,
        duplicates: 1,
        ..Verdict::default()
    };
    assert_fails(&live(&[0, 1, 2, 3, 0]), repeated);
    let swapped = Verdict {
        received: 4,
        out_of_order: 1,
        ..Verdict::default()
    };
    assert_fails(&live(&[0, 2, 1, 3]), swapped);

    // The same message of an earlier run does not stand in for this run's.
    let mut frames = run.live.clone();
    frames[3] = earlier.live[3].clone();
    let foreign = Verdict {
        foreign: 1,
        ..one_lost.clone()
    };
    assert_fails(&run.live(&frames), foreign);

    let corrupt = |frames: &[String]| -> Vec<String> {
        let text: Vec<String> = frames
            .iter()
            .map(|f| f.replace("\"102.5\"", "\"103.5\""))
            .collect();
        assert_ne!(text, frames, "the value to corrupt is there");
        text
    };
    let corrupted = Verdict {
        received: 4,
        corrupted: 1,
        ..Verdict::default()
    };
    assert_fails(&run.live(&corrupt(&run.live)), corrupted.clone());

    // One snapshot row corrupted, stale, missing.
    assert_fails(&run.rows(&corrupt(&run.snapshot)), corrupted.clone());
    let stale = edit_rows(&run.snapshot, |rows| {
        rows[1] = rows_of(&earlier.snapshot).1[1].clone();
    });
    assert_fails(&run.rows(&stale), corrupted);
    let lost = edit_rows(&run.snapshot, |rows| {
        rows.remove(0);
    });
    let missing = Verdict {
        gaps: 0,
        ..one_lost
    };
    assert_fails(&run.rows(&lost), missing);
}

/// The snapshot's only `ROWS` frame as text: what precedes the rows, then each row.
fn rows_of(snapshot: &[String]) -> (String, Vec<String>) {
    assert_eq!(snapshot.len(), 1, "four rows fit one frame");
    let (head, rows) = snapshot[0].split_once("\"rows\":[").expect("rows");
    let rows = rows.strip_suffix("]}").expect("rows end the frame");
    let rows = rows.replace("},{", "}\n{");
    (head.into(), rows.lines().map(String::from).collect())
}

fn edit_rows(snapshot: &[String], edit: impl FnOnce(&mut Vec<String>)) -> Vec<String> {
    let (head, mut rows) = rows_of(snapshot);
    assert_eq!(rows.len() as u64, MESSAGES);
    edit(&mut rows);
    vec![format!("{head}\"rows\":[{}]}}", rows.join(","))]
}
