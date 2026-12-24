//! Streaming cases: fanout scaling, payload scaling, topic isolation, transport (TLS +
//! token auth) overhead and the sustained soak.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::manifest::{Expected, Ledger};
use crate::publisher::arrivals;
use crate::scoreboard::show_ms;
use crate::suite::{CaseResult, Ctx, GroupOutput, FANOUT_SUBS, PAYLOADS};
use crate::{
    bench_tmp_dir, cpu_pct, now_ns, percentiles, proc_sample, proc_status_kb, register_endpoint,
    run_load, run_publishers, spawn_reader, subscribe, ws_connect, ws_open, BodyFn, Broker,
    EndpointAuth, LatSink, LoadCfg, Loaded, Manifest, Pct, Plan, PubCfg, PubResult, Verdict,
    WsWrite, VENUES,
};

/// Document with its identity and send stamp, padded to roughly `pad` bytes.
pub(crate) fn stream_body(p: usize, keys_per_pub: u64, pad: Arc<str>, m: Manifest) -> BodyFn {
    Arc::new(move |n, ts| {
        let k = p as u64 * keys_per_pub + n % keys_per_pub;
        (
            format!("K{k}"),
            format!(
                "{{\"symbol\":\"SYM{}\",\"venue\":\"{}\",\"qty\":{},\"pad\":\"{pad}\",{},\"_ts\":{ts}}}",
                k % 500,
                VENUES[(k % 4) as usize],
                n % 1000,
                m.member(n)
            ),
        )
    })
}

/// Padding that brings a [`stream_body`] document to about `target` bytes.
pub(crate) fn pad_for(target: usize) -> Arc<str> {
    "x".repeat(target.saturating_sub(130)).into()
}

#[derive(Clone)]
pub(crate) struct StreamCfg {
    pub topic: String,
    pub publishers: usize,
    /// Total offered msg/s; 0 = unthrottled (2,048-message window per publisher).
    pub rate: f64,
    pub secs: f64,
    pub pad: Arc<str>,
    pub keys: u64,
    pub track_ack: bool,
}

impl StreamCfg {
    pub fn new(topic: &str, rate: f64, secs: f64) -> Self {
        Self {
            topic: topic.into(),
            publishers: 4,
            rate,
            secs,
            pad: pad_for(280),
            keys: 10_000,
            track_ack: true,
        }
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct StreamStats {
    pub res: PubResult,
    pub verdict: Verdict,
    pub e2e: Pct,
    pub worst_reader: Pct,
    pub send_lag: Pct,
    pub ack: Pct,
    pub ingress: f64,
    pub egress: f64,
    pub egress_bytes_per_sec: f64,
    pub cpu: f64,
}

/// A connected set of subscribers whose readers record into [`LatSink`]s.
pub(crate) struct Subs {
    pub sinks: Vec<Arc<LatSink>>,
    pub keep: Vec<(WsWrite, tokio::task::JoinHandle<()>)>,
}

impl Subs {
    pub async fn connect(url: &str, topic: &str, n: usize, extra: &Value) -> Self {
        let mut sinks = Vec::new();
        let mut keep = Vec::new();
        for s in 0..n {
            let (mut w, mut r) = ws_connect(url, "stress-bench-sub").await;
            let _ = subscribe(
                &mut w,
                &mut r,
                &format!("sub-{s}"),
                topic,
                None,
                extra.clone(),
                &mut |_| {},
            )
            .await;
            let sink = Arc::new(LatSink::default());
            let s2 = sink.clone();
            keep.push((w, spawn_reader(r, move |t| s2.record(t))));
            sinks.push(sink);
        }
        Self { sinks, keep }
    }

    pub fn bytes(&self) -> u64 {
        self.sinks
            .iter()
            .map(|s| s.bytes.load(Ordering::Relaxed))
            .sum()
    }

    pub fn close(self) {
        for (w, h) in self.keep {
            drop(w);
            h.abort();
        }
    }
}

/// Publish `cfg` into already-connected `subs` and account for every delivery.
pub(crate) async fn drive(url: &str, pid: u32, subs: &Subs, cfg: &StreamCfg) -> StreamStats {
    let bytes0 = subs.bytes();
    let pubs = cfg.publishers.max(1);
    let keys_per_pub = (cfg.keys / pubs as u64).max(1);
    let load = LoadCfg {
        topic: cfg.topic.clone(),
        publishers: pubs,
        rate: (cfg.rate > 0.0).then(|| cfg.rate / pubs as f64),
        secs: cfg.secs,
        window: if cfg.rate > 0.0 { 16_384 } else { 2_048 },
        track_ack: cfg.track_ack,
    };
    let Loaded {
        res,
        verdict,
        e2e,
        worst_reader,
        drain_secs,
        cpu,
    } = run_load(url, pid, &subs.sinks, &load, |p, m| {
        stream_body(p, keys_per_pub, cfg.pad.clone(), m)
    })
    .await;
    let mut st = StreamStats {
        cpu,
        e2e,
        worst_reader,
        ..Default::default()
    };
    let mut send_lag = res.send_lag_ns.clone();
    st.send_lag = percentiles(&mut send_lag, res.send_lag_max_ns);
    let mut ack = res.ack_lat_ns.clone();
    st.ack = percentiles(&mut ack, res.ack_max_ns);
    st.ingress = res.acked as f64 / res.ack_secs.max(1e-6);
    let span = (res.ack_secs + drain_secs).max(1e-6);
    st.egress = verdict.received as f64 / span;
    st.egress_bytes_per_sec = subs.bytes().saturating_sub(bytes0) as f64 / span;
    st.verdict = verdict;
    st.res = res;
    st
}

pub(crate) fn fill(c: &mut CaseResult, st: &StreamStats) {
    c.latency = st.e2e;
    c.published = st.res.acked;
    c.delivered = st.verdict.received;
    c.ingress_per_sec = st.ingress;
    c.egress_per_sec = st.egress;
    c.egress_mb_per_sec = st.egress_bytes_per_sec / 1e6;
    c.delivery("subscribers", &st.verdict);
    c.errors = st.res.errors;
    c.broker_cpu_pct = st.cpu;
    let r = &st.res;
    c.check(
        r.sent as f64 >= 0.95 * r.intended as f64,
        format!(
            "only {} of {} intended messages were sent",
            r.sent, r.intended
        ),
    );
    c.load = json!({
        "intended": r.intended,
        "submitted": r.sent,
        "acked": r.acked,
        "refused": r.refused,
        "unresolved": r.unresolved,
        "unsent": r.unsent(),
        "observed": st.verdict.received,
        "sendLag": st.send_lag,
        "windowBlockedMs": r.blocked.as_secs_f64() * 1e3,
        "worstReader": st.worst_reader,
    });
}

fn rejected_check(c: &mut CaseResult, broker: &Broker, before: u64) {
    let n = broker.enqueue_rejected().saturating_sub(before);
    c.check(
        n == 0,
        format!("broker rejected {n} frames (subscriber queue full)"),
    );
}

// ---------------------------------------------------------------------------
// fanout.{volatile,durable}.{1,10,50,100}sub
// ---------------------------------------------------------------------------

pub(crate) async fn fanout(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let (base_rate, budget, secs) = ctx.pick(
        (ctx.cli.fanout_rate, ctx.cli.fanout_egress_budget, 10.0),
        (5_000.0f64.min(ctx.cli.fanout_rate), 100_000.0, 2.0),
    );
    for mode in ["volatile", "durable"] {
        for subs in FANOUT_SUBS {
            let id = format!("fanout.{mode}.{subs}sub");
            if !ctx.want(&id) {
                continue;
            }
            let started = Instant::now();
            let data = (mode == "durable").then(|| bench_tmp_dir("fanout"));
            let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, data, vec![]);
            let rate = base_rate.min(budget / subs as f64).floor();
            let cfg = StreamCfg::new("bench.fanout", rate, secs);
            let s = Subs::connect(&broker.ws_url, &cfg.topic, subs, &Value::Null).await;
            let rej = broker.enqueue_rejected();
            let st = drive(&broker.ws_url, broker.pid(), &s, &cfg).await;
            s.close();
            let mut c = CaseResult::new(&id, "publish -> subscriber E2E, all subscribers");
            fill(&mut c, &st);
            rejected_check(&mut c, &broker, rej);
            c.check(
                st.ingress >= 0.95 * rate,
                format!("achieved {:.0} of {rate:.0} msg/s offered", st.ingress),
            );
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "{rate:.0} msg/s x {subs} subs = {:.0} frames/s out; publisher ack p99 {}; broker CPU {:.0}%",
                st.egress, st.ack.p99(), st.cpu
            );
            c.details = json!({"mode": mode, "subscribers": subs, "offeredRate": rate, "secs": secs, "publisherAck": st.ack});
            out.cases.push(c.finish(started));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// payload.{256b,1kb,4kb,16kb}
// ---------------------------------------------------------------------------

pub(crate) async fn payload(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let subs = 4usize;
    let (max_rate, mb_budget, secs, burst_secs) =
        ctx.pick((10_000.0f64, 200e6f64, 8.0, 4.0), (2_000.0, 40e6, 2.0, 1.0));
    for (name, bytes) in PAYLOADS {
        let id = format!("payload.{name}");
        if !ctx.want(&id) {
            continue;
        }
        let started = Instant::now();
        let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
        let rate = max_rate.min(mb_budget / (bytes * subs) as f64).floor();
        let mut cfg = StreamCfg::new("bench.payload", rate, secs);
        cfg.pad = pad_for(bytes);
        let s = Subs::connect(&broker.ws_url, &cfg.topic, subs, &Value::Null).await;
        let rej = broker.enqueue_rejected();
        let st = drive(&broker.ws_url, broker.pid(), &s, &cfg).await;
        let mut burst = cfg.clone();
        burst.rate = 0.0;
        burst.secs = burst_secs;
        burst.track_ack = false;
        let bt = drive(&broker.ws_url, broker.pid(), &s, &burst).await;
        s.close();
        let mut c = CaseResult::new(&id, "E2E at the fixed rate, 4 subscribers");
        fill(&mut c, &st);
        c.delivery("unthrottled: subscribers", &bt.verdict);
        c.errors += bt.res.errors;
        rejected_check(&mut c, &broker, rej);
        c.peak_rss_mb = broker.peak_rss_mb();
        let frame = st.egress_bytes_per_sec / st.egress.max(1e-9);
        c.summary = format!(
            "{rate:.0} msg/s fixed: {:.1} MB/s out ({frame:.0} B/frame); unthrottled: {:.0} msg/s in, {:.0} frames/s and {:.1} MB/s out",
            st.egress_bytes_per_sec / 1e6,
            bt.ingress,
            bt.egress,
            bt.egress_bytes_per_sec / 1e6
        );
        c.details = json!({
            "targetBytes": bytes,
            "avgFrameBytes": frame,
            "offeredRate": rate,
            "unthrottledIngressPerSec": bt.ingress,
            "unthrottledEgressPerSec": bt.egress,
            "unthrottledEgressMBps": bt.egress_bytes_per_sec / 1e6,
            "unthrottledE2e": bt.e2e,
        });
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// isolation.cold-baseline / isolation.cold-under-hot
// ---------------------------------------------------------------------------

pub(crate) async fn isolation(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let secs = ctx.pick(10.0, 2.0);
    for (id, hot) in [
        ("isolation.cold-baseline", false),
        ("isolation.cold-under-hot", true),
    ] {
        if !ctx.want(id) {
            continue;
        }
        let started = Instant::now();
        let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
        let mut cold = StreamCfg::new("bench.cold", 1_000.0, secs);
        cold.publishers = 1;
        let cs = Subs::connect(&broker.ws_url, &cold.topic, 1, &Value::Null).await;
        let hot_subs = if hot {
            Some(Subs::connect(&broker.ws_url, "bench.hot", 1, &Value::Null).await)
        } else {
            None
        };
        let hot_task = hot.then(|| {
            let (url, pid) = (broker.ws_url.clone(), broker.pid());
            let sinks = hot_subs.as_ref().map(|s| s.sinks.clone());
            tokio::spawn(async move {
                let cfg = LoadCfg {
                    topic: "bench.hot".into(),
                    publishers: 2,
                    rate: None,
                    secs: secs + 1.0,
                    window: 2_048,
                    track_ack: false,
                };
                run_load(&url, pid, &sinks.unwrap_or_default(), &cfg, |p, m| {
                    stream_body(p, 5_000, pad_for(280), m)
                })
                .await
            })
        });
        if hot {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let rej = broker.enqueue_rejected();
        let st = drive(&broker.ws_url, broker.pid(), &cs, &cold).await;
        cs.close();
        let mut c = CaseResult::new(id, "cold-topic E2E at 1k msg/s");
        fill(&mut c, &st);
        rejected_check(&mut c, &broker, rej);
        let mut details = json!({"coldRate": 1_000.0, "secs": secs});
        if let (Some(task), Some(hs)) = (hot_task, hot_subs) {
            let hot = task.await.unwrap_or_default();
            let (hres, got) = (hot.res, hot.verdict.received);
            let hot_rate = hres.acked as f64 / hres.ack_secs.max(1e-9);
            c.check(hres.acked > 0, "the hot topic carried no load");
            c.delivery("hot-topic subscriber", &hot.verdict);
            c.errors += hres.errors;
            details["hotPublished"] = json!(hres.acked);
            details["hotIngressPerSec"] = json!(hot_rate);
            details["hotDelivered"] = json!(got);
            hs.close();
            c.summary = format!(
                "hot topic saturated at {hot_rate:.0} msg/s; cold p99 {}, max {:.3} ms; broker CPU {:.0}%",
                st.e2e.p99(), st.e2e.max_ms, st.cpu
            );
        } else {
            c.summary = format!(
                "reference: cold p99 {}, max {:.3} ms",
                st.e2e.p99(),
                st.e2e.max_ms
            );
        }
        c.peak_rss_mb = broker.peak_rss_mb();
        c.details = details;
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// transport.*: plaintext vs TLS vs TLS + token auth
// ---------------------------------------------------------------------------

struct Pki {
    cert_path: std::path::PathBuf,
    key_path: std::path::PathBuf,
    client: Arc<tokio_rustls::rustls::ClientConfig>,
}

fn make_pki(dir: &std::path::Path) -> Pki {
    let ca_key = rcgen::KeyPair::generate().expect("ca key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).expect("ca");
    let leaf_key = rcgen::KeyPair::generate().expect("leaf key");
    let leaf = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .expect("leaf params")
        .signed_by(&leaf_key, &ca, &ca_key)
        .expect("leaf");
    let cert_path = dir.join("server.crt");
    let key_path = dir.join("server.key");
    std::fs::write(&cert_path, leaf.pem()).expect("write cert");
    std::fs::write(&key_path, leaf_key.serialize_pem()).expect("write key");
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).expect("root");
    #[allow(deprecated)]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let client = tokio_rustls::rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Pki {
        cert_path,
        key_path,
        client: Arc::new(client),
    }
}

/// A broker with TLS and/or token auth; registers how the bench must reach it.
fn transport_broker(ctx: &Ctx, tls: bool, token: bool) -> (Broker, std::path::PathBuf) {
    let dir = bench_tmp_dir("transport");
    let mut args = Vec::new();
    let mut auth = EndpointAuth::default();
    if tls {
        let pki = make_pki(&dir);
        args.extend([
            "--tls-cert".to_string(),
            pki.cert_path.display().to_string(),
            "--tls-key".to_string(),
            pki.key_path.display().to_string(),
        ]);
        auth.tls = Some(pki.client);
    }
    if token {
        let secret = format!("bench-{:x}", now_ns());
        let file = dir.join("auth.json");
        let spec = json!({"principals": [{
            "id": "bench", "tenant": "desk",
            "roles": ["admin", "operator", "writer", "reader"],
            "topics": ["*"], "tokens": [secret],
        }]});
        std::fs::write(&file, spec.to_string()).expect("write auth file");
        args.extend(["--auth-file".to_string(), file.display().to_string()]);
        auth.token = Some(secret);
    }
    let broker = Broker::spawn_with(&ctx.exe, &ctx.cli.memory_profile, None, vec![], args, tls);
    register_endpoint(&broker.ws_url, auth);
    (broker, dir)
}

async fn handshake_once(url: &str, token: Option<&str>) -> Result<f64, String> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let t0 = Instant::now();
    let mut ws = ws_open(url).await?;
    let mut hello = json!({"op":"HELLO","rid":"h","versions":[1],"client":"stress-bench-hs"});
    if let Some(t) = token {
        hello["token"] = json!(t);
    }
    ws.send(Message::Text(hello.to_string()))
        .await
        .map_err(|e| e.to_string())?;
    loop {
        match tokio::time::timeout(Duration::from_secs(10), ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) if t.contains("WELCOME") => break,
            Ok(Some(Ok(Message::Text(t)))) if t.contains("\"ERROR\"") => return Err(t),
            Ok(Some(Ok(_))) => {}
            _ => return Err("no WELCOME".into()),
        }
    }
    let ms = t0.elapsed().as_secs_f64() * 1e3;
    let _ = ws.close(None).await;
    Ok(ms)
}

pub(crate) async fn transport(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let n = ctx.pick(500usize, 50);
    for (id, tls, token) in [
        ("transport.plain.handshake", false, false),
        ("transport.tls-token.handshake", true, true),
    ] {
        if !ctx.want(id) {
            continue;
        }
        let started = Instant::now();
        let (broker, _dir) = transport_broker(ctx, tls, token);
        let tok = crate::endpoint(&broker.ws_url).token;
        let mut samples = Vec::new();
        let mut errors = 0u64;
        let mut first_err = None;
        let t0 = Instant::now();
        for _ in 0..n {
            match handshake_once(&broker.ws_url, tok.as_deref()).await {
                Ok(ms) => samples.push(ms),
                Err(e) => {
                    errors += 1;
                    first_err.get_or_insert(e);
                }
            }
        }
        let wall = t0.elapsed().as_secs_f64();
        let mut c = CaseResult::new(id, "connect + WS upgrade + HELLO -> WELCOME");
        c.latency = crate::suite::pct_ms(&mut samples);
        c.published = n as u64;
        c.delivered = c.latency.n;
        c.ingress_per_sec = c.latency.n as f64 / wall.max(1e-9);
        c.errors = errors;
        c.peak_rss_mb = broker.peak_rss_mb();
        let accepted = broker
            .metrics()
            .pointer("/transport/accepted")
            .cloned()
            .unwrap_or(Value::Null);
        c.summary = format!(
            "{} sequential handshakes, {:.0}/s{}",
            c.latency.n,
            c.ingress_per_sec,
            first_err
                .map(|e| format!("; first error {e}"))
                .unwrap_or_default()
        );
        c.details =
            json!({"tls": tls, "token": token, "handshakes": n, "transportAccepted": accepted});
        out.cases.push(c.finish(started));
    }
    let (rate, secs, burst_secs) = ctx.pick((20_000.0, 10.0, 5.0), (5_000.0, 2.0, 1.0));
    for (id, tls, token) in [
        ("transport.plain.steady", false, false),
        ("transport.tls.steady", true, false),
        ("transport.tls-token.steady", true, true),
    ] {
        if !ctx.want(id) {
            continue;
        }
        let started = Instant::now();
        let (broker, _dir) = transport_broker(ctx, tls, token);
        let cfg = StreamCfg::new("bench.transport", rate, secs);
        let s = Subs::connect(&broker.ws_url, &cfg.topic, 1, &Value::Null).await;
        let rej = broker.enqueue_rejected();
        let st = drive(&broker.ws_url, broker.pid(), &s, &cfg).await;
        let mut burst = cfg.clone();
        burst.rate = 0.0;
        burst.secs = burst_secs;
        burst.track_ack = false;
        let bt = drive(&broker.ws_url, broker.pid(), &s, &burst).await;
        s.close();
        let mut c = CaseResult::new(id, "E2E at the fixed rate, 1 subscriber");
        fill(&mut c, &st);
        c.delivery("unthrottled: subscribers", &bt.verdict);
        c.errors += bt.res.errors;
        rejected_check(&mut c, &broker, rej);
        c.peak_rss_mb = broker.peak_rss_mb();
        c.summary = format!(
            "{rate:.0} msg/s fixed: ack p99 {}, CPU {:.0}%; unthrottled {:.0} msg/s in / {:.0} out, CPU {:.0}%",
            st.ack.p99(), st.cpu, bt.ingress, bt.egress, bt.cpu
        );
        c.details = json!({
            "tls": tls, "token": token, "offeredRate": rate,
            "publisherAck": st.ack,
            "unthrottledIngressPerSec": bt.ingress,
            "unthrottledEgressPerSec": bt.egress,
            "unthrottledCpuPct": bt.cpu,
        });
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// soak.mixed
// ---------------------------------------------------------------------------

/// Log-linear latency histogram (64 sub-buckets per power of two of microseconds,
/// <1.6% relative error), so long soaks do not keep every sample.
#[derive(Clone)]
pub(crate) struct LogHist {
    counts: Vec<u64>,
    n: u64,
    max_ns: u64,
}

const SUB: u64 = 64;

impl Default for LogHist {
    fn default() -> Self {
        Self {
            counts: vec![0; (SUB * 40) as usize],
            n: 0,
            max_ns: 0,
        }
    }
}

impl LogHist {
    fn index(us: u64) -> usize {
        if us < SUB {
            return us as usize;
        }
        let exp = 63 - us.leading_zeros() as u64;
        let shift = exp - 6;
        let sub = (us >> shift) - SUB;
        ((shift + 1) * SUB + sub) as usize
    }

    fn lower_bound_us(idx: usize) -> u64 {
        let idx = idx as u64;
        if idx < SUB {
            return idx;
        }
        let shift = idx / SUB - 1;
        let sub = idx % SUB;
        (SUB + sub) << shift
    }

    pub fn record(&mut self, ns: u64) {
        let i = Self::index(ns / 1_000).min(self.counts.len() - 1);
        self.counts[i] += 1;
        self.n += 1;
        self.max_ns = self.max_ns.max(ns);
    }

    pub fn merge(&mut self, o: &LogHist) {
        for (a, b) in self.counts.iter_mut().zip(&o.counts) {
            *a += *b;
        }
        self.n += o.n;
        self.max_ns = self.max_ns.max(o.max_ns);
    }

    pub fn pct(&self) -> Pct {
        Pct::of(self.n, self.max_ns as f64 / 1e6, |rank| {
            let mut seen = 0;
            let bucket = self.counts.iter().position(|c| {
                seen += c;
                seen > rank
            });
            bucket.map_or(0.0, |i| Self::lower_bound_us(i) as f64 / 1e3)
        })
    }
}

struct SoakAcc {
    windows: Vec<LogHist>,
    ledger: Ledger,
}

pub(crate) async fn soak(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    if !ctx.want("soak.mixed") {
        return out;
    }
    let started = Instant::now();
    let secs = ctx.cli.soak_secs.max(1) as f64;
    let rate_per_topic = ctx.pick(10_000.0f64, 2_000.0);
    let broker = Broker::spawn(
        &ctx.exe,
        &ctx.cli.memory_profile,
        Some(bench_tmp_dir("soak")),
        vec![],
    );
    let t_start = now_ns();
    let topics = ["soak.orders", "soak.quotes"];
    let per_pub = arrivals(rate_per_topic / 2.0, Duration::from_secs_f64(secs));
    let plans: Vec<Plan> = topics
        .iter()
        .map(|topic| {
            Plan::new(topic, 2, per_pub, |p, m| {
                stream_body(p, 2_500, pad_for(280), m)
            })
        })
        .collect();
    // Per topic: 4 full (timed), 1 filtered (`/venue = 'XNAS'`), 1 delta subscriber.
    let mut accs: Vec<Arc<Mutex<SoakAcc>>> = Vec::new();
    let mut side_ledgers: Vec<[Arc<Mutex<Ledger>>; 2]> = Vec::new();
    let mut keep = Vec::new();
    for (ti, topic) in topics.iter().enumerate() {
        for s in 0..4u32 {
            let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-soak").await;
            let _ = subscribe(
                &mut w,
                &mut r,
                &format!("soak-{ti}-{s}"),
                topic,
                None,
                Value::Null,
                &mut |_| {},
            )
            .await;
            let acc = Arc::new(Mutex::new(SoakAcc {
                windows: Vec::new(),
                ledger: Ledger::new(topic, &plans[ti].manifests),
            }));
            let a2 = acc.clone();
            keep.push((
                w,
                spawn_reader(r, move |t| {
                    if !t.contains("\"op\":\"UPSERT\"") {
                        return;
                    }
                    let now = now_ns();
                    let mut g = a2.lock().expect("soak");
                    if !g.ledger.observe(t) {
                        return;
                    }
                    let ts = crate::find_u64(t, "\"_ts\":").unwrap_or(now);
                    let win = (ts.saturating_sub(t_start) / 1_000_000_000) as usize;
                    if g.windows.len() <= win {
                        g.windows.resize(win + 1, LogHist::default());
                    }
                    g.windows[win].record(now.saturating_sub(ts));
                }),
            ));
            accs.push(acc);
        }
        let ledger = || Ledger::new(topic, &plans[ti].manifests);
        let filtered = Arc::new(Mutex::new(ledger()));
        let delta = Arc::new(Mutex::new(ledger().ids_only()));
        for (sid, filter, extra, ledger) in [
            (
                "filtered",
                Some("/venue = 'XNAS'"),
                Value::Null,
                filtered.clone(),
            ),
            ("delta", None, json!({"delta": true}), delta.clone()),
        ] {
            let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-soak").await;
            let _ = subscribe(
                &mut w,
                &mut r,
                &format!("soak-{ti}-{sid}"),
                topic,
                filter,
                extra,
                &mut |_| {},
            )
            .await;
            keep.push((
                w,
                spawn_reader(r, move |t| {
                    if t.contains("\"op\":\"UPSERT\"") {
                        ledger.lock().expect("soak side").observe(t);
                    }
                }),
            ));
        }
        side_ledgers.push([filtered, delta]);
    }
    let sampling = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let pid = broker.pid();
    let sampler = {
        let sampling = sampling.clone();
        tokio::spawn(async move {
            let mut rss = Vec::new();
            let t0 = Instant::now();
            while sampling.load(Ordering::Relaxed) {
                rss.push((
                    t0.elapsed().as_secs_f64(),
                    proc_status_kb(pid, "VmRSS:") as f64 / 1024.0,
                ));
                tokio::time::sleep(Duration::from_millis(1_000)).await;
            }
            rss
        })
    };
    let p0 = proc_sample(pid);
    let mut pubs = Vec::new();
    for (topic, plan) in topics.iter().zip(&plans) {
        let (url, plan) = (broker.ws_url.clone(), plan.clone());
        let topic = topic.to_string();
        pubs.push(tokio::spawn(async move {
            run_publishers(&url, 2, |p| PubCfg {
                topic: topic.clone(),
                rate: Some(rate_per_topic / 2.0),
                duration: Duration::from_secs_f64(secs),
                total: None,
                window: 16_384,
                body: plan.body(p),
                track_ack: true,
            })
            .await
        }));
    }
    let mut results = Vec::new();
    for p in pubs {
        results.push(p.await.unwrap_or_default());
    }
    let published: Vec<u64> = results.iter().map(|r| r.acked).collect();
    let total_pub: u64 = published.iter().sum();
    let whole: Vec<Expected> = plans
        .iter()
        .zip(&results)
        .map(|(plan, r)| plan.expect(&r.submitted, |_, _| true))
        .collect();
    let xnas: Vec<Expected> = plans
        .iter()
        .zip(&results)
        .map(|(plan, r)| plan.expect(&r.submitted, |_, d| d.contains("\"venue\":\"XNAS\"")))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    let complete = || {
        accs.iter()
            .enumerate()
            .all(|(i, a)| a.lock().expect("soak").ledger.received() >= whole[i / 4].required)
            && side_ledgers.iter().enumerate().all(|(i, [f, d])| {
                f.lock().expect("soak side").received() >= xnas[i].required
                    && d.lock().expect("soak side").received() >= whole[i].required
            })
    };
    while !complete() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let p1 = proc_sample(pid);
    sampling.store(false, Ordering::Relaxed);
    // The sampler's last sleep also leaves time for deliveries nobody should get.
    let rss = sampler.await.unwrap_or_default();
    for (w, h) in keep {
        drop(w);
        h.abort();
    }
    let mut all = LogHist::default();
    let mut windows: Vec<LogHist> = Vec::new();
    let mut full = Verdict::default();
    for (i, a) in accs.iter().enumerate() {
        let g = a.lock().expect("soak");
        full.absorb(g.ledger.settle(&whole[i / 4]));
        for (i, w) in g.windows.iter().enumerate() {
            if windows.len() <= i {
                windows.resize(i + 1, LogHist::default());
            }
            windows[i].merge(w);
            all.merge(w);
        }
    }
    let window_p99: Vec<f64> = windows.iter().filter_map(|w| w.pct().p99_ms).collect();
    let mut sorted = window_p99.clone();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let median_window_p99 = sorted.get(sorted.len() / 2).copied();
    let worst_window_p99 = sorted.last().copied();
    let warm = rss
        .iter()
        .find(|(t, _)| *t >= secs * 0.1)
        .or(rss.first())
        .map(|x| x.1)
        .unwrap_or(0.0);
    let last = rss.last().map(|x| x.1).unwrap_or(0.0);
    let peak = rss.iter().map(|x| x.1).fold(0.0, f64::max);
    let mut c = CaseResult::new(
        "soak.mixed",
        "E2E over the whole soak, 8 audited full subscribers",
    );
    c.latency = all.pct();
    c.published = total_pub;
    c.delivered = full.received;
    c.ingress_per_sec = total_pub as f64 / secs;
    c.egress_per_sec = full.received as f64 / secs;
    c.delivery("full subscribers", &full);
    c.errors = results.iter().map(|r| r.errors).sum();
    c.broker_cpu_pct = cpu_pct(p0, p1);
    c.peak_rss_mb = broker.peak_rss_mb();
    let mut side = Vec::new();
    for (i, [f, d]) in side_ledgers.iter().enumerate() {
        let f = f.lock().expect("soak side").settle(&xnas[i]);
        let d = d.lock().expect("soak side").settle(&whole[i]);
        c.delivery(&format!("{}: filtered subscriber", topics[i]), &f);
        c.delivery(&format!("{}: delta subscriber", topics[i]), &d);
        side.push(json!({"topic": topics[i], "filtered": f.received, "filteredExpected": f.expected, "delta": d.received, "published": published[i]}));
    }
    let mut ack = LogHist::default();
    for r in &results {
        for &ns in &r.ack_lat_ns {
            ack.record(ns as u64);
        }
    }
    c.summary = format!(
        "{secs:.0} s at {:.0} msg/s total: per-second p99 median {}, worst {}; RSS {warm:.0} MB at 10% -> {last:.0} MB at end (peak {peak:.0} MB); ack p99 {}",
        rate_per_topic * 2.0,
        show_ms(median_window_p99, all.n),
        show_ms(worst_window_p99, all.n),
        ack.pct().p99()
    );
    c.details = json!({
        "secs": secs,
        "ratePerTopic": rate_per_topic,
        "windowP99Ms": window_p99,
        "medianWindowP99Ms": median_window_p99,
        "worstWindowP99Ms": worst_window_p99,
        "rssSamplesMb": rss.iter().map(|x| x.1).collect::<Vec<_>>(),
        "rssAfterWarmupMb": warm,
        "rssEndMb": last,
        "rssGrowthMb": last - warm,
        "publisherAck": ack.pct(),
        "sideSubscribers": side,
    });
    out.cases.push(c.finish(started));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_histogram_buckets_round_trip_within_two_percent() {
        for us in [0u64, 1, 63, 64, 65, 100, 1_000, 12_345, 987_654, 10_000_000] {
            let lb = LogHist::lower_bound_us(LogHist::index(us));
            assert!(lb <= us, "{us}: lower bound {lb}");
            assert!(us - lb <= us / 60 + 1, "{us}: lower bound {lb} too coarse");
        }
        let mut h = LogHist::default();
        for i in 1..=1000u64 {
            h.record(i * 1_000_000);
        }
        let p = h.pct();
        assert_eq!(p.n, 1000);
        let near = |v: Option<f64>, want: f64| (v.unwrap() - want).abs() / want < 0.02;
        assert!(near(p.p50_ms, 500.0), "{}", p.p50());
        assert!(near(p.p99_ms, 990.0), "{}", p.p99());
        assert_eq!(p.max_ms, 1000.0);
        assert_eq!(LogHist::default().pct().p50_ms, None);
    }
}
