//! Public sockets exercise one logical owner across all three representations.
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::{atomic::AtomicBool, Arc},
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};
use volts_broker::{BrokerConfig, BrokerRuntime, QueryIndex, ReadFields};
use volts_client::native::{Change, Event, Floor, Profile, Session, Start};
use volts_codec::{Codec, Layout};
use volts_policy::{PrincipalSpec, Role};
use volts_protocol::native::{Publish, SBE_SUBPROTOCOL};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
const SBE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const PROTO: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.pb");
fn quote() -> Value {
    serde_json::from_str(include_str!("../../../spec/sbe/v1/quote.json")).unwrap()
}
fn settings(durable: Option<&std::path::Path>) -> (BrokerConfig, Layout) {
    let (manifest, sidecar): (&[u8], &[u8]) = if durable.is_some() {
        (
            include_bytes!("../../../spec/sbe/v1/quote-durable.yaml"),
            include_bytes!("../../../spec/sbe/v1/quote-durable.layout.json"),
        )
    } else {
        (
            include_bytes!("../../../spec/sbe/v1/quote.yaml"),
            include_bytes!("../../../spec/sbe/v1/quote.layout.json"),
        )
    };
    let schema = Arc::new(volts_schema::manifest::Compiled::parse(manifest).unwrap());
    let layout = Layout::compile(schema.clone(), sidecar).unwrap();
    (
        BrokerConfig {
            codec_registry: true,
            enable_protobuf: true,
            topic_manifests: vec![schema],
            native_data_dir: durable.map(Into::into),
            create_native_root: durable.is_some(),
            native_mixed: true,
            codec_layouts: vec![sidecar.to_vec()],
            volatile_retention_entries: 64,
            sow_max_keys: 256,
            ..Default::default()
        },
        layout,
    )
}

struct Broker {
    rt: BrokerRuntime,
    url: String,
}
impl Drop for Broker {
    fn drop(&mut self) {
        self.rt.mark_shutting_down();
    }
}
impl Broker {
    async fn start(cfg: BrokerConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        let rt = BrokerRuntime::new(cfg).unwrap();
        let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
        let server = rt.clone();
        tokio::spawn(async move { server.run_ws_on(listener, state).await.unwrap() });
        Self { rt, url }
    }
    fn session(&self, profile: Profile, layout: &Layout) -> Session {
        Session::new(
            &self.url,
            profile,
            layout.topic(),
            layout.generation(),
            layout.fingerprint(),
        )
        .timeout(Duration::from_secs(5))
    }
    async fn connect(&self, protocol: Option<&str>, token: Option<&str>) -> (Ws, Value) {
        self.connect_with_receipts(protocol, token, false).await
    }
    async fn connect_with_receipts(
        &self,
        protocol: Option<&str>,
        token: Option<&str>,
        strict: bool,
    ) -> (Ws, Value) {
        let mut request = self.url.as_str().into_client_request().unwrap();
        if let Some(p) = protocol {
            request
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", p.parse().unwrap());
        }
        let (mut ws, response) = connect_async(request).await.unwrap();
        assert_eq!(
            response
                .headers()
                .get("sec-websocket-protocol")
                .map(|v| v.to_str().unwrap()),
            protocol
        );
        let mut capabilities = vec![
            "codec_registry",
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "sbe_fixed_v1",
        ];
        if strict {
            capabilities.push("strict_receipt");
        }
        let w = call(&mut ws, json!({"op":"HELLO","rid":"h","versions":[1],"token":token,"capabilities":capabilities})).await;
        assert_eq!(w["op"], "WELCOME", "{w}");
        (ws, w)
    }
}
// A text heartbeat can precede a binary row, even immediately after SUB_BOUND.
// Keep one deadline across all intervening heartbeats.
async fn delivery_bytes(
    ws: &mut (impl futures_util::Stream<Item = tokio_tungstenite::tungstenite::Result<Message>> + Unpin),
) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await.unwrap().unwrap() {
                Message::Binary(bytes) => return bytes,
                Message::Text(text) => {
                    let v: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(v["op"], "HEARTBEAT", "unexpected control: {v}");
                }
                other => panic!("expected binary delivery, got {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn binary_reader_skips_only_interleaved_heartbeats() {
    let heartbeat = Message::Text(json!({"op":"HEARTBEAT"}).to_string());
    let mut frames = futures_util::stream::iter([
        Ok(heartbeat.clone()),
        Ok(heartbeat),
        Ok(Message::Binary(vec![1, 2])),
        Ok(Message::Binary(vec![3])),
    ]);
    assert_eq!(delivery_bytes(&mut frames).await, [1, 2]);
    assert_eq!(delivery_bytes(&mut frames).await, [3]);
}

async fn recv(ws: &mut Ws) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let m = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
            if v["op"] != "HEARTBEAT" {
                return v;
            }
        }
    })
    .await
    .unwrap()
}
async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    let v = recv(ws).await;
    assert_eq!(v["rid"], req["rid"], "{v} for {req}");
    v
}
fn request(data: Value) -> Value {
    json!({"op":"PUBLISH","topic":"quotes","rid":"w","key":data["symbol"],"data":data})
}
fn bind(layout: &Layout, access: &str) -> Value {
    json!({"op":"BIND","rid":"b","topic":layout.topic(),"generation":layout.generation(),"fingerprint":layout.fingerprint(),"access":access})
}
async fn row(
    sub: &mut volts_client::native::Subscriber,
    change: Change,
    offset: u64,
    seq: u64,
    body: &[u8],
) {
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), sub.receive())
            .await
            .unwrap()
            .unwrap(),
        Event::Row {
            offset,
            version: offset,
            dseq: seq,
            change,
            key: "ACME".into(),
            payload: body.into()
        }
    );
}

#[test]
fn startup_fails_before_mutation_and_selection_is_explicit() {
    let (mut cfg, _) = settings(None);
    cfg.codec_registry = false;
    assert!(BrokerRuntime::new(cfg).is_err());
    let root = tempfile::tempdir().unwrap();
    let (mut cfg, _) = settings(Some(root.path()));
    cfg.codec_layouts.push(cfg.codec_layouts[0].clone());
    assert!(BrokerRuntime::new(cfg).is_err());
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
    let (mut cfg, _) = settings(Some(root.path()));
    cfg.transactions = true;
    assert!(BrokerRuntime::new(cfg).is_err());
    assert_eq!(root.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn handshake_authority_and_malformed_input_do_not_mutate() {
    let (mut config, l) = settings(None);
    let off = Broker::start(Default::default()).await;
    assert!(off
        .session(Profile::Sbe, &l)
        .publisher(Floor::Applied)
        .await
        .is_err());
    let (_, hello) = off.connect(Some("flux.json.v1"), None).await;
    assert!(hello.get("native").is_none());
    config.enable_protobuf = false;
    let b = Broker::start(config).await;
    assert!(b
        .session(Profile::Protobuf, &l)
        .publisher(Floor::Applied)
        .await
        .is_err());
    let (mut json_ws, hello) = b.connect(None, None).await;
    assert!(hello.get("native").is_none());
    assert_eq!(
        call(&mut json_ws, bind(&l, "publish")).await["code"],
        "UNSUPPORTED"
    );
    let (mut ws, w) = b.connect(Some(SBE_SUBPROTOCOL), None).await;
    assert_eq!(w["native"]["protocol"], SBE_SUBPROTOCOL);
    let mut invalid = bind(&l, "publish");
    invalid["generation"] = json!(2);
    assert_eq!(call(&mut ws, invalid).await["code"], "SCHEMA_MISMATCH");
    let id = call(&mut ws, bind(&l, "publish")).await["topicHandle"]
        .as_u64()
        .unwrap() as u32;
    let mut p = Publish {
        topic_handle: id,
        correlation: 7,
        expected_version: None,
        producer: Some(("p", 1)),
        floor: Floor::Applied,
        key: "ACME",
        payload: SBE,
    };
    let good = p.encode(1 << 20).unwrap();
    let mut corrupt = good.clone();
    *corrupt.last_mut().unwrap() = 255;
    for bytes in [
        corrupt,
        [good.clone(), good.clone()].concat(),
        good[..43].to_vec(),
    ] {
        ws.send(Message::Binary(bytes)).await.unwrap();
        assert_eq!(recv(&mut ws).await["op"], "ERROR");
    }
    p.key = "wrong";
    ws.send(Message::Binary(p.encode(1 << 20).unwrap()))
        .await
        .unwrap();
    assert_eq!(recv(&mut ws).await["code"], "BAD_SCHEMA");
    let (mut second, _) = b.connect(Some(SBE_SUBPROTOCOL), None).await;
    assert_ne!(
        call(&mut second, bind(&l, "publish")).await["topicHandle"],
        id
    );
    second.send(Message::Binary(good.clone())).await.unwrap();
    assert_eq!(recv(&mut second).await["code"], "INVALID_HANDLE");
    ws.send(Message::Binary(good)).await.unwrap();
    assert_eq!(recv(&mut ws).await["offset"], "1");
}

#[tokio::test]
async fn mixed_retry_conditional_contention_and_snapshot() {
    let (cfg, l) = settings(None);
    let b = Broker::start(cfg).await;
    let mut a = b
        .session(Profile::Sbe, &l)
        .publisher(Floor::Applied)
        .await
        .unwrap();
    let mut c = b
        .session(Profile::Protobuf, &l)
        .publisher(Floor::Applied)
        .await
        .unwrap();
    let mut j = b.connect(None, None).await.0;
    let mut req = request(quote());
    req["producerId"] = json!("p");
    req["producerSeq"] = json!("1");
    assert_eq!(call(&mut j, req.clone()).await["offset"], "1");
    for (p, bytes) in [(&mut a, SBE), (&mut c, PROTO)] {
        let receipt = p.publish("ACME", bytes, ("p", 1), None).await.unwrap();
        assert!(receipt.duplicate);
        assert_eq!(receipt.offset, 1);
    }
    req["data"]["size"] = json!("42");
    assert_eq!(call(&mut j, req).await["code"], "SEQUENCE_CONFLICT");
    let mut sub = b
        .session(Profile::Protobuf, &l)
        .subscriber(Start::Snapshot, None)
        .await
        .unwrap();
    let (x, y) = tokio::join!(
        a.publish("ACME", SBE, ("p", 2), Some(1)),
        c.publish("ACME", PROTO, ("p", 3), Some(1))
    );
    assert_ne!(x.is_ok(), y.is_ok(), "{x:?} {y:?}");
    assert_eq!(sub.receive().await.unwrap(), Event::Begin { cut: 1 });
    row(&mut sub, Change::Snapshot, 1, 1, PROTO).await;
    assert_eq!(sub.receive().await.unwrap(), Event::End { cut: 1 });
    row(&mut sub, Change::Upsert, 2, 2, PROTO).await;
    assert_eq!(call(&mut j, request(quote())).await["offset"], "3");
    row(&mut sub, Change::Upsert, 3, 3, PROTO).await;
}

#[tokio::test]
async fn membership_exit_reentry_and_delete_agree_for_scan_index_and_replay() {
    for indexed in [false, true] {
        let (mut cfg, l) = settings(None);
        if indexed {
            cfg.query_indexes.push(QueryIndex {
                name: "by_status".into(),
                topic: "quotes".into(),
                fields: vec!["/status".into()],
                scalar: "string".into(),
                kind: "equality".into(),
                unique: false,
                max_bytes: 4096,
                max_keys: 32,
            });
        }
        let b = Broker::start(cfg).await;
        let s = b.session(Profile::Sbe, &l);
        let filter = json!("/status = 'OPEN'");
        let mut live = s.subscriber(Start::Live, Some(&filter)).await.unwrap();
        let mut p = s.publisher(Floor::Applied).await.unwrap();
        let mut doc = quote();
        doc["status"] = json!("FILLED");
        let filled = l.from_json(Codec::Sbe, "ACME", &doc).unwrap();
        for (i, payload) in [SBE, &filled, &filled, SBE, &[]].into_iter().enumerate() {
            p.publish("ACME", payload, ("feed", 1 + i as u64), None)
                .await
                .unwrap();
        }
        row(&mut live, Change::Upsert, 1, 1, SBE).await;
        row(&mut live, Change::FilterExit, 2, 2, &[]).await;
        row(&mut live, Change::Upsert, 4, 3, SBE).await;
        row(&mut live, Change::Delete, 5, 4, &[]).await;
        let mut replay = s.subscriber(Start::After(1), Some(&filter)).await.unwrap();
        assert_eq!(replay.receive().await.unwrap(), Event::Begin { cut: 5 });
        row(&mut replay, Change::FilterExit, 2, 1, &[]).await;
        row(&mut replay, Change::Upsert, 4, 2, SBE).await;
        row(&mut replay, Change::Delete, 5, 3, &[]).await;
        assert_eq!(replay.receive().await.unwrap(), Event::End { cut: 5 });
    }
}

fn grant(id: &str, topics: &[&str]) -> PrincipalSpec {
    PrincipalSpec {
        id: id.into(),
        tenant: "desk".into(),
        roles: vec![Role::Reader, Role::Writer],
        topics: topics.iter().map(|s| s.to_string()).collect(),
        tokens: vec![format!("token-{id}")],
        token_sha256: vec![],
    }
}

#[tokio::test]
async fn policy_filters_projections_and_revocation_barrier() {
    let (mut cfg, l) = settings(None);
    cfg.auth_principals = Some(vec![
        grant("restricted", &["quotes"]),
        grant("full", &["quotes"]),
    ]);
    cfg.read_fields.push(ReadFields {
        principal: "restricted".into(),
        topic: "quotes".into(),
        fields: vec!["symbol".into(), "size".into()],
        predicate: Some(
            json!({"v":1,"op":"eq","field":"/status","value":{"type":"string","value":"OPEN"}}),
        ),
    });
    let b = Broker::start(cfg).await;
    let (mut raw, _) = b
        .connect(Some(SBE_SUBPROTOCOL), Some("token-restricted"))
        .await;
    assert_eq!(
        call(&mut raw, bind(&l, "subscribe")).await["code"],
        "DENIED"
    );
    let mut j = b.connect(None, Some("token-restricted")).await.0;
    let mut full = b.connect(None, Some("token-full")).await.0;
    let ack = call(&mut full, request(quote())).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    let mut watch = json!({"op":"SUBSCRIBE","rid":"r","sid":"s","topic":"quotes","select":["/symbol","/size"],"where":"/price = '123.4500'"});
    assert_eq!(call(&mut j, watch.clone()).await["code"], "DENIED");
    watch["where"] = json!("/size > '9007199254740992'");
    assert_eq!(call(&mut j, watch).await["op"], "ACCEPTED");
    assert_eq!(recv(&mut j).await["op"], "SNAPSHOT_BEGIN");
    let data = &recv(&mut j).await["rows"][0]["data"];
    assert_eq!(data, &json!({"symbol":"ACME","size":"9007199254740993"}));
    assert_eq!(recv(&mut j).await["op"], "SNAPSHOT_END");
    let row = call(
        &mut j,
        json!({"op":"GET","rid":"r","topic":"quotes","key":"ACME"}),
    )
    .await;
    assert_eq!(row["row"]["data"], *data, "{row}");
    let mut filled = quote();
    filled["status"] = json!("FILLED");
    call(&mut full, request(filled)).await;
    let exit = recv(&mut j).await;
    assert_eq!(exit["reason"], "FILTER_EXIT");
    assert!(exit.get("data").is_none());
    assert_eq!(
        call(&mut j, json!({"op":"COUNT","rid":"c","topic":"quotes"})).await["count"],
        "0"
    );
    let change =
        b.rt.auth
            .change("test", json!({}), |hub| {
                hub.upsert(grant("restricted", &["other"]))
            })
            .await
            .unwrap();
    assert_eq!(change["sessionsPending"], 0, "{change}");
    assert_eq!(recv(&mut j).await["code"], "AUTH_REVOKED");
    call(&mut full, request(quote())).await;
    assert_eq!(
        call(&mut j, json!({"op":"PING","rid":"ping"})).await["op"],
        "PONG"
    );
}

#[tokio::test]
async fn query_pages_sort_by_exact_value_and_preserve_cut() {
    let (cfg, _) = settings(None);
    let b = Broker::start(cfg).await;
    let mut ws = b.connect(None, None).await.0;
    for (key, n) in [
        ("A", "9007199254740992"),
        ("B", "9007199254740993"),
        ("C", "9"),
    ] {
        let mut v = quote();
        v["symbol"] = json!(key);
        v["size"] = json!(n);
        assert_eq!(call(&mut ws, request(v)).await["level"], "APPLIED");
    }
    let desc = call(
        &mut ws,
        json!({"op":"DESCRIBE_TOPIC","rid":"d","topic":"quotes"}),
    )
    .await;
    assert_eq!(desc["guarantees"], json!(["memory"]), "{desc}");
    let explain = call(&mut ws,json!({"op":"EXPLAIN_QUERY","rid":"e","topic":"quotes","plan":{"sort":[{"field":"/size","dir":"desc"}]}})).await;
    assert_eq!(explain["op"], "QUERY_EXPLAIN", "{explain}");
    assert_eq!(explain["sourceWatermark"]["offset"], "3");
    assert_eq!(explain["planHash"].as_str().unwrap().len(), 64);
    let page=call(&mut ws,json!({"op":"QUERY","rid":"q","topic":"quotes","plan":{"select":["/size"],"sort":[{"field":"/size","dir":"desc"}]},"pageSize":1})).await;
    assert_eq!(page["rows"][0]["key"], "B", "{page}");
    call(&mut ws, request(quote())).await;
    let next = call(
        &mut ws,
        json!({"op":"QUERY_NEXT","rid":"next","cursor":page["cursor"]}),
    )
    .await;
    assert_eq!(next["rows"][0]["key"], "A", "{next}");
    assert_eq!(next["cut"], page["cut"]);
}

#[tokio::test]
async fn stale_cursors_and_unsupported_commands_are_explicit() {
    let (mut cfg, l) = settings(None);
    cfg.volatile_retention_entries = 2;
    let b = Broker::start(cfg).await;
    let mut ws = b.connect(None, None).await.0;
    for op in [
        json!({"op":"PATCH","rid":"r","topic":"quotes","key":"ACME","baseVersion":"1","ops":[]}),
        json!({"op":"BATCH","rid":"r","entries":[request(quote())]}),
        json!({"op":"PUBLISH","rid":"r","topic":"quotes","key":"ACME","expiration":1,"data":quote()}),
    ] {
        assert_eq!(call(&mut ws, op).await["code"], "UNSUPPORTED");
    }
    for n in 1..=3 {
        assert_eq!(
            call(&mut ws, request(quote())).await["offset"],
            n.to_string()
        );
    }
    let s = b.session(Profile::Sbe, &l);
    assert!(s.subscriber(Start::After(0), None).await.is_err());
    let mut oldest = b.connect(None, None).await.0;
    let start = call(
        &mut oldest,
        json!({"op":"SUBSCRIBE","rid":"b","sid":"epoch","topic":"quotes","bookmark":"EPOCH"}),
    )
    .await;
    assert_eq!(start["op"], "ACCEPTED", "{start}");
    assert_eq!(recv(&mut oldest).await["op"], "REPLAY_BEGIN");
    for offset in ["2", "3"] {
        assert_eq!(recv(&mut oldest).await["offset"], offset);
    }
    assert_eq!(recv(&mut oldest).await["op"], "REPLAY_END");
    let mut live = s.subscriber(Start::After(1), None).await.unwrap();
    assert_eq!(live.receive().await.unwrap(), Event::Begin { cut: 3 });
    row(&mut live, Change::Upsert, 2, 1, SBE).await;
    row(&mut live, Change::Upsert, 3, 2, SBE).await;
    assert_eq!(live.receive().await.unwrap(), Event::End { cut: 3 });
    assert!(s.publisher(Floor::Durable).await.is_err());
    let (mut wire, _) = b.connect(Some(SBE_SUBPROTOCOL), None).await;
    let bound = call(&mut wire, bind(&l, "publish")).await;
    let frame = Publish {
        topic_handle: bound["topicHandle"].as_u64().unwrap() as u32,
        correlation: 55,
        expected_version: None,
        producer: Some(("d", 1)),
        floor: Floor::Durable,
        key: "ACME",
        payload: SBE,
    };
    wire.send(Message::Binary(frame.encode(1 << 20).unwrap()))
        .await
        .unwrap();
    assert_eq!(recv(&mut wire).await["code"], "UNSUPPORTED");
    assert_eq!(call(&mut ws, request(quote())).await["offset"], "4");
}

#[tokio::test]
async fn strict_restart_preserves_exact_bytes_and_retry_ledger() {
    let root = tempfile::tempdir().unwrap();
    let (mut cfg, l) = settings(Some(root.path()));
    cfg.volatile_retention_entries = 1;
    {
        let b = Broker::start(cfg.clone()).await;
        let mut p = b
            .session(Profile::Sbe, &l)
            .publisher(Floor::Durable)
            .await
            .unwrap();
        let a = p.publish("ACME", SBE, ("user", 1), None).await.unwrap();
        assert_eq!(a.achieved, Floor::Durable);
        drop(p);
        b.rt.persist_for_shutdown().await.unwrap();
    }
    cfg.create_native_root = false;
    let mut next = None;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        match BrokerRuntime::new(cfg.clone()) {
            Ok(rt) => {
                next = Some(rt);
                break;
            }
            Err(e) if e.to_string().contains("lock") || e.to_string().contains("temporarily") => {
                continue
            }
            Err(e) => panic!("recovery failed: {e}"),
        }
    }
    drop(next.expect("native root unlocked"));
    let b = Broker::start(cfg).await;
    let mut publisher = b
        .session(Profile::Protobuf, &l)
        .publisher(Floor::Durable)
        .await
        .unwrap();
    let ack = publisher
        .publish("ACME", PROTO, ("user", 1), None)
        .await
        .unwrap();
    assert!(ack.duplicate);
    assert_eq!((ack.achieved, ack.offset), (Floor::Durable, 1));
    let mut sub = b
        .session(Profile::Sbe, &l)
        .subscriber(Start::Snapshot, None)
        .await
        .unwrap();
    assert_eq!(sub.receive().await.unwrap(), Event::Begin { cut: 1 });
    row(&mut sub, Change::Snapshot, 1, 1, SBE).await;
}

#[tokio::test]
async fn alias_grants_share_only_the_canonical_owner() {
    let (mut cfg, _) = settings(None);
    let manifest =
        include_str!("../../../spec/sbe/v1/quote.yaml").replace("topic: quotes", "topic: events");
    let schema = Arc::new(volts_schema::manifest::Compiled::parse(manifest.as_bytes()).unwrap());
    let mut layout: Value = serde_json::from_slice(&cfg.codec_layouts[0]).unwrap();
    layout["topic"] = json!("events");
    layout["manifestHash"] = json!(schema.hash());
    cfg.codec_layouts[0] = serde_json::to_vec(&layout).unwrap();
    let l = Layout::compile(schema.clone(), &cfg.codec_layouts[0]).unwrap();
    cfg.topic_manifests = vec![schema];
    cfg.auth_principals = Some(vec![
        grant("one", &["orders"]),
        grant("two", &["events"]),
        grant("other", &["unrelated"]),
    ]);
    let b = Broker::start(cfg).await;
    let mut legacy = b.connect(None, Some("token-one")).await.0;
    let mut req = request(quote());
    req["topic"] = json!("orders");
    let ack = call(&mut legacy, req.clone()).await;
    assert_eq!(ack["offset"], "1", "{ack}");
    let mut native = b.connect(Some(SBE_SUBPROTOCOL), Some("token-two")).await.0;
    let mut bind_alias = bind(&l, "subscribe");
    bind_alias["topic"] = json!("orders");
    let bound = call(&mut native, bind_alias.clone()).await;
    assert_eq!(bound["topic"], "events", "{bound}");
    let mut denied = b
        .connect(Some(SBE_SUBPROTOCOL), Some("token-other"))
        .await
        .0;
    assert_eq!(call(&mut denied, bind_alias).await["code"], "DENIED");
    req["topic"] = json!("events");
    assert_eq!(call(&mut legacy, req).await["offset"], "2");
    let get = call(
        &mut legacy,
        json!({"op":"GET","topic":"events","rid":"r","key":"ACME"}),
    )
    .await;
    assert_eq!(get["row"]["version"], "2", "{get}");
}

#[tokio::test]
async fn viewport_ties_move_and_delete_follow_the_same_cut() {
    let (cfg, _) = settings(None);
    let b = Broker::start(cfg).await;
    let mut writer = b.connect(None, None).await.0;
    let mut window = b.connect(None, None).await.0;
    for symbol in ["C", "B", "A"] {
        let mut row = quote();
        row["symbol"] = json!(symbol);
        assert_eq!(call(&mut writer, request(row)).await["level"], "APPLIED");
    }
    let start = json!({"op":"SUBSCRIBE_VIEWPORT","rid":"w","subId":"v","topic":"quotes",
        "orderBy":{"field":"/size","direction":"desc"},"offset":0,"limit":2});
    let ok = call(&mut window, start.clone()).await;
    assert_eq!(ok["op"], "ACCEPTED", "{ok}");
    assert_eq!(recv(&mut window).await["committedOffset"], "3");
    let rows = recv(&mut window).await;
    assert_eq!(rows["rows"][0]["key"], "A");
    assert_eq!(rows["rows"][1]["key"], "B");
    assert_eq!(recv(&mut window).await["op"], "VIEWPORT_END");
    let delta = call(
        &mut window,
        json!({"op":"MOVE_VIEWPORT","rid":"m","subId":"v","offset":1,"limit":2}),
    )
    .await;
    assert_eq!(delta["leave"][0]["key"], "A", "{delta}");
    assert_eq!(delta["reposition"][0]["key"], "B");
    assert_eq!(delta["enter"][0]["key"], "C");
    assert_eq!(delta["committedOffset"], "3");
    let deleted = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"d","topic":"quotes","key":"A","delete":true}),
    )
    .await;
    assert_eq!(deleted["offset"], "4", "{deleted}");
    let delta = recv(&mut window).await;
    assert_eq!(delta["committedOffset"], "4");
    assert_eq!(delta["dseq"], "2");
    assert_eq!(delta["leave"][0]["key"], "B");
    assert_eq!(delta["reposition"][0]["key"], "C");
    assert_eq!(delta["enter"], json!([]));
    let end = call(
        &mut window,
        json!({"op":"MOVE_VIEWPORT","rid":"m","subId":"v","offset":0,"limit":1}),
    )
    .await;
    assert_eq!(end["enter"][0]["key"], "B");
    assert_eq!(end["leave"][0]["key"], "C");
    assert_eq!(end["epoch"], ok["epoch"]);
}

#[tokio::test]
async fn exact_live_events_wake_all_readers_and_never_overwrite_a_terminal_row() {
    let (cfg, _) = settings(None);
    let b = Broker::start(cfg).await;
    let mut writer = b.connect(None, None).await.0;
    let mut ws = b.connect(None, None).await.0;
    for sid in ["s1", "s2"] {
        let r = call(
            &mut ws,
            json!({"op":"SUBSCRIBE","rid":"s","sid":sid,"topic":"quotes","mode":"live"}),
        )
        .await;
        assert_eq!(r["op"], "ACCEPTED", "{r}");
    }
    let statuses = ["OPEN", "FILLED", "CANCELED", "REJECTED"];
    for status in statuses {
        let mut v = quote();
        v["status"] = json!(status);
        assert_eq!(call(&mut writer, request(v)).await["level"], "APPLIED");
    }
    let mut counts = [0, 0];
    for _ in 0..8 {
        let event = recv(&mut ws).await;
        let index = match event["sid"].as_str().unwrap() {
            "s1" => 0,
            "s2" => 1,
            _ => panic!("{event}"),
        };
        let i = counts[index];
        assert_eq!(event["data"]["status"], statuses[i], "{event}");
        assert_eq!(event["offset"], (i + 1).to_string());
        assert_eq!(event["dseq"], (i + 1).to_string());
        counts[index] += 1;
    }
    assert_eq!(counts, [4, 4]);
}

#[tokio::test]
async fn replaceable_display_flushes_before_protected_changes_and_honors_a_marker() {
    let (cfg, _) = settings(None);
    let b = Broker::start(cfg).await;
    let mut writer = b.connect(None, None).await.0;
    let mut ws = b.connect(None, None).await.0;
    let sub = json!({"op":"SUBSCRIBE","rid":"s","sid":"d","topic":"quotes","mode":"live",
        "conflationScope":"replaceable_state","conflationMs":60000,
        "criticalEvent":{"field":"/size","equals":"7"}});
    let ack = call(&mut ws, sub).await;
    assert_eq!(ack["op"], "ACCEPTED", "{ack}");
    for (status, size) in [
        ("OPEN", "1"),
        ("OPEN", "2"),
        ("FILLED", "3"),
        ("CANCELED", "4"),
        ("REJECTED", "5"),
        ("OPEN", "6"),
        ("OPEN", "7"),
    ] {
        let mut row = quote();
        row["status"] = json!(status);
        row["size"] = json!(size);
        assert_eq!(call(&mut writer, request(row)).await["level"], "APPLIED");
    }
    for i in 2..=7 {
        let e = recv(&mut ws).await;
        assert_eq!(e["offset"], i.to_string(), "{e}");
        assert_eq!(e["dseq"], (i - 1).to_string());
        assert_eq!(e["data"]["size"], i.to_string());
    }
    let del = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"d","topic":"quotes","key":"ACME","delete":true}),
    )
    .await;
    assert_eq!(del["offset"], "8");
    assert_eq!(recv(&mut ws).await["reason"], "DELETE");
    assert_eq!(
        call(&mut ws, json!({"op":"PING","rid":"check"})).await["op"],
        "PONG"
    );
}

#[tokio::test]
async fn display_timer_and_viewport_rank_survive_superseded_sort_values() {
    let (cfg, _) = settings(None);
    let b = Broker::start(cfg).await;
    let mut w = b.connect(None, None).await.0;
    let mut sub = b.connect(None, None).await.0;
    let mut seed = quote();
    seed["size"] = json!("1");
    call(&mut w, request(seed)).await;
    let accepted=call(&mut sub,json!({"op":"SUBSCRIBE_VIEWPORT","rid":"v","subId":"s","topic":"quotes","orderBy":{"field":"/size","dir":"asc"},"limit":5,"conflationScope":"replaceable_state","conflationMs":30})).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    for op in ["VIEWPORT_BEGIN", "VIEWPORT_ROWS", "VIEWPORT_END"] {
        assert_eq!(recv(&mut sub).await["op"], op);
    }
    for n in 2..=4 {
        let mut update = quote();
        update["size"] = json!(n.to_string());
        assert_eq!(call(&mut w, request(update)).await["level"], "APPLIED");
    }
    loop {
        let delta = recv(&mut sub).await;
        assert_eq!(delta["op"], "VIEWPORT_DELTA", "{delta}");
        assert_eq!(delta["enter"], json!([]));
        assert_eq!(delta["leave"], json!([]));
        assert_eq!(delta["reposition"].as_array().unwrap().len(), 1);
        assert_eq!(
            delta["reposition"][0]["data"]["size"],
            delta["committedOffset"]
        );
        if delta["committedOffset"] == "4" {
            break;
        }
    }
}

#[tokio::test]
async fn protobuf_can_own_the_image_and_invalid_records_never_claim_a_sequence() {
    let (mut cfg, _) = settings(None);
    let mut sidecar: Value = serde_json::from_slice(&cfg.codec_layouts[0]).unwrap();
    sidecar["codecs"] = json!(["protobuf", "sbe"]);
    cfg.codec_layouts[0] = serde_json::to_vec(&sidecar).unwrap();
    let layout = Layout::compile(cfg.topic_manifests[0].clone(), &cfg.codec_layouts[0]).unwrap();
    assert_eq!(layout.canonical(), Codec::Protobuf);
    cfg.enable_protobuf = false;
    assert!(BrokerRuntime::new(cfg.clone()).is_err());
    cfg.enable_protobuf = true;
    let broker = Broker::start(cfg).await;
    let (mut raw, _) = broker
        .connect(Some(volts_protocol::native::PROTOBUF_SUBPROTOCOL), None)
        .await;
    let handle = call(&mut raw, bind(&layout, "publish")).await["topicHandle"]
        .as_u64()
        .unwrap() as u32;
    let mut bad_enum = PROTO.to_vec();
    *bad_enum.last_mut().unwrap() = 99;
    let mut duplicate = PROTO.to_vec();
    duplicate.extend_from_slice(&[40, 1]);
    for payload in [
        bad_enum.as_slice(),
        duplicate.as_slice(),
        &PROTO[..PROTO.len() - 1],
        SBE,
        PROTO,
    ] {
        let publish = Publish {
            topic_handle: handle,
            correlation: 5,
            producer: Some(("pb", 1)),
            expected_version: None,
            floor: Floor::Applied,
            key: "ACME",
            payload,
        };
        raw.send(Message::Binary(publish.encode(1 << 20).unwrap()))
            .await
            .unwrap();
        let result = recv(&mut raw).await;
        if payload == PROTO {
            assert_eq!(result["offset"], "1", "{result}");
        } else {
            assert_eq!(result["code"], "BAD_SCHEMA", "{result}");
        }
    }
    let mut sub = broker
        .session(Profile::Sbe, &layout)
        .subscriber(Start::After(0), None)
        .await
        .unwrap();
    assert_eq!(sub.receive().await.unwrap(), Event::Begin { cut: 1 });
    row(&mut sub, Change::Upsert, 1, 1, SBE).await;
    assert_eq!(sub.receive().await.unwrap(), Event::End { cut: 1 });
    let mut j = broker.connect(None, None).await.0;
    let get = call(
        &mut j,
        json!({"op":"GET","topic":"quotes","rid":"get","key":"ACME"}),
    )
    .await;
    assert_eq!(get["row"]["data"], quote(), "{get}");
}

#[tokio::test]
async fn supplied_seven_step_bid_ask_trace_has_exact_outcomes_and_previous_versions() {
    use volts_protocol::sbe_fixed::{self, SUBPROTOCOL};
    let manifest = include_bytes!("../../../spec/sbe/v1/provisional/quote.yaml");
    let sidecar = include_bytes!("../../../spec/sbe/v1/aapl.layout.json");
    let schema = Arc::new(volts_schema::manifest::Compiled::parse(manifest).unwrap());
    let layout = Layout::compile(schema.clone(), sidecar).unwrap();
    let expected: Value = serde_json::from_slice(include_bytes!(
        "../../../spec/sbe/v1/provisional/trace.json"
    ))
    .unwrap();
    let vectors: Value = serde_json::from_slice(include_bytes!(
        "../../../spec/sbe/v1/provisional/vectors.json"
    ))
    .unwrap();
    let cfg = BrokerConfig {
        topic_manifests: vec![schema.clone()],
        codec_registry: true,
        codec_layouts: vec![sidecar.to_vec()],
        ..Default::default()
    };
    let broker = Broker::start(cfg).await;
    let (mut writer, w) = broker.connect(Some(SUBPROTOCOL), None).await;
    assert_eq!(w["extensions"]["sbe_fixed_v1"]["version"], 1, "{w}");
    let mut reader = broker.connect(Some(SUBPROTOCOL), None).await.0;
    let bind = |access: &str| json!({"op":"BIND","rid":"bind","access":access,"topic":"md.quotes","manifestHash":schema.hash(),"layoutHash":layout.fingerprint()});
    let mut wrong = bind("write");
    wrong["manifestHash"] = json!("wrong");
    assert_eq!(call(&mut writer, wrong).await["code"], "SCHEMA_MISMATCH");
    let input = call(&mut writer, bind("write")).await;
    assert_eq!(input["version"], 0, "{input}");
    assert_eq!(input["blockLength"], 32);
    let output = call(&mut reader, bind("read")).await;
    let subscribed=call(&mut reader,json!({"op":"SUBSCRIBE","rid":"s","sid":"watch","topicHandle":output["topicHandle"],"mode":"live"})).await;
    assert_eq!(subscribed["op"], "SUB_BOUND", "{subscribed}");
    let mut head = 0;
    for event in expected["events"].as_array().unwrap() {
        let mut doc = vectors["logical"].clone();
        if let Some(overrides) = event["overrides"].as_object() {
            doc.as_object_mut().unwrap().extend(overrides.clone());
        }
        let removed = event["op"] == "delete";
        let body = if removed {
            Vec::new()
        } else {
            layout.from_json(Codec::Sbe, "AAPL", &doc).unwrap()
        };
        let publish = Publish {
            key: "AAPL",
            topic_handle: input["topicHandle"].as_u64().unwrap() as u32,
            correlation: event["step"].as_u64().unwrap(),
            producer: event["producer"]
                .as_str()
                .map(|p| (p, event["seq"].as_str().unwrap().parse().unwrap())),
            expected_version: event["expectedVersion"]
                .as_str()
                .map(|s| s.parse().unwrap()),
            floor: Floor::Applied,
            payload: &body,
        };
        writer
            .send(Message::Binary(
                sbe_fixed::encode_publish(&publish, 1 << 20).unwrap(),
            ))
            .await
            .unwrap();
        let result = recv(&mut writer).await;
        assert_eq!(result["rid"], publish.correlation.to_string());
        match event["result"].as_str().unwrap() {
            "duplicate at 1" => {
                assert_eq!(result["duplicate"], true, "{result}");
                assert_eq!(result["offset"], "1");
            }
            "SEQUENCE_CONFLICT" => assert_eq!(result["code"], "SEQUENCE_CONFLICT"),
            level => assert_eq!(result["level"], level, "{result}"),
        }
        if !event["emit"].is_null() {
            let bytes = delivery_bytes(&mut reader).await;
            let delivery = sbe_fixed::decode_delivery(&bytes, 1 << 20);
            let delivery = delivery.unwrap();
            assert_eq!(delivery.previous_version, head);
            assert_ne!(delivery.ingest_ns, 0);
            head += 1;
            assert_eq!(delivery.row.key, "AAPL");
            assert_eq!((delivery.row.dseq, delivery.row.offset), (head, head));
            assert_eq!(delivery.row.payload, body);
            assert_eq!(
                delivery.row.change,
                if removed {
                    Change::Delete
                } else {
                    Change::Upsert
                }
            );
        }
        assert_eq!(event["head"], head);
    }
    let mut json_client = broker.connect(None, None).await.0;
    let read = call(
        &mut json_client,
        json!({"op":"GET","rid":"g","topic":"md.quotes","key":"AAPL"}),
    )
    .await;
    assert_eq!(read["code"], "UNSUPPORTED");
    assert_eq!(
        call(&mut reader, json!({"op":"PING","rid":"done"})).await["op"],
        "PONG"
    );
}

async fn admin(addr: std::net::SocketAddr, path: &str, status: u16) -> Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!("GET /admin/v1/{path}?topic=quotes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        socket.write_all(req.as_bytes()).await.unwrap();
        let mut reply = String::new();
        socket.read_to_string(&mut reply).await.unwrap();
        let (header, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(header.starts_with(&format!("HTTP/1.1 {status} ")), "{header}");
        serde_json::from_str(body).unwrap()
    }).await.unwrap()
}

#[tokio::test]
async fn controls_and_admin_are_separate_from_native_business_conversions() {
    let (mut cfg, l) = settings(None);
    cfg.native_mixed = false;
    let b = Broker::start(cfg).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = b.rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let runtime = b.rt.clone();
    tokio::spawn(async move { runtime.run_admin_on(listener, state).await.unwrap() });
    let (mut j, w) = b.connect(None, None).await;
    assert!(!w["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "codec_registry" || c == "sbe_fixed_v1"));
    assert_eq!(call(&mut j, request(quote())).await["code"], "UNSUPPORTED");
    let (mut raw, w) = b.connect(Some(SBE_SUBPROTOCOL), None).await;
    assert!(!w["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "sbe_fixed_v1"));
    let mut invalid = bind(&l, "publish");
    invalid["generation"] = json!(100);
    assert_eq!(call(&mut raw, invalid).await["code"], "SCHEMA_MISMATCH");
    raw.send(Message::Binary(vec![0; 42])).await.unwrap();
    assert_eq!(recv(&mut raw).await["code"], "INVALID_FRAME");
    let mut p = b
        .session(Profile::Protobuf, &l)
        .publisher(Floor::Applied)
        .await
        .unwrap();
    p.publish("ACME", PROTO, ("p", 1), None).await.unwrap();
    let mut snapshot = b
        .session(Profile::Sbe, &l)
        .subscriber(Start::Snapshot, None)
        .await
        .unwrap();
    assert_eq!(snapshot.receive().await.unwrap(), Event::Begin { cut: 1 });
    row(&mut snapshot, Change::Snapshot, 1, 1, SBE).await;
    assert_eq!(snapshot.receive().await.unwrap(), Event::End { cut: 1 });
    let mut replay = b
        .session(Profile::Protobuf, &l)
        .subscriber(Start::After(0), None)
        .await
        .unwrap();
    assert_eq!(replay.receive().await.unwrap(), Event::Begin { cut: 1 });
    row(&mut replay, Change::Upsert, 1, 1, PROTO).await;
    assert_eq!(replay.receive().await.unwrap(), Event::End { cut: 1 });
    assert_eq!(admin(addr, "sow", 409).await["code"], "UNSUPPORTED");
    let report = admin(addr, "stats", 200).await;
    let registry = &report["codecRegistry"];
    assert_eq!(registry["binds"], 3);
    assert_eq!(registry["bindMismatch"], 1);
    assert_eq!(registry["invalidBinaryFrames"], 1);
    let stats = &report["topics"][0];
    for counter in [
        "receiptControls",
        "protobufInputs",
        "sbeOutputs",
        "protobufOutputs",
        "binaryIngressConversions",
        "binaryEgressConversions",
        "snapshotRows",
        "replayRows",
        "adminRefused",
    ] {
        assert_eq!(stats[counter], 1, "{counter}: {report}");
    }
    for counter in ["sbeInputs", "jsonInputs", "jsonConversions", "liveRows"] {
        assert_eq!(stats[counter], 0, "{counter}: {report}");
    }
}

#[tokio::test]
async fn duplicate_controls_and_mixed_documents_never_claim_a_sequence() {
    let (cfg, layout) = settings(None);
    let broker = Broker::start(cfg).await;
    for profile in [
        SBE_SUBPROTOCOL,
        volts_protocol::native::PROTOBUF_SUBPROTOCOL,
    ] {
        let (mut ws, _) = broker.connect(Some(profile), None).await;
        let valid = bind(&layout, "publish");
        let repeated = valid
            .to_string()
            .replacen('{', r#"{"fingerprint":"unexpected","#, 1);
        ws.send(Message::Text(repeated)).await.unwrap();
        assert_eq!(recv(&mut ws).await["code"], "INVALID_FRAME");
        assert_eq!(call(&mut ws, valid).await["op"], "BOUND");
    }
    let (mut ws, _) = broker.connect(None, None).await;
    let mut write = request(quote());
    write["producerId"] = json!("duplicate-check");
    write["producerSeq"] = json!("1");
    write["expectedVersion"] = json!("0");
    let raw = write.to_string();
    for bad in [
        raw.replacen('{', r#"{"expectedVersion":"1","#, 1),
        raw.replace(r#""price":"#, r#""pr\u0069ce":"bad","price":"#),
        r#"{"op":"QUERY","topic":"quotes","rid":"q","plan":{"limit":1,"limit":2}}"#.to_owned(),
    ] {
        ws.send(Message::Text(bad)).await.unwrap();
        assert_eq!(recv(&mut ws).await["code"], "INVALID_FRAME");
    }
    let ack = call(&mut ws, write).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    assert_eq!(ack["offset"], "1");
    assert_ne!(ack["duplicate"], true);
}

/// Q02-02. Equal request IDs belong to separate connections. Consume the
/// weaker reply last, after the subsequent sync covers its position too.
#[tokio::test]
async fn q02_02_equal_request_ids_preserve_each_sessions_receipt() {
    let root = tempfile::tempdir().unwrap();
    let (cfg, layout) = settings(Some(root.path()));
    let broker = Broker::start(cfg).await;
    let mut sockets = Vec::new();
    let mut reader = broker
        .session(Profile::Sbe, &layout)
        .subscriber(Start::Live, None)
        .await
        .unwrap();
    let mut changed = quote();
    changed["status"] = json!("FILLED");
    let filled = layout.from_json(Codec::Sbe, "ACME", &changed).unwrap();
    for (seq, floor, payload) in [
        (1, Floor::Written, SBE),
        (2, Floor::Durable, filled.as_slice()),
    ] {
        let (mut ws, _) = broker
            .connect_with_receipts(Some(SBE_SUBPROTOCOL), None, true)
            .await;
        let binding = call(&mut ws, bind(&layout, "publish")).await;
        let frame = Publish {
            topic_handle: binding["topicHandle"].as_u64().unwrap() as u32,
            correlation: 55,
            expected_version: None,
            producer: Some(("ledger", seq)),
            floor,
            key: "ACME",
            payload,
        };
        ws.send(Message::Binary(frame.encode(1 << 20).unwrap()))
            .await
            .unwrap();
        // The independent reader establishes commit order without taking
        // either publisher's ACK or relying on a scheduling delay.
        row(&mut reader, Change::Upsert, seq, seq, payload).await;
        sockets.push(ws);
    }
    for (session, offset, achieved) in [(1, "2", "DURABLE"), (0, "1", "WRITTEN")] {
        let ack = recv(&mut sockets[session]).await;
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], "55", "{ack}");
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        assert_eq!(ack["offset"], offset, "{ack}");
        assert_eq!(ack["achieved"], achieved, "{ack}");
    }
}
