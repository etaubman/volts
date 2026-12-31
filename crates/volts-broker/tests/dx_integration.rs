//! End-to-end tests over the public JSON WebSocket.
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use tokio::net::TcpListener;
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn broker() -> (Arc<BrokerRuntime>, String) {
    with_settings(BrokerConfig::default()).await
}

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

use serde_json::Value;

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                assert_eq!(v["rid"], req["rid"], "{v}");
                return v;
            }
        }
    })
    .await
    .unwrap()
}
async fn connect(url: &str, caps: Vec<&str>) -> (Ws, Value) {
    with_token(url, caps, None).await
}

async fn with_token(url: &str, caps: Vec<&str>, token: Option<&str>) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let mut hello =
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"dx-it","capabilities":caps});
    if let Some(token) = token {
        hello["token"] = json!(token);
    }
    let welcome = call(&mut ws, hello).await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    (ws, welcome)
}
async fn seed(ws: &mut Ws, key: &str, n: i64) {
    let ack=call(ws,json!({"op":"PUBLISH","rid":"w","topic":"orders","key":key,"data":{"qty":n,"status":"WORKING"}})).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
}
#[tokio::test]
async fn negotiation_and_ordered_multi_read() {
    let (_rt, url) = broker().await;
    let (mut legacy, w) = connect(&url, vec!["dx_read_v1"]).await;
    assert!(w.get("extensions").is_none());
    let get = json!({"op":"GET","rid":"r","topic":"orders","key":"A"});
    assert_eq!(
        call(&mut legacy, get.clone()).await["code"],
        "UNSUPPORTED_CAPABILITY"
    );
    let (mut ws, w) = connect(&url, vec!["dx_extensions_v1", "dx_read_v1", "dx_queue_v1"]).await;
    assert_eq!(w["extensions"]["dx_read_v1"]["version"], 1, "{w}");
    assert!(w["extensions"].get("dx_queue_v1").is_none());
    seed(&mut ws, "A", 123).await;
    seed(&mut ws, "B", 456).await;
    let reply = call(&mut ws, get).await;
    assert_eq!(reply["row"]["version"], "1", "{reply}");
    assert_eq!(reply["cut"]["offset"], "2");
    let absent = call(
        &mut ws,
        json!({"op":"GET","rid":"not-found","topic":"orders","key":"Z"}),
    )
    .await;
    assert_eq!(absent["cut"], reply["cut"]);
    assert_eq!(absent["found"], false);
    assert!(absent.get("row").is_none() && absent.get("data").is_none());
    let batch = json!({"op":"GET_MANY","rid":"m","topic":"orders","keys":["A","missing","A","B"],"minPosition":reply["cut"]});
    let result = call(&mut ws, batch.clone()).await;
    assert_eq!(result["items"][0], result["items"][2]);
    assert_eq!(
        result["items"][1],
        json!({"key":"missing","found":false}),
        "{result}"
    );
    assert_eq!(result["items"][3]["row"]["data"]["qty"], 456);
    let mut wrong = batch.clone();
    wrong["minPosition"]["generation"] = json!("another");
    assert_eq!(call(&mut ws, wrong).await["code"], "GENERATION_MISMATCH");
    let mut later = batch.clone();
    later["minPosition"]["offset"] = json!("99");
    later["deadlineMs"] = json!(20);
    assert_eq!(call(&mut ws, later).await["code"], "DEADLINE_EXCEEDED");
    let mut large = batch;
    large["keys"] = json!(vec!["A"; 257]);
    assert_eq!(call(&mut ws, large).await["code"], "BAD_SCHEMA");
    assert_eq!(
        call(&mut ws, json!({"op":"COUNT","rid":"c","topic":"orders"})).await["count"],
        "2"
    );
    assert_eq!(
        call(
            &mut ws,
            json!({"op":"QUERY","rid":"q","topic":"orders","plan":{}})
        )
        .await["code"],
        "UNSUPPORTED_CAPABILITY"
    );
}

#[tokio::test]
async fn canonical_explain_scope_and_cursor_mismatch() {
    use volts_policy::{PrincipalSpec, Role};
    let reader = |name: &str| PrincipalSpec {
        id: name.into(),
        tenant: "desk".into(),
        roles: vec![Role::Reader],
        tokens: vec![name.into()],
        topics: vec!["orders".into()],
        token_sha256: vec![],
    };
    let (rt, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![reader("primary"), reader("secondary")]),
        ..Default::default()
    })
    .await;
    {
        let mut owner = rt.engine.write().await;
        for i in 0..3 {
            owner
                .publish(i.to_string(), Some(json!({"qty":i})), false, None, "w")
                .unwrap();
        }
    }
    let caps = vec!["dx_extensions_v1", "dx_query_v1"];
    let (mut first, _) = with_token(&url, caps.clone(), Some("primary")).await;
    let (mut second, _) = with_token(&url, caps, Some("secondary")).await;
    let explain = json!({"rid":"e","op":"EXPLAIN_QUERY","topic":"orders",
        "plan":{"filter":{"v":1,"op":"gte","field":"/qty","param":"min"},"sort":[{"field":"/qty","dir":"asc"}]},
        "params":{"min":{"type":"int","value":"0"}}});
    let mut equivalent = json!({"rid":"other","op":"EXPLAIN_QUERY","topic":"orders",
        "plan":{"sort":[{"nulls":"last","dir":"asc","field":"/qty"}],"filter":{"field":"/qty","op":"gte","param":"x","v":1},"select":[],"limit":1000},
        "params":{"x":{"value":"0","type":"int"}}});
    let initial = call(&mut first, explain.clone()).await;
    assert!(initial["planHash"].is_string(), "{initial}");
    assert_eq!(
        call(&mut first, equivalent.clone()).await["planHash"],
        initial["planHash"]
    );
    assert_ne!(
        call(&mut second, explain.clone()).await["planHash"],
        initial["planHash"]
    );
    equivalent["params"]["x"]["value"] = json!("1");
    assert_ne!(
        call(&mut first, equivalent).await["planHash"],
        initial["planHash"]
    );
    let mut query = explain;
    query["op"] = json!("QUERY");
    query["pageSize"] = json!(1);
    let page = call(&mut first, query).await;
    assert!(page["cursor"].is_string(), "{page}");
    let next = json!({"op":"QUERY_NEXT","rid":"next","cursor":page["cursor"]});
    assert_eq!(
        call(&mut second, next.clone()).await["code"],
        "CURSOR_MISMATCH"
    );
    for (name, value) in [
        ("generation", json!("other")),
        ("plan", json!({"limit":2})),
        ("params", json!({})),
        ("topic", json!("other")),
    ] {
        let mut fake = next.clone();
        fake[name] = value;
        let refused = call(&mut first, fake).await;
        assert_eq!(refused["code"], "CURSOR_MISMATCH", "{refused}");
        assert!(refused.get("rows").is_none());
    }
    assert_eq!(call(&mut first, next).await["rows"][0]["key"], "1");
}

#[tokio::test]
async fn scan_metrics_deadline_and_cursor_release() {
    let (rt, url) = broker().await;
    let (mut client, _) =
        connect(&url, vec!["dx_extensions_v1", "dx_query_v1", "dx_read_v1"]).await;
    for i in 0..10 {
        seed(&mut client, &i.to_string(), i).await;
    }
    let metrics = &rt.counters.queries;
    let query = json!({"op":"QUERY","rid":"one","topic":"orders","plan":{"filter":{"v":1,"op":"gte","field":"/qty","value":{"type":"int","value":"8"}}},"pageSize":1});
    let first = call(&mut client, query.clone()).await;
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.scanned, 10);
    assert!(snapshot.scan_bytes > 0 && snapshot.cursor_bytes > 0);
    let close = call(
        &mut client,
        json!({"op":"QUERY_CANCEL","rid":"close","queryId":"one"}),
    )
    .await;
    assert_eq!(close["op"], "ACK");
    assert_eq!(metrics.snapshot().cursor_bytes, 0);
    let mut waiting = first["cut"].clone();
    waiting["offset"] = json!("200000");
    let slow=call(&mut client,json!({"op":"GET","topic":"orders","rid":"timeout","key":"0","minPosition":waiting,"deadlineMs":20})).await;
    assert_eq!(slow["code"], "DEADLINE_EXCEEDED", "{slow}");
    assert_eq!(metrics.snapshot().expired, 1);
    assert_eq!(metrics.snapshot().cursor_bytes, 0);
    seed(&mut client, "fresh", 900).await;
    let again = call(&mut client, query).await;
    assert!(again["cursor"].is_string(), "{again}");
    let next = json!({"op":"QUERY_NEXT","rid":"q2","cursor":again["cursor"]});
    let second = call(&mut client, next).await;
    assert_eq!(second["done"], false);
    let end = call(
        &mut client,
        json!({"op":"QUERY_NEXT","rid":"q3","cursor":second["cursor"]}),
    )
    .await;
    assert_eq!(end["done"], true);
    assert_eq!(metrics.snapshot().cursor_bytes, 0);
    assert_eq!(metrics.snapshot().scanned, 21);
}

#[tokio::test]
async fn exact_query_and_count_reject_over_budget_without_partial_answer() {
    let (rt, url) = broker().await;
    let (mut reader, _) =
        connect(&url, vec!["dx_extensions_v1", "dx_query_v1", "dx_read_v1"]).await;
    let blob = "Z".repeat(65536);
    let mut count = 0;
    for part in [136, 384] {
        {
            let mut owner = rt.engine.write().await;
            for _ in 0..part {
                owner
                    .publish(
                        format!("{count:04}"),
                        Some(json!({"qty":count,"details":blob})),
                        false,
                        None,
                        "w",
                    )
                    .unwrap();
                count += 1;
            }
        }
        let req = if count < 512 {
            json!({"op":"QUERY","rid":"budget","topic":"orders","plan":{"limit":200},"pageSize":1})
        } else {
            json!({"op":"COUNT","rid":"budget","topic":"orders","filter":{"v":1,"op":"is_missing","field":"/never"}})
        };
        let failure = call(&mut reader, req).await;
        assert_eq!(failure["code"], "QUERY_BUDGET_EXCEEDED", "{failure}");
        for name in ["count", "exact", "rows", "cursor", "cut"] {
            assert!(failure.get(name).is_none(), "{failure}");
        }
    }
    assert_eq!(rt.counters.queries.snapshot().over_budget, 2);
    seed(&mut reader, "new", 999).await;
    let count = call(
        &mut reader,
        json!({"op":"COUNT","topic":"orders","rid":"after"}),
    )
    .await;
    assert_eq!(count["count"], "521", "{count}");
}

#[tokio::test]
async fn pages_pin_cut_and_consume_cursor_once() {
    let (_rt, url) = broker().await;
    let caps = vec!["dx_extensions_v1", "dx_query_v1", "dx_read_v1"];
    let (mut ws, _) = connect(&url, caps.clone()).await;
    let (mut other, _) = connect(&url, caps).await;
    for (k, n) in [("C", 100), ("A", 100), ("B", 200), ("D", 0)] {
        seed(&mut ws, k, n).await
    }
    let filter = json!({"op":"gte","field":"/qty","param":"min","v":1});
    let params = json!({"min":{"type":"int","value":"100"}});
    let query = json!({"op":"QUERY","rid":"p","topic":"orders","plan":{"filter":filter,"sort":[{"field":"/qty","dir":"desc"}],"select":["/qty"]},"params":params,"pageSize":2});
    let count = call(
        &mut ws,
        json!({"op":"COUNT","rid":"c","topic":"orders","filter":filter,"params":params}),
    )
    .await;
    assert_eq!(count["count"], "3", "{count}");
    let page = call(&mut ws, query.clone()).await;
    assert_eq!(page["rows"][0]["key"], "B", "{page}");
    assert_eq!(page["rows"][1]["key"], "A");
    assert_eq!(page["rows"][0]["data"], json!({"qty":200}));
    seed(&mut ws, "C", 5).await;
    let next = json!({"op":"QUERY_NEXT","rid":"n","cursor":page["cursor"]});
    assert_eq!(
        call(&mut other, next.clone()).await["code"],
        "CURSOR_MISMATCH"
    );
    let end = call(&mut ws, next.clone()).await;
    assert_eq!(end["cut"], page["cut"]);
    assert_eq!(end["rows"][0]["data"]["qty"], 100);
    assert_eq!(end["done"], true);
    assert!(end.get("cursor").is_none());
    assert_eq!(call(&mut ws, next).await["code"], "CURSOR_MISMATCH");
    let mut explain = query.clone();
    explain["op"] = json!("EXPLAIN_QUERY");
    explain.as_object_mut().unwrap().remove("pageSize");
    assert_eq!(call(&mut ws, explain).await["strategy"], "scan");
    let primary = json!({"v":1,"op":"eq","field":"/orderId","param":"id"});
    let probe = json!({"op":"EXPLAIN_QUERY","topic":"orders","rid":"primary",
        "plan":{"filter":primary},"params":{"id":{"type":"string","value":"A"}}});
    let direct = call(&mut ws, probe.clone()).await;
    assert_eq!(direct["strategy"], "primary", "{direct}");
    assert_eq!(direct["candidateRows"], 1);
    let none=call(&mut ws,json!({"op":"COUNT","topic":"orders","rid":"residual","filter":{
        "v":1,"op":"and","args":[{"op":"eq","field":"/orderId","value":{"type":"string","value":"A"}},
        {"op":"gt","field":"/qty","value":{"type":"int","value":"9007199254740993"}}]
    }})).await;
    assert_eq!(none["count"], "0", "{none}");
    let mut replacement = probe;
    replacement["params"]["id"]["value"] = json!("C");
    let changed = call(&mut ws, replacement).await;
    assert_ne!(changed["planHash"], direct["planHash"]);
    let mut bad = query.clone();
    bad["plan"]["filter"]["op"] = json!("exec");
    assert_eq!(call(&mut ws, bad).await["code"], "BAD_SCHEMA");
    seed(&mut ws, "C", 100).await;
    let page = call(&mut ws, query).await;
    for _ in 0..2 {
        assert_eq!(
            call(
                &mut ws,
                json!({"op":"QUERY_CANCEL","rid":"cancel","queryId":"p"})
            )
            .await["op"],
            "ACK"
        )
    }
    assert_eq!(
        call(
            &mut ws,
            json!({"op":"QUERY_NEXT","rid":"n","cursor":page["cursor"]})
        )
        .await["code"],
        "CURSOR_MISMATCH"
    );
}

#[tokio::test]
async fn rust_client_negotiates_and_decodes_rows() {
    use volts_client::failover::{FailoverClient, FailoverConfig};
    let (_rt, url) = broker().await;
    let mut client = FailoverClient::connect_dx(FailoverConfig::new([url]))
        .await
        .unwrap();
    assert!(client.supports("dx_query_v1"));
    client
        .publish("orders", "A", json!({"qty":7}))
        .await
        .unwrap();
    let mut topic = client.topic("orders");
    let first = topic.get("A").await.unwrap();
    assert_eq!(first.value.unwrap().data["qty"], 7);
    let missing = topic.get_after("B", Some(&first.cut)).await.unwrap();
    assert!(missing.value.is_none());
    let rows = topic.get_many(&["A", "B", "A"]).await.unwrap();
    assert_eq!(rows.value[0], rows.value[2]);
    let mut received = Vec::new();
    topic
        .query(json!({}), json!({}), 1, |page| {
            received.extend(page.value);
            true
        })
        .await
        .unwrap();
    assert_eq!(received.len(), 1);
    let mut original = Vec::new();
    let mut topic = client.topic("orders");
    topic
        .as_of(&first.cut, json!({}), json!({}), 1, |page| {
            assert_eq!(page.cut, first.cut);
            original.extend(page.value);
            true
        })
        .await
        .unwrap();
    assert_eq!(original, received);
}

async fn event(ws: &mut Ws, op: &str) -> Value {
    let frame = next_frame(ws).await;
    assert_eq!(frame["op"], op, "{frame}");
    frame
}

async fn next_frame(ws: &mut Ws) -> Value {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn live_revision_and_rank_are_atomic() {
    let (_runtime, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    for (k, n) in [("A", 100), ("B", 200), ("C", 50)] {
        seed(&mut writer, k, n).await
    }
    let (mut app, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_viewport_v1"],
    )
    .await;
    let plan = json!({"limit":2,"sort":[{"field":"/qty","dir":"desc"}],"filter":{"v":1,"op":"gte","field":"/qty","param":"n"}});
    let accepted=call(&mut app,json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":plan,"params":{"n":{"type":"int","value":"0"}}})).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    let epoch = accepted["epoch"].clone();
    let start = event(&mut app, "SNAPSHOT_BEGIN").await;
    assert_eq!(start["dseq"], "1");
    assert_eq!(event(&mut app, "ROWS").await["rows"][0]["key"], "B");
    assert_eq!(event(&mut app, "ROWS").await["rows"][0]["key"], "A");
    assert_eq!(event(&mut app, "SNAPSHOT_END").await["count"], 2);
    seed(&mut writer, "C", 300).await;
    assert_eq!(event(&mut app, "QUERY_DIFF_BEGIN").await["fromRevision"], 1);
    assert_eq!(event(&mut app, "REMOVE").await["key"], "A");
    for (rank, key) in ["C", "B"].into_iter().enumerate() {
        let frame = event(&mut app, "UPSERT").await;
        assert_eq!(frame["rank"], rank);
        assert_eq!(frame["key"], key);
    }
    let end = event(&mut app, "QUERY_DIFF_END").await;
    assert_eq!(end["cut"]["offset"], "4");
    let edit = json!({"op":"MODIFY_QUERY","sid":"desk","rid":"m","epoch":epoch,"expectedRevision":1,"params":{"n":{"type":"int","value":"250"}}});
    assert_eq!(call(&mut app, edit.clone()).await["revision"], 2);
    assert_eq!(event(&mut app, "QUERY_DIFF_BEGIN").await["toRevision"], 2);
    assert_eq!(event(&mut app, "REMOVE").await["key"], "B");
    assert_eq!(event(&mut app, "QUERY_DIFF_END").await["count"], 1);
    assert_eq!(call(&mut app, edit).await["code"], "REVISION_CONFLICT");
    let moved=call(&mut app,json!({"op":"MODIFY_VIEWPORT","rid":"w","subId":"desk","expectedRevision":2,"offset":1,"limit":2})).await;
    assert_eq!(moved["revision"], 3, "{moved}");
    event(&mut app, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut app, "REMOVE").await["key"], "C");
    assert_eq!(event(&mut app, "QUERY_DIFF_END").await["count"], 0);
    app.send(Message::Text(
        json!({"op":"UNSUBSCRIBE","sid":"desk","rid":"exit","epoch":epoch}).to_string(),
    ))
    .await
    .unwrap();
    assert_eq!(event(&mut app, "END").await["epoch"], epoch);
    assert_eq!(event(&mut app, "ACK").await["rid"], "exit");
}

fn history_feed() -> Value {
    json!({"op":"SUBSCRIBE_CHANGES","sid":"audit","topic":"orders","rid":"changes","includeBefore":true,"includeAfter":true})
}

#[tokio::test]
async fn changefeed_revoked_row_emits_a_projected_exit_without_disclosing_the_new_image() {
    use volts_policy::{PrincipalSpec, Role};
    let (rt, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![PrincipalSpec {
            id: "trader".into(),
            tenant: "D".into(),
            roles: vec![Role::Reader],
            topics: vec!["orders".into()],
            tokens: vec!["desk-user".into()],
            token_sha256: vec![],
        }]),
        read_fields: vec![volts_broker::ReadFields {
            principal: "trader".into(),
            topic: "orders".into(),
            fields: vec!["qty".into()],
            predicate: Some(
                json!({"v":1,"op":"eq","field":"/desk","value":{"type":"string","value":"north"}}),
            ),
        }],
        ..Default::default()
    })
    .await;
    let (mut user, _) = with_token(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_changefeed_v1",
        ],
        Some("desk-user"),
    )
    .await;
    let put = |desk: &str, n: i64| json!({"desk":desk,"qty":n,"cost":"restricted"});
    rt.engine
        .write()
        .await
        .publish("A".into(), Some(put("north", 10)), false, None, "1")
        .unwrap();
    let start = call(&mut user, history_feed()).await;
    assert_eq!(start["op"], "ACCEPTED", "{start}");
    let checkpoint = start["sourceCut"][0].clone();
    rt.engine
        .write()
        .await
        .publish("A".into(), Some(put("south", 98579)), false, None, "2")
        .unwrap();
    let removed = event(&mut user, "CHANGE").await;
    assert_eq!(removed["kind"], "FILTER_EXIT");
    assert_eq!(removed["reason"], "POLICY_EXIT");
    assert_eq!(removed["before"]["data"], json!({"qty":10}));
    assert_eq!(removed["after"], Value::Null);
    for term in ["98579", "south", "north", "restricted", "cost", "desk"] {
        assert!(!removed.to_string().contains(term), "{removed}");
    }
    let get = call(
        &mut user,
        json!({"op":"GET","rid":"read","topic":"orders","key":"A"}),
    )
    .await;
    assert_eq!(get["found"], false);
    let count = call(
        &mut user,
        json!({"op":"COUNT","rid":"num","topic":"orders"}),
    )
    .await;
    assert_eq!(count["count"], "0", "{count}");
    {
        let mut owner = rt.engine.write().await;
        for (desk, n) in [("south", 8559), ("north", 50)] {
            owner
                .publish("A".into(), Some(put(desk, n)), false, None, "commit")
                .unwrap();
        }
    }
    let added = event(&mut user, "CHANGE").await;
    assert_eq!(added["dseq"], "2");
    assert_eq!(added["kind"], "INSERT");
    assert_eq!(added["before"], Value::Null);
    assert_eq!(added["after"]["data"], json!({"qty":50}));
    let (mut retry, _) = with_token(
        &url,
        vec!["dx_extensions_v1", "dx_changefeed_v1"],
        Some("desk-user"),
    )
    .await;
    let mut replay = history_feed();
    replay["after"] = checkpoint;
    assert_eq!(call(&mut retry, replay).await["op"], "ACCEPTED");
    for expected in [removed, added] {
        let actual = event(&mut retry, "CHANGE").await;
        for field in [
            "key",
            "offset",
            "kind",
            "before",
            "after",
            "generation",
            "dseq",
        ] {
            assert_eq!(actual[field], expected[field], "{field}");
        }
    }
}

#[tokio::test]
async fn changefeed_filter_enter_exit_expiration_and_retry_equal_exact_replay() {
    let (runtime, url) = broker().await;
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let mut source = history_feed();
    source["where"] = json!({"v":1,"op":"gte","field":"/qty","value":{"type":"int","value":"100"}});
    source["select"] = json!(["/qty"]);
    let ready = call(&mut app, source.clone()).await;
    assert_eq!(ready["op"], "ACCEPTED", "{ready}");
    let (mut writer, _) = connect(&url, vec![]).await;
    let mut publish = json!({"op":"PUBLISH","rid":"seed","topic":"orders","key":"A","data":{"qty":1},"producerId":"orders-ui","producerSeq":"1"});
    for (i, n) in [1, 123, 23].iter().enumerate() {
        publish["data"]["qty"] = json!(n);
        publish["producerSeq"] = json!((i + 1).to_string());
        let first = call(&mut writer, publish.clone()).await;
        assert_eq!(first["level"], "APPLIED", "{first}");
        let repeated = call(&mut writer, publish.clone()).await;
        assert_eq!(repeated["duplicate"], true, "{repeated}");
    }
    {
        let mut owner = runtime.engine.write().await;
        owner
            .publish_with_expiration(
                "T".into(),
                Some(json!({"qty":400})),
                false,
                None,
                "expire",
                Some(Duration::from_secs(1)),
                None,
            )
            .unwrap();
        owner.tick(std::time::Instant::now() + Duration::from_secs(2));
        assert_eq!(owner.committed_offset(), 5);
    }
    let mut received = vec![];
    for (seq, (op, prior, next)) in [
        ("INSERT", None, Some(123)),
        ("FILTER_EXIT", Some(123), None),
        ("INSERT", None, Some(400)),
        ("EXPIRE", Some(400), None),
    ]
    .into_iter()
    .enumerate()
    {
        let change = event(&mut app, "CHANGE").await;
        assert_eq!(change["dseq"], (seq + 1).to_string());
        assert_eq!(change["offset"], (seq + 2).to_string());
        assert_eq!(change["kind"], op, "{change}");
        assert_eq!(change["before"]["data"]["qty"], json!(prior));
        assert_eq!(change["after"]["data"]["qty"], json!(next));
        received.push(change);
    }
    let (mut reader, _) = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    source["after"] = ready["sourceCut"][0].clone();
    assert_eq!(call(&mut reader, source).await["op"], "ACCEPTED");
    for expected in received {
        assert_eq!(event(&mut reader, "CHANGE").await, expected);
    }
}

#[tokio::test]
async fn changes_replay_before_after_without_future_images() {
    let (_runtime, url) = broker().await;
    let (mut writer, _) = connect(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    seed(&mut writer, "A", 100).await;
    let at = call(
        &mut writer,
        json!({"op":"GET","topic":"orders","key":"A","rid":"g"}),
    )
    .await;
    seed(&mut writer, "A", 200).await;
    seed(&mut writer, "A", 300).await;
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let info=call(&mut app,json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","after":at["cut"],"includeBefore":true,"includeAfter":true,"select":["/qty"]})).await;
    assert_eq!(info["op"], "ACCEPTED", "{info}");
    for n in [1, 2] {
        let change = event(&mut app, "CHANGE").await;
        assert_eq!(change["before"]["data"], json!({"qty":100*n}), "{change}");
        assert_eq!(change["after"]["data"], json!({"qty":100*(n+1)}));
        assert_eq!(change["offset"], (n + 1).to_string());
    }
    let ack = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"del","topic":"orders","key":"A","delete":true}),
    )
    .await;
    assert_eq!(ack["level"], "APPLIED");
    let removed = event(&mut app, "CHANGE").await;
    assert_eq!(removed["kind"], "DELETE");
    assert_eq!(removed["before"]["data"]["qty"], 300);
    assert_eq!(removed["after"], Value::Null);
}

#[tokio::test]
async fn subscriber_build_fences_both_updates_inside_and_ahead_of_the_first_slice() {
    let (rt, url) = broker().await;
    {
        let mut source = rt.engine.write().await;
        for i in 0..1024 {
            source
                .publish(
                    format!("{i:04}"),
                    Some(json!({"qty":1,"status":"WORKING"})),
                    false,
                    None,
                    "seed",
                )
                .unwrap();
        }
    }
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_aggregate_v1"]).await;
    let req = json!({"op":"SUBSCRIBE_AGGREGATE","rid":"bind","sid":"by-desk","topic":"orders",
        "groupBy":["/status"],"measures":[{"as":"total","fn":"sum","field":"/qty"},{"as":"n","fn":"count"}]});
    // Queue the writer behind the reader acquiring the initial cut. On a
    // current-thread runtime, the first image slice yields to this writer.
    let cut = rt.engine.write().await;
    let base = cut.committed_offset();
    app.send(Message::Text(req.to_string())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(cut);
    tokio::task::yield_now().await;
    {
        let mut source = rt.engine.write().await;
        for (name, value) in [("0000", 2), ("1023", 3)] {
            source
                .publish(
                    name.into(),
                    Some(json!({"qty":value,"status":"WORKING"})),
                    false,
                    None,
                    "advance",
                )
                .unwrap();
        }
    }
    let accepted = event(&mut app, "ACCEPTED").await;
    let begin = event(&mut app, "SNAPSHOT_BEGIN").await;
    assert_eq!(begin["cut"]["offset"], base.to_string());
    assert_eq!(begin["cut"], accepted["sourceCut"][0]);
    let totals = event(&mut app, "ROWS").await;
    assert_eq!(totals["rows"][0]["data"]["total"], "1024");
    assert_eq!(totals["rows"][0]["data"]["n"], "1024");
    assert_eq!(event(&mut app, "SNAPSHOT_END").await["cut"], begin["cut"]);
    for (step, total) in [(1, "1025"), (2, "1027")] {
        let start = event(&mut app, "QUERY_DIFF_BEGIN").await;
        let update = event(&mut app, "UPSERT").await;
        assert_eq!(update["data"]["total"], total);
        assert_eq!(update["data"]["n"], "1024");
        let end = event(&mut app, "QUERY_DIFF_END").await;
        assert_eq!(end["cut"], start["cut"]);
        assert_eq!(end["cut"]["offset"], (base + step).to_string());
    }
}

#[tokio::test]
async fn aggregates_retract_old_group_and_having() {
    let (_runtime, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    seed(&mut writer, "A", 99).await;
    seed(&mut writer, "B", 50).await;
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_aggregate_v1"]).await;
    let reply=call(&mut app,json!({"op":"SUBSCRIBE_AGGREGATE","rid":"a","sid":"sizes","topic":"orders",
        "groupBy":["/status"],"measures":[{"as":"total","fn":"sum","field":"/qty"},{"as":"n","fn":"count"},{"as":"low","fn":"min","field":"/qty"}],
        "having":{"v":1,"op":"gte","field":"/total","value":{"type":"int","value":"100"}}})).await;
    assert_eq!(reply["op"], "ACCEPTED", "{reply}");
    event(&mut app, "SNAPSHOT_BEGIN").await;
    let row = event(&mut app, "ROWS").await;
    assert_eq!(
        row["rows"][0]["data"],
        json!({"status":"WORKING","total":"149","n":"2","low":"50"})
    );
    event(&mut app, "SNAPSHOT_END").await;
    seed(&mut writer, "B", 75).await;
    event(&mut app, "QUERY_DIFF_BEGIN").await;
    let updated = event(&mut app, "UPSERT").await;
    assert_eq!(updated["data"]["total"], "174");
    assert_eq!(updated["data"]["low"], "75");
    event(&mut app, "QUERY_DIFF_END").await;
    call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"f","topic":"orders","key":"B","data":{"status":"FILLED"}}),
    )
    .await;
    event(&mut app, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut app, "REMOVE").await["reason"], "HAVING_EXIT");
    assert_eq!(event(&mut app, "QUERY_DIFF_END").await["count"], 0);
}

#[tokio::test]
async fn conditional_insert_serializes_retry_and_tombstone() {
    let (_runtime, url) = broker().await;
    let caps = vec!["dx_extensions_v1", "dx_read_v1", "dx_conditional_insert_v1"];
    let (mut c1, _) = connect(&url, caps.clone()).await;
    let (mut c2, _) = connect(&url, caps).await;
    let insert = json!({"op":"PUBLISH","topic":"orders","rid":"once","key":"K","data":{"qty":12},"ifAbsent":true,"producerId":"test","producerSeq":"1"});
    let (mut old, _) = connect(&url, vec![]).await;
    assert_eq!(
        call(&mut old, insert.clone()).await["code"],
        "UNSUPPORTED_CAPABILITY"
    );
    let mut rival = insert.clone();
    rival["producerId"] = json!("second");
    let (first, second) = tokio::join!(call(&mut c1, insert.clone()), call(&mut c2, rival.clone()));
    let mut levels = [first["level"].as_str(), second["level"].as_str()];
    levels.sort();
    assert_eq!(
        levels,
        [Some("APPLIED"), Some("REJECTED")],
        "{first} {second}"
    );
    let mut winner = if first["level"] == "APPLIED" {
        insert
    } else {
        rival
    };
    let retry = call(&mut c1, winner.clone()).await;
    assert_eq!(retry["offset"], "1", "{retry}");
    assert_eq!(retry["duplicate"], true, "{retry}");
    winner["data"]["qty"] = json!(300);
    let conflict = call(&mut c1, winner.clone()).await;
    assert_eq!(conflict["code"], "SEQUENCE_CONFLICT", "{conflict}");
    let deleted = call(
        &mut c1,
        json!({"op":"PUBLISH","rid":"del","topic":"orders","key":"K","delete":true}),
    )
    .await;
    assert_eq!(deleted["offset"], "2");
    winner["producerSeq"] = json!("2");
    assert_eq!(call(&mut c1, winner).await["offset"], "3");
    let image = call(
        &mut c1,
        json!({"op":"GET","topic":"orders","rid":"read","key":"K"}),
    )
    .await;
    assert_eq!(image["row"]["version"], "3");
    assert_eq!(image["row"]["data"]["qty"], 300);
}

async fn rpc_socket(url: &str, token: Option<&str>) -> Ws {
    let (ws, welcome) = with_token(url, vec!["dx_extensions_v1", "dx_rpc_v1"], token).await;
    assert_eq!(
        welcome["extensions"]["dx_rpc_v1"]["version"], 1,
        "{welcome}"
    );
    ws
}

fn invoke(n: usize) -> Value {
    json!({"op":"REQUEST","rid":format!("call-{n}"),"service":"pricing","correlationId":format!("trade-{n}"),"payload":{"ordinal":n},"deadlineMs":10000})
}

fn response(item: &Value) -> Value {
    json!({"op":"RESPOND","rid":"reply","handlerToken":item["handlerToken"],"correlationId":item["correlationId"],"result":item["payload"]})
}

async fn register_handler(worker: &mut Ws, credit: usize) {
    let accepted=call(worker,json!({"op":"SUBSCRIBE_REQUESTS","service":"pricing","sid":"h","rid":"offer","maxInFlight":credit})).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
}

#[tokio::test]
async fn rpc_reverse_order_and_exact_pending_limit() {
    let (_runtime, url) = broker().await;
    let mut handler = rpc_socket(&url, None).await;
    let mut caller = rpc_socket(&url, None).await;
    let mut spare = rpc_socket(&url, None).await;
    register_handler(&mut handler, 128).await;
    register_handler(&mut spare, 1).await;
    let mut deliveries = vec![];
    for index in 0..128 {
        let reply = call(&mut caller, invoke(index)).await;
        assert_eq!(reply["op"], "REQUEST_ACCEPTED", "{reply}");
        let socket = if index == 1 { &mut spare } else { &mut handler };
        let delivery = event(socket, "REQUEST_DELIVERY").await;
        assert_eq!(delivery["correlationId"], reply["correlationId"]);
        deliveries.push(delivery);
    }
    assert_eq!(call(&mut caller, invoke(128)).await["code"], "BUSY");
    for (index, delivery) in deliveries.iter().enumerate().rev() {
        let socket = if index == 1 { &mut spare } else { &mut handler };
        let answer = response(delivery);
        assert_eq!(call(socket, answer.clone()).await["op"], "ACK");
        let reply = event(&mut caller, "RESPONSE").await;
        assert_eq!(reply["result"]["ordinal"], index);
        assert_eq!(reply["correlationId"], invoke(index)["correlationId"]);
        assert_eq!(reply["rid"], invoke(index)["rid"]);
        if index == 1 || index == 0 {
            assert_eq!(call(socket, answer).await["code"], "INVALID_HANDLER_TOKEN");
        }
    }
    // A second terminal frame for any call would precede this barrier.
    assert_eq!(
        call(&mut caller, invoke(128)).await["op"],
        "REQUEST_ACCEPTED"
    );
}

#[tokio::test]
async fn rpc_cancellation_races_have_exactly_one_terminal() {
    let (_runtime, url) = broker().await;
    let mut handler = rpc_socket(&url, None).await;
    let mut caller = rpc_socket(&url, None).await;
    register_handler(&mut handler, 1).await;
    for i in 0..32 {
        let request = invoke(i);
        let accept = call(&mut caller, request.clone()).await;
        assert_eq!(accept["op"], "REQUEST_ACCEPTED", "{accept}");
        let delivery = event(&mut handler, "REQUEST_DELIVERY").await;
        let cancel =
            json!({"op":"CANCEL_REQUEST","rid":"cancel","correlationId":request["correlationId"]});
        let submit = caller.send(Message::Text(cancel.to_string()));
        let reply = handler.send(Message::Text(response(&delivery).to_string()));
        let (c, r) = tokio::join!(submit, reply);
        c.unwrap();
        r.unwrap();
        let first = next_frame(&mut caller).await;
        let second = next_frame(&mut caller).await;
        let (ack, result) = if first["rid"] == "cancel" {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(ack["op"], "ACK", "{ack}");
        assert_eq!(ack["rid"], "cancel");
        assert_eq!(result["rid"], request["rid"]);
        assert_eq!(result["correlationId"], request["correlationId"]);
        let mut handled = next_frame(&mut handler).await;
        if result["op"] == "RESPONSE" {
            assert_eq!(result["result"]["ordinal"], i);
            assert_eq!(handled["op"], "ACK");
        } else {
            assert_eq!(result["code"], "CANCELED");
            let other = next_frame(&mut handler).await;
            let canceled = if handled["op"] == "ERROR" {
                other
            } else {
                std::mem::replace(&mut handled, other)
            };
            assert_eq!(canceled["op"], "REQUEST_CANCELED");
            assert_eq!(canceled["handlerToken"], delivery["handlerToken"]);
            assert_eq!(handled["code"], "INVALID_HANDLER_TOKEN");
        }
    }
    assert_eq!(
        call(&mut caller, invoke(32)).await["op"],
        "REQUEST_ACCEPTED"
    );
}

#[tokio::test]
async fn rpc_roles_tenants_and_caller_disconnect_return_credit() {
    use volts_policy::{PrincipalSpec, Role};
    let principal = |id: &str, role: Role, tenant: &str| PrincipalSpec {
        id: id.into(),
        tenant: tenant.into(),
        roles: vec![role],
        tokens: vec![id.into()],
        topics: vec!["rpc.pricing".into()],
        token_sha256: vec![],
    };
    let (_runtime, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![
            principal("app", Role::Writer, "desk"),
            principal("worker", Role::Reader, "desk"),
            principal("stranger", Role::Reader, "elsewhere"),
            principal("outside", Role::Writer, "elsewhere"),
        ]),
        ..Default::default()
    })
    .await;
    let mut app = rpc_socket(&url, Some("app")).await;
    let mut worker = rpc_socket(&url, Some("worker")).await;
    let mut outside = rpc_socket(&url, Some("outside")).await;
    let mut stranger = rpc_socket(&url, Some("stranger")).await;
    let denied=call(&mut app,json!({"op":"SUBSCRIBE_REQUESTS","service":"pricing","sid":"bad","rid":"register","maxInFlight":1})).await;
    assert_eq!(denied["code"], "NOT_ENTITLED", "{denied}");
    register_handler(&mut worker, 1).await;
    assert_eq!(call(&mut worker, invoke(7)).await["code"], "NOT_ENTITLED");
    assert_eq!(
        call(&mut outside, invoke(7)).await["code"],
        "SERVICE_UNAVAILABLE"
    );
    register_handler(&mut stranger, 1).await;
    assert_eq!(call(&mut app, invoke(7)).await["op"], "REQUEST_ACCEPTED");
    let delivery = event(&mut worker, "REQUEST_DELIVERY").await;
    assert_eq!(
        call(&mut stranger, response(&delivery)).await["code"],
        "INVALID_HANDLER_TOKEN"
    );
    app.close(None).await.unwrap();
    let cancel = event(&mut worker, "REQUEST_CANCELED").await;
    assert_eq!(cancel["handlerToken"], delivery["handlerToken"]);
    let mut reopened = rpc_socket(&url, Some("app")).await;
    assert_eq!(
        call(&mut reopened, invoke(7)).await["op"],
        "REQUEST_ACCEPTED"
    );
    let next = event(&mut worker, "REQUEST_DELIVERY").await;
    assert_ne!(delivery["handlerToken"], next["handlerToken"]);
    assert_eq!(
        call(&mut worker, response(&delivery)).await["code"],
        "INVALID_HANDLER_TOKEN"
    );
    assert_eq!(call(&mut worker, response(&next)).await["op"], "ACK");
    assert_eq!(
        event(&mut reopened, "RESPONSE").await["result"]["ordinal"],
        7
    );
}

#[tokio::test]
async fn rpc_credit_token_fencing_cancellation_and_timeout() {
    let (_runtime, url) = broker().await;
    let offers = vec!["dx_extensions_v1", "dx_rpc_v1"];
    let (mut worker, _) = connect(&url, offers.clone()).await;
    let (mut caller, _) = connect(&url, offers.clone()).await;
    let (mut other, _) = connect(&url, offers).await;
    let mut request = json!({"op":"REQUEST","rid":"x","service":"pricing","correlationId":"order","payload":{"qty":"40"},"deadlineMs":2000});
    assert_eq!(
        call(&mut caller, request.clone()).await["code"],
        "SERVICE_UNAVAILABLE"
    );
    let reply=call(&mut worker,json!({"op":"SUBSCRIBE_REQUESTS","rid":"listen","service":"pricing","sid":"pricing","maxInFlight":1})).await;
    assert_eq!(reply["op"], "ACCEPTED", "{reply}");
    assert_eq!(
        call(&mut caller, request.clone()).await["op"],
        "REQUEST_ACCEPTED"
    );
    let first = event(&mut worker, "REQUEST_DELIVERY").await;
    assert_eq!(first["payload"]["qty"], "40");
    assert_eq!(call(&mut other, request.clone()).await["code"], "BUSY");
    let answer = json!({"op":"RESPOND","rid":"ok","handlerToken":first["handlerToken"],"correlationId":"order","result":{"price":"100.0100"}});
    assert_eq!(
        call(&mut other, answer.clone()).await["code"],
        "INVALID_HANDLER_TOKEN"
    );
    assert_eq!(call(&mut worker, answer.clone()).await["op"], "ACK");
    assert_eq!(
        event(&mut caller, "RESPONSE").await["result"]["price"],
        "100.0100"
    );
    assert_eq!(
        call(&mut worker, answer).await["code"],
        "INVALID_HANDLER_TOKEN"
    );

    request["rid"] = json!("another");
    assert_eq!(
        call(&mut caller, request.clone()).await["op"],
        "REQUEST_ACCEPTED"
    );
    let started = event(&mut worker, "REQUEST_DELIVERY").await;
    let cancel = call(
        &mut caller,
        json!({"op":"CANCEL_REQUEST","correlationId":"order","rid":"cancel"}),
    )
    .await;
    assert_eq!(cancel["op"], "ACK");
    assert_eq!(event(&mut caller, "ERROR").await["code"], "CANCELED");
    assert_eq!(
        event(&mut worker, "REQUEST_CANCELED").await["handlerToken"],
        started["handlerToken"]
    );
    request["deadlineMs"] = json!(100);
    assert_eq!(
        call(&mut caller, request.clone()).await["op"],
        "REQUEST_ACCEPTED"
    );
    let late = event(&mut worker, "REQUEST_DELIVERY").await;
    assert_eq!(
        event(&mut caller, "ERROR").await["code"],
        "DEADLINE_EXCEEDED"
    );
    event(&mut worker, "REQUEST_CANCELED").await;
    let retry=call(&mut worker,json!({"op":"RESPOND","rid":"late","handlerToken":late["handlerToken"],"correlationId":"order","result":{}})).await;
    assert_eq!(retry["op"], "ERROR");
    request["deadlineMs"] = json!(2000);
    assert_eq!(call(&mut caller, request).await["op"], "REQUEST_ACCEPTED");
    event(&mut worker, "REQUEST_DELIVERY").await;
    worker.close(None).await.unwrap();
    assert_eq!(
        event(&mut caller, "ERROR").await["code"],
        "SERVICE_UNAVAILABLE"
    );
}

#[tokio::test]
async fn reference_replaces_every_dependent_at_a_vector_cut() {
    let (_rt, url) = broker().await;
    let (mut source, _) = connect(&url, vec![]).await;
    for (name, key, data) in [
        ("instruments", "S0", json!({"symbol":"Z","venue":"X"})),
        ("orders", "A", json!({"symbol":"IBM","qty":100})),
        ("orders", "B", json!({"symbol":"IBM","qty":200})),
    ] {
        let ack = call(
            &mut source,
            json!({"op":"PUBLISH","rid":"s","topic":name,"key":key,"data":data}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_join_v1"]).await;
    let plan = json!({"op":"SUBSCRIBE_JOIN","rid":"j","sid":"o","leftTopic":"orders","rightTopic":"instruments",
        "leftKey":"/symbol","rightKey":"/symbol","kind":"left","maxMatchesPerLeft":1,
        "select":[{"source":"left","path":"/qty","as":"qty"},{"source":"right","path":"/venue","as":"exchange"}]});
    let accepted = call(&mut app, plan).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    assert_eq!(accepted["sourceCut"].as_array().unwrap().len(), 2);
    event(&mut app, "SNAPSHOT_BEGIN").await;
    for key in ["A", "B"] {
        let rows = event(&mut app, "ROWS").await;
        assert_eq!(rows["rows"][0]["key"], key);
        assert_eq!(rows["rows"][0]["data"]["exchange"], Value::Null);
    }
    event(&mut app, "SNAPSHOT_END").await;
    let add = json!({"op":"PUBLISH","rid":"ref","topic":"instruments","key":"S1","data":{"symbol":"IBM","venue":"NYSE"}});
    let ack = call(&mut source, add.clone()).await;
    assert_eq!(ack["level"], "APPLIED");
    event(&mut app, "QUERY_DIFF_BEGIN").await;
    for key in ["A", "B"] {
        let upsert = event(&mut app, "UPSERT").await;
        assert_eq!(upsert["key"], key);
        assert_eq!(upsert["data"]["exchange"], "NYSE");
    }
    let end = event(&mut app, "QUERY_DIFF_END").await;
    assert_eq!(end["sourceCut"][1]["offset"], "2", "{end}");
    let mut duplicate = add;
    duplicate["key"] = json!("S2");
    assert_eq!(call(&mut source, duplicate).await["level"], "APPLIED");
    assert_eq!(
        event(&mut app, "END").await["reason"],
        "NON_UNIQUE_JOIN_KEY"
    );
}

fn price_join(kind: &str) -> Value {
    json!({"op":"SUBSCRIBE_JOIN","rid":"join","sid":"paired","leftTopic":"orders","rightTopic":"instruments",
        "leftKey":"/symbol","rightKey":"/symbol","kind":kind,"maxMatchesPerLeft":1,
        "select":[{"source":"left","path":"/symbol","as":"symbol"},{"source":"right","path":"/venue","as":"venue"}]})
}

async fn send_row(conn: &mut Ws, topic: &str, key: &str, data: Value) {
    let mut req = json!({"op":"PUBLISH","rid":"w","topic":topic,"key":key});
    if data.is_null() {
        req["delete"] = json!(true)
    } else {
        req["data"] = data
    }
    let ack = call(conn, req).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
}

async fn open_join(url: &str, kind: &str, count: usize) -> Ws {
    let (mut view, _) = connect(url, vec!["dx_extensions_v1", "dx_join_v1"]).await;
    let accepted = call(&mut view, price_join(kind)).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    event(&mut view, "SNAPSHOT_BEGIN").await;
    for key in ["A", "B"].into_iter().take(count) {
        let row = event(&mut view, "ROWS").await;
        assert_eq!(row["rows"][0]["key"], key);
        assert!(row["rows"][0]["data"]["venue"].is_null());
    }
    assert_eq!(event(&mut view, "SNAPSHOT_END").await["count"], count);
    view
}

#[tokio::test]
async fn join_missing_reference_add_delete_and_left_rekey_match_full_rebuild() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    send_row(
        &mut writer,
        "instruments",
        "x",
        json!({"symbol":"MSFT","venue":"NQ"}),
    )
    .await;
    for key in ["A", "B"] {
        send_row(&mut writer, "orders", key, json!({"symbol":"IBM"})).await;
    }
    let mut left = open_join(&url, "left", 2).await;
    let mut inner = open_join(&url, "inner", 0).await;
    for venue in [Some("X"), None] {
        let doc = venue.map_or(
            Value::Null,
            |exchange| json!({"symbol":"IBM","venue":exchange}),
        );
        send_row(&mut writer, "instruments", "i", doc).await;
        for (view, outer) in [(&mut left, true), (&mut inner, false)] {
            let begin = event(view, "QUERY_DIFF_BEGIN").await;
            let remove = !outer && venue.is_none();
            for id in ["A", "B"] {
                let change = event(view, if remove { "REMOVE" } else { "UPSERT" }).await;
                assert_eq!(change["key"], id);
                if !remove {
                    assert_eq!(change["data"]["venue"], json!(venue));
                }
            }
            let end = event(view, "QUERY_DIFF_END").await;
            assert_eq!(end["count"], if remove { 0 } else { 2 });
            assert_eq!(end["sourceCut"], begin["sourceCut"]);
        }
    }
    let (mut reference, _) = connect(&url, vec![]).await;
    tokio::join!(
        send_row(&mut writer, "orders", "A", json!({"symbol":"MSFT"})),
        send_row(
            &mut reference,
            "instruments",
            "i",
            json!({"symbol":"IBM","venue":"X"})
        )
    );
    for view in [&mut left, &mut inner] {
        let mut state = std::collections::BTreeMap::new();
        loop {
            let frame = next_frame(view).await;
            match frame["op"].as_str().unwrap() {
                "QUERY_DIFF_BEGIN" => {}
                "UPSERT" => {
                    state.insert(
                        frame["key"].as_str().unwrap().to_owned(),
                        frame["data"].clone(),
                    );
                }
                "QUERY_DIFF_END" => {
                    let cuts = &frame["sourceCut"];
                    if cuts[0]["offset"] == "3" && cuts[1]["offset"] == "4" {
                        break;
                    }
                }
                _ => panic!("unexpected frame {frame}"),
            }
        }
        assert_eq!(state["A"], json!({"symbol":"MSFT","venue":"NQ"}));
        assert_eq!(state["B"], json!({"symbol":"IBM","venue":"X"}));
    }
}

#[tokio::test]
async fn join_ten_thousand_dependents_finish_before_each_reference_watermark() {
    let (rt, url) = broker().await;
    {
        let mut owner = rt.engine.write().await;
        for i in 0..10000 {
            owner
                .publish(
                    format!("L{i:05}"),
                    Some(json!({"symbol":"IBM"})),
                    false,
                    None,
                    "fill",
                )
                .unwrap();
        }
    }
    let (mut writer, _) = connect(&url, vec![]).await;
    send_row(
        &mut writer,
        "instruments",
        "Q",
        json!({"symbol":"MSFT","venue":"X"}),
    )
    .await;
    let (mut app, welcome) = connect(&url, vec!["dx_extensions_v1", "dx_join_v1"]).await;
    assert_eq!(
        welcome["extensions"]["dx_join_v1"]["limits"]["maxLeftRows"],
        10000
    );
    let mut plan = price_join("inner");
    plan["deadlineMs"] = json!(10000);
    let hello = call(&mut app, plan).await;
    assert_eq!(hello["op"], "ACCEPTED", "{hello}");
    event(&mut app, "SNAPSHOT_BEGIN").await;
    assert_eq!(event(&mut app, "SNAPSHOT_END").await["count"], 0);
    let produce = async {
        for value in ["X", "Y", "Z"] {
            send_row(
                &mut writer,
                "instruments",
                "F",
                json!({"symbol":"IBM","venue":value}),
            )
            .await;
        }
    };
    let observe = async {
        for (offset, value) in [("2", "X"), ("3", "Y"), ("4", "Z")] {
            let begin = event(&mut app, "QUERY_DIFF_BEGIN").await;
            assert_eq!(begin["sourceCut"][1]["offset"], offset);
            for n in 0..10000 {
                let item = event(&mut app, "UPSERT").await;
                assert_eq!(item["rank"], n);
                assert_eq!(item["key"], format!("L{n:05}"));
                assert_eq!(item["data"]["venue"], value);
                assert_eq!(item["sourceVersions"][1], offset);
            }
            let end = event(&mut app, "QUERY_DIFF_END").await;
            assert_eq!(end["count"], 10000);
            assert_eq!(end["sourceCut"], begin["sourceCut"]);
        }
    };
    tokio::join!(produce, observe);
}

#[tokio::test]
async fn event_time_missing_prefix_invalid_timestamp_and_cap_fail_before_acceptance() {
    let cfg = BrokerConfig {
        volatile_retention_entries: 2,
        ..Default::default()
    };
    let (rt, url) = with_settings(cfg).await;
    let (mut writer, _) = connect(&url, vec![]).await;
    let (mut view, _) = connect(&url, vec!["dx_extensions_v1", "dx_window_v1"]).await;
    let req = json!({"op":"SUBSCRIBE_WINDOW","rid":"win","sid":"totals","topic":"orders","timeField":"/eventTime",
        "groupBy":[],"window":{"kind":"tumbling","sizeMs":1000,"allowedLatenessMs":200},
        "measures":[{"as":"filled","fn":"sum","field":"/qty"}],"latePolicy":"drop"});
    send_row(
        &mut writer,
        "orders",
        "A",
        json!({"eventTime":"2e3","qty":5}),
    )
    .await;
    let invalid = call(&mut view, req.clone()).await;
    assert_eq!(invalid["code"], "BAD_SCHEMA", "{invalid}");
    for t in ["100", "200"] {
        send_row(&mut writer, "orders", "A", json!({"eventTime":t,"qty":1})).await;
    }
    let missing = call(&mut view, req.clone()).await;
    assert_eq!(missing["code"], "HISTORY_UNAVAILABLE", "{missing}");
    {
        let mut engine = rt.engine.write().await;
        for n in 3..4097 {
            engine
                .publish(
                    "A".into(),
                    Some(json!({"eventTime":n.to_string(),"qty":1})),
                    false,
                    None,
                    "budget",
                )
                .unwrap();
        }
    }
    let failed = call(&mut view, req).await;
    assert_eq!(failed["code"], "QUERY_BUDGET_EXCEEDED", "{failed}");
    assert!(failed.get("cut").is_none());
}

#[tokio::test]
async fn event_time_replays_offsets_and_closes_half_open_buckets() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    for (idx, t) in [999, 1000, 1200, 500].iter().enumerate() {
        let command = json!({"op":"PUBLISH","rid":"seed","topic":"orders","key":format!("slot{}",idx%2),
            "data":{"eventTime":(i64::from(*t)*1_000_000).to_string(),"qty":10}});
        assert_eq!(call(&mut writer, command).await["level"], "APPLIED");
    }
    let (mut clock, _) = connect(&url, vec!["dx_extensions_v1", "dx_window_v1"]).await;
    let plan = json!({"op":"SUBSCRIBE_WINDOW","topic":"orders","rid":"win","sid":"totals","timeField":"/eventTime",
        "groupBy":[],"window":{"kind":"tumbling","sizeMs":1000,"allowedLatenessMs":200},
        "measures":[{"as":"filled","fn":"sum","field":"/qty"}],"latePolicy":"drop"});
    let accepted = call(&mut clock, plan.clone()).await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    event(&mut clock, "SNAPSHOT_BEGIN").await;
    let early = event(&mut clock, "ROWS").await;
    assert_eq!(early["rows"][0]["data"]["filled"], "10");
    assert_eq!(early["rows"][0]["data"]["final"], true);
    let next = event(&mut clock, "ROWS").await;
    assert_eq!(next["rows"][0]["data"]["windowStartNs"], "1000000000");
    assert_eq!(next["rows"][0]["data"]["filled"], "20");
    assert_eq!(next["rows"][0]["data"]["final"], false);
    let end = event(&mut clock, "SNAPSHOT_END").await;
    assert_eq!(end["windowStatus"]["lateDropped"], "1");
    let mut invalid = plan;
    invalid["sid"] = json!("overlap");
    invalid["window"] = json!({"kind":"sliding","sizeMs":17,"stepMs":1,"allowedLatenessMs":0});
    assert_eq!(call(&mut clock, invalid).await["op"], "ERROR");
}

#[tokio::test]
async fn historical_pages_reconstruct_updates_tombstones_and_cuts() {
    let (_rt, url) = broker().await;
    let (mut ws, w) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_history_v1",
        ],
    )
    .await;
    assert_eq!(
        w["extensions"]["dx_history_v1"]["positions"],
        json!(["offset"])
    );
    seed(&mut ws, "A", 100).await;
    seed(&mut ws, "A", 200).await;
    seed(&mut ws, "B", 50).await;
    let get = call(
        &mut ws,
        json!({"op":"GET","topic":"orders","rid":"r","key":"A"}),
    )
    .await;
    let generation = &get["cut"]["generation"];
    let query = |o: &str| json!({"op":"QUERY_AS_OF","topic":"orders","rid":"q","plan":{},"pageSize":1,"asOf":{"generation":generation,"offset":o}});
    let page = call(&mut ws, query("3")).await;
    assert_eq!(page["rows"][0]["data"]["qty"], 200, "{page}");
    assert_eq!(page["resolvedOffset"], "3");
    assert_eq!(page["retentionFloor"], "0");
    call(
        &mut ws,
        json!({"op":"PUBLISH","rid":"del","topic":"orders","key":"A","delete":true}),
    )
    .await;
    seed(&mut ws, "B", 700).await;
    let next = call(
        &mut ws,
        json!({"op":"QUERY_NEXT","rid":"n","cursor":page["cursor"]}),
    )
    .await;
    assert_eq!(next["cut"], page["cut"]);
    assert_eq!(next["rows"][0]["data"]["qty"], 50);
    assert_eq!(next["resolvedOffset"], "3");
    assert_eq!(
        call(&mut ws, query("1")).await["rows"][0]["data"]["qty"],
        100
    );
    assert_eq!(call(&mut ws, query("4")).await["rows"][0]["key"], "B");
    assert_eq!(call(&mut ws, query("0")).await["rows"], json!([]));
    assert_eq!(call(&mut ws, query("6")).await["code"], "FUTURE_OFFSET");
    assert_eq!(call(&mut ws, query("01")).await["code"], "BAD_SCHEMA");
    let mut stale = query("2");
    stale["asOf"]["generation"] = json!("old");
    assert_eq!(call(&mut ws, stale).await["code"], "GENERATION_MISMATCH");
    let mut by_time = query("2");
    by_time["asOf"] = json!({"generation":generation,"timestampNs":"100"});
    assert_eq!(call(&mut ws, by_time).await["code"], "HISTORY_UNAVAILABLE");
}

#[tokio::test]
async fn producer_retries_cover_application_fields() {
    let (_rt, url) = broker().await;
    let (mut app, _) = connect(&url, vec![]).await;
    let mut frame = json!({"op":"PUBLISH","topic":"orders","key":"B","rid":"new",
        "data":{"qty":"9","tag":"voice"},"producerId":"trade-1","producerSeq":"1"});
    let first = call(&mut app, frame.clone()).await;
    assert_eq!(first["level"], "APPLIED", "{first}");
    frame["rid"] = json!("again");
    let replay = call(&mut app, frame.clone()).await;
    assert_eq!(replay["duplicate"], true, "{replay}");
    assert_eq!(replay["offset"], first["offset"]);
    let mut changed = frame.clone();
    changed["data"]["qty"] = json!("10");
    assert_eq!(call(&mut app, changed).await["code"], "SEQUENCE_CONFLICT");
    frame["data"]["tag"] = json!("electronic");
    assert_eq!(call(&mut app, frame).await["code"], "SEQUENCE_CONFLICT");
}

#[tokio::test]
async fn masked_fields_never_enter_reads_explain_live_edits_or_join_aliases() {
    use volts_broker::ReadFields;
    use volts_policy::{PrincipalSpec, Role};
    let principal = |id: &str, tenant: &str, topics: Vec<&str>| PrincipalSpec {
        id: id.into(),
        tenant: tenant.into(),
        tokens: vec![id.into()],
        token_sha256: vec![],
        roles: vec![Role::Reader],
        topics: topics.into_iter().map(String::from).collect(),
    };
    let allow = |topic: &str, names: Vec<&str>| ReadFields {
        principal: "masked".into(),
        topic: topic.into(),
        predicate: None,
        fields: names.into_iter().map(String::from).collect(),
    };
    let spec = json!({"name":"internal_route","topic":"orders","fields":["/hidden"],"kind":"ordered","type":"number","unique":false,"maxBytes":1000000,"maxKeys":1000});
    let (rt, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![
            principal("masked", "one", vec!["orders", "instruments"]),
            principal("external", "two", vec!["orders"]),
            principal("right", "one", vec!["instruments"]),
        ]),
        read_fields: vec![
            allow("orders", vec!["qty", "symbol"]),
            allow("instruments", vec!["symbol", "venue"]),
        ],
        query_indexes: vec![serde_json::from_value(spec).unwrap()],
        ..Default::default()
    })
    .await;
    {
        let mut image = rt.engine.write().await;
        for k in ["A", "B"] {
            image
                .publish(
                    k.into(),
                    Some(json!({"symbol":"ABC","qty":1,"hidden":75,"secret":{"data":"hush"}})),
                    false,
                    None,
                    "seed",
                )
                .unwrap();
        }
    }
    let topic = rt.topics.engine_for(Some("instruments")).await.unwrap();
    topic
        .write()
        .await
        .publish(
            "symbol".into(),
            Some(json!({"symbol":"ABC","venue":"X","cost":"classified"})),
            false,
            None,
            "seed",
        )
        .unwrap();
    let capabilities = vec![
        "dx_extensions_v1",
        "dx_read_v1",
        "dx_query_v1",
        "dx_index_v1",
        "dx_live_query_v1",
        "dx_join_v1",
    ];
    let (mut user, _) = with_token(&url, capabilities.clone(), Some("masked")).await;
    let (mut foreign, _) = with_token(&url, capabilities.clone(), Some("external")).await;
    let (mut no_left, _) = with_token(&url, capabilities, Some("right")).await;
    let get = json!({"op":"GET","topic":"orders","rid":"r","key":"A"});
    let expected = json!({"qty":1,"symbol":"ABC"});
    assert_eq!(call(&mut user, get.clone()).await["row"]["data"], expected);
    assert_eq!(call(&mut no_left, get).await["code"], "NOT_ENTITLED");
    let many = call(
        &mut user,
        json!({"op":"GET_MANY","topic":"orders","rid":"batch","keys":["A","B","A"]}),
    )
    .await;
    assert_eq!(many["items"].as_array().unwrap().len(), 3);
    for item in many["items"].as_array().unwrap() {
        assert_eq!(item["row"]["data"], expected);
    }
    let page = call(
        &mut user,
        json!({"op":"QUERY","rid":"q","topic":"orders","plan":{},"pageSize":1}),
    )
    .await;
    assert_eq!(page["rows"][0]["data"], expected);
    assert!(page["cursor"].is_string());
    let more = json!({"op":"QUERY_NEXT","rid":"next","cursor":page["cursor"]});
    assert_eq!(
        call(&mut foreign, more.clone()).await["code"],
        "CURSOR_MISMATCH"
    );
    assert_eq!(call(&mut user, more).await["rows"][0]["data"], expected);
    let secret = json!({"v":1,"op":"eq","field":"/hidden","value":{"type":"int","value":"75"}});
    for denied in [
        json!({"op":"QUERY","rid":"get","topic":"orders","plan":{"select":["/secret"]}}),
        json!({"op":"QUERY","rid":"sort","topic":"orders","plan":{"sort":[{"field":"/hidden","dir":"desc"}]}}),
        json!({"op":"COUNT","rid":"count","topic":"orders","filter":secret}),
        json!({"op":"EXPLAIN_QUERY","rid":"plan","topic":"orders","plan":{"filter":{"v":1,"op":"not","arg":{"op":"eq","field":"/hidden","value":{"type":"int","value":"75"}}}}}),
        json!({"op":"EXPLAIN_QUERY","rid":"index","topic":"orders","plan":{"filter":secret}}),
        json!({"op":"SUBSCRIBE_QUERY","rid":"live","sid":"s","topic":"orders","plan":{"limit":2,"filter":secret}}),
    ] {
        let err = call(&mut user, denied).await;
        assert_eq!(err["code"], "NOT_ENTITLED", "{err}");
        for leaked in [
            "index",
            "candidateRows",
            "strategy",
            "planHash",
            "cut",
            "cursor",
            "rows",
            "count",
        ] {
            assert!(err.get(leaked).is_none(), "{err}");
        }
    }
    let plan = price_join("left");
    for forbidden in [&mut foreign, &mut no_left] {
        assert_eq!(call(forbidden, plan.clone()).await["code"], "NOT_ENTITLED");
    }
    for col in [0, 1] {
        let mut restricted = plan.clone();
        restricted["select"][col]["path"] = json!(if col == 0 { "/secret" } else { "/cost" });
        assert_eq!(call(&mut user, restricted).await["code"], "NOT_ENTITLED");
    }
    assert_eq!(call(&mut user, plan).await["op"], "ACCEPTED");
    event(&mut user, "SNAPSHOT_BEGIN").await;
    for _ in 0..2 {
        assert_eq!(
            event(&mut user, "ROWS").await["rows"][0]["data"],
            json!({"symbol":"ABC","venue":"X"})
        );
    }
    event(&mut user, "SNAPSHOT_END").await;
    let open = call(
        &mut user,
        json!({"op":"SUBSCRIBE_QUERY","rid":"s","sid":"safe","topic":"orders","plan":{"limit":2}}),
    )
    .await;
    assert_eq!(open["op"], "ACCEPTED");
    event(&mut user, "SNAPSHOT_BEGIN").await;
    for _ in 0..2 {
        assert_eq!(event(&mut user, "ROWS").await["rows"][0]["data"], expected);
    }
    event(&mut user, "SNAPSHOT_END").await;
    let mut edit = json!({"op":"MODIFY_QUERY","rid":"edit","sid":"safe","expectedRevision":1,"epoch":open["epoch"],"plan":{"limit":2,"select":["/secret"]}});
    assert_eq!(call(&mut user, edit.clone()).await["code"], "NOT_ENTITLED");
    edit["plan"]["select"] = json!(["/qty"]);
    assert_eq!(call(&mut user, edit).await["revision"], 2);
}

#[tokio::test]
async fn revocation_purges_queued_viewport_and_cancels_a_build_waiting_for_owner() {
    use volts_policy::{PrincipalSpec, Revocation, Role};
    let (rt, url) = with_settings(BrokerConfig {
        auth_principals: Some(vec![PrincipalSpec {
            id: "trader".into(),
            tenant: "D".into(),
            roles: vec![Role::Reader],
            topics: vec!["orders".into()],
            tokens: vec!["desk-user".into()],
            token_sha256: vec![],
        }]),
        ..Default::default()
    })
    .await;
    let (mut view, _) = with_token(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_viewport_v1"],
        Some("desk-user"),
    )
    .await;
    {
        let mut index = rt.engine.write().await;
        for i in 0..100 {
            index
                .publish(i.to_string(), Some(json!({"qty":i})), false, None, "init")
                .unwrap();
        }
    }
    let query = json!({"op":"SUBSCRIBE_QUERY","rid":"ready","sid":"prior","topic":"orders","plan":{"limit":1,"sort":[{"field":"/qty","dir":"desc"}]}});
    let ack = call(&mut view, query.clone()).await;
    assert_eq!(ack["op"], "ACCEPTED", "{ack}");
    event(&mut view, "SNAPSHOT_BEGIN").await;
    event(&mut view, "ROWS").await;
    event(&mut view, "SNAPSHOT_END").await;
    let guard = rt.engine.write().await;
    let mut building = query.clone();
    building["sid"] = json!("building");
    building["rid"] = json!("load");
    view.send(Message::Text(building.to_string()))
        .await
        .unwrap();
    // A second registration for the same ID proves the first builder has
    // entered admission and cannot yet have acquired the source guard.
    building["rid"] = json!("barrier");
    assert_eq!(
        call(&mut view, building).await["code"],
        "DUPLICATE_SUBSCRIPTION"
    );
    let revoke = rt.auth.change("auth.revoked", json!({}), |auth| {
        auth.revoke(&Revocation::Topic {
            principal: "trader".into(),
            topic: "orders".into(),
        })
    });
    let report = tokio::time::timeout(Duration::from_secs(5), revoke)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report["enforced"], true);
    drop(guard);
    let mut ended = false;
    let mut blocked = false;
    for _ in 0..2 {
        let frame = next_frame(&mut view).await;
        match frame["op"].as_str() {
            Some("END") => {
                assert_eq!(frame["sid"], "prior");
                assert_eq!(frame["purge"], true);
                ended = true;
            }
            Some("ERROR") => {
                assert_eq!(frame["rid"], "load");
                assert_eq!(frame["code"], "POLICY_CHANGED");
                blocked = true;
            }
            _ => panic!("authorization barrier released stale data {frame}"),
        }
    }
    assert!(ended && blocked);
    assert_eq!(call(&mut view, query).await["code"], "AUTH_REVOKED");
}

#[tokio::test]
async fn cursor_ownership_topic_access_and_revocation_are_enforced() {
    use volts_policy::{PrincipalSpec, Revocation, Role};
    let member = |id: &str, roles: Vec<Role>, topic: &str| PrincipalSpec {
        id: id.into(),
        tenant: "desk".into(),
        roles,
        topics: vec![topic.into()],
        tokens: vec![id.into()],
        token_sha256: vec![],
    };
    let dir = tempfile::tempdir().unwrap();
    let (rt, url) = with_settings(BrokerConfig {
        transactions: true,
        data_dir: Some(dir.path().to_owned()),
        auth_principals: Some(vec![
            member("reader", vec![Role::Reader], "orders"),
            member("writer", vec![Role::Writer], "orders"),
            member("visitor", vec![Role::Reader], "executions"),
        ]),
        ..BrokerConfig::default()
    })
    .await;
    let offers = vec![
        "dx_extensions_v1",
        "dx_txn_v1",
        "dx_read_v1",
        "dx_query_v1",
        "dx_history_v1",
        "dx_join_v1",
    ];
    let (mut publisher, _) = with_token(&url, offers.clone(), Some("writer")).await;
    seed(&mut publisher, "A", 12).await;
    seed(&mut publisher, "B", 34).await;
    let (mut read, _) = with_token(&url, offers.clone(), Some("reader")).await;
    let (mut guest, _) = with_token(&url, offers, Some("visitor")).await;
    let mut write = transaction(json!([
        {"key":"A","kind":"put","data":{"qty":89}},
        {"key":"B","kind":"delete"}
    ]));
    assert_eq!(call(&mut read, write.clone()).await["code"], "NOT_ENTITLED");
    write["entries"][1]["topic"] = json!("executions");
    assert_eq!(call(&mut publisher, write).await["code"], "BAD_SCHEMA");
    let unchanged = call(
        &mut read,
        json!({"op":"GET_MANY","rid":"before","topic":"orders","keys":["A","B"]}),
    )
    .await;
    assert_eq!(unchanged["cut"]["offset"], "2");
    assert_eq!(unchanged["items"][0]["row"]["data"]["qty"], 12);
    assert_eq!(unchanged["items"][1]["row"]["data"]["qty"], 34);
    let get = json!({"op":"GET","rid":"g","topic":"orders","key":"A"});
    for frame in [
        get.clone(),
        json!({"op":"COUNT","rid":"c","topic":"orders"}),
        json!({"op":"DESCRIBE_TOPIC","rid":"d","topic":"orders"}),
        json!({"op":"EXPLAIN_QUERY","rid":"hidden","topic":"orders","plan":{"filter":{"v":1,"op":"is_null","field":"/qty"}}}),
        json!({"op":"QUERY_AS_OF","rid":"e","topic":"orders","plan":{},"asOf":{"generation":"old","offset":"1"}}),
    ] {
        for ws in [&mut publisher, &mut guest] {
            let refusal = call(ws, frame.clone()).await;
            assert_eq!(refusal["code"], "NOT_ENTITLED", "{refusal}");
            for private in [
                "row",
                "cut",
                "rows",
                "count",
                "generation",
                "cursor",
                "index",
                "planHash",
                "candidateRows",
                "budget",
                "strategy",
            ] {
                assert!(refusal.get(private).is_none(), "{refusal}");
            }
        }
    }
    let query = json!({"op":"QUERY","topic":"orders","rid":"start","pageSize":1,"plan":{}});
    let page = call(&mut read, query).await;
    assert!(page["cursor"].is_string(), "{page}");
    let next = json!({"op":"QUERY_NEXT","rid":"page","cursor":page["cursor"]});
    assert_eq!(
        call(&mut guest, next.clone()).await["code"],
        "CURSOR_MISMATCH"
    );
    let history = call(
        &mut read,
        json!({"op":"QUERY_AS_OF","rid":"old","topic":"orders","plan":{},"pageSize":1,
        "asOf":{"generation":unchanged["cut"]["generation"],"offset":"2"}}),
    )
    .await;
    assert!(history["cursor"].is_string(), "{history}");
    assert!(rt.counters.queries.snapshot().cursor_bytes > 0);
    let changed = rt.auth.change("auth.revoked", json!({}), |auth| {
        auth.revoke(&Revocation::Topic {
            principal: "reader".into(),
            topic: "orders".into(),
        })
    });
    let report = tokio::time::timeout(Duration::from_secs(5), changed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report["enforced"], true);
    assert_eq!(rt.counters.queries.snapshot().cursor_bytes, 0);
    let denied = call(
        &mut read,
        json!({"op":"QUERY_NEXT","rid":"revoked","cursor":history["cursor"]}),
    )
    .await;
    assert_eq!(denied["code"], "CURSOR_MISMATCH");
    assert!(denied.get("rows").is_none());
    let refused = call(&mut read, next).await;
    assert!(
        matches!(
            refused["code"].as_str(),
            Some("AUTH_REVOKED" | "CURSOR_MISMATCH" | "CURSOR_EXPIRED")
        ),
        "{refused}"
    );
    assert!(refused.get("rows").is_none());
    assert_eq!(call(&mut read, get).await["code"], "AUTH_REVOKED");
}

#[tokio::test]
async fn cancel_historical_page_is_a_release_barrier() {
    let (rt, url) = broker().await;
    let (mut client, _) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_query_v1",
            "dx_history_v1",
            "dx_read_v1",
        ],
    )
    .await;
    for id in ["A", "B", "C"] {
        seed(&mut client, id, 77).await;
    }
    let pos = call(
        &mut client,
        json!({"op":"GET","rid":"cut","topic":"orders","key":"A"}),
    )
    .await;
    let ask = json!({"op":"QUERY_AS_OF","rid":"prior","topic":"orders","plan":{},"pageSize":1,"asOf":{"generation":pos["cut"]["generation"],"offset":"3"}});
    for _ in 0..8 {
        let initial = call(&mut client, ask.clone()).await;
        assert!(initial["cursor"].is_string(), "{initial}");
        assert!(rt.counters.queries.snapshot().cursor_bytes > 0);
        let answer = call(
            &mut client,
            json!({"op":"QUERY_CANCEL","rid":"cancel","queryId":"prior"}),
        )
        .await;
        assert_eq!(answer["op"], "ACK");
        assert_eq!(rt.counters.queries.snapshot().cursor_bytes, 0);
        let stale = call(
            &mut client,
            json!({"op":"QUERY_NEXT","rid":"expired","cursor":initial["cursor"]}),
        )
        .await;
        assert_eq!(stale["code"], "CURSOR_MISMATCH");
    }
}

#[tokio::test]
async fn incomplete_history_never_fabricates_an_empty_table() {
    let (_rt, url) = with_settings(BrokerConfig {
        volatile_retention_entries: 2,
        sow_max_keys: 10,
        ..Default::default()
    })
    .await;
    let (mut app, _) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_history_v1",
        ],
    )
    .await;
    for n in 1..=5 {
        seed(&mut app, "X", n).await;
    }
    let current = call(
        &mut app,
        json!({"op":"GET","rid":"cur","key":"X","topic":"orders"}),
    )
    .await;
    assert_eq!(current["row"]["data"]["qty"], 5);
    for at in ["1", "3", "4"] {
        let res = call(
            &mut app,
            json!({"op":"QUERY_AS_OF","rid":"past","topic":"orders","plan":{},
            "asOf":{"generation":current["cut"]["generation"],"offset":at}}),
        )
        .await;
        assert_eq!(res["code"], "HISTORY_UNAVAILABLE", "{res}");
        assert!(res.get("rows").is_none());
    }
}

#[tokio::test]
async fn operator_index_is_current_or_query_scans_and_pinned_pages_survive_retirement() {
    let index = |name: &str, field: &str, keys: usize| {
        serde_json::from_value(
        json!({"name":name,"topic":"orders","fields":[field],"kind":"ordered","type":"number","unique":false,"maxBytes":1000000,"maxKeys":keys})
    ).unwrap()
    };
    let (rt, url) = with_settings(BrokerConfig {
        query_indexes: vec![
            index("amount", "/qty", 1000),
            index("too_small", "/other", 1),
        ],
        ..Default::default()
    })
    .await;
    let (mut conn, welcome) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_index_v1",
        ],
    )
    .await;
    assert_eq!(welcome["extensions"]["dx_index_v1"]["version"], 1);
    for (key, n) in [("C", 300), ("A", 200), ("B", 100)] {
        seed(&mut conn, key, n).await;
    }
    let filter = json!({"v":1,"op":"gte","field":"/qty","value":{"type":"int","value":"200"}});
    let plan = json!({"filter":filter});
    let explain = json!({"op":"EXPLAIN_QUERY","topic":"orders","rid":"plan","plan":plan});
    let mut result = Value::Null;
    for _ in 0..100 {
        result = call(&mut conn, explain.clone()).await;
        if result["strategy"] == "index" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(result["strategy"], "index", "{result}");
    assert_eq!(result["index"]["name"], "amount");
    assert_eq!(result["index"]["watermark"], "3");
    assert_eq!(result["candidateRows"], 2);
    let query = json!({"op":"QUERY","rid":"rows","topic":"orders","plan":plan,"pageSize":1});
    let first = call(&mut conn, query.clone()).await;
    assert_eq!(first["rows"][0]["key"], "A", "{first}");
    seed(&mut conn, "C", 50).await;
    seed(&mut conn, "B", 201).await;
    let removed = call(
        &mut conn,
        json!({"op":"PUBLISH","topic":"orders","rid":"d","key":"A","delete":true}),
    )
    .await;
    assert_eq!(removed["level"], "APPLIED");
    let mut another = query.clone();
    another["rid"] = json!("current");
    let fresh = call(&mut conn, another).await;

    assert_eq!(fresh["rows"][0]["key"], "B", "{fresh}");
    assert_eq!(fresh["done"], true);
    let degraded = call(
        &mut conn,
        json!({"op":"EXPLAIN_QUERY","topic":"orders","rid":"fallback","plan":{"filter":{
            "v":1,"op":"is_missing","field":"/other"
        }}}),
    )
    .await;
    assert_eq!(degraded["strategy"], "scan", "{degraded}");
    assert_eq!(degraded["index"]["state"], "FAILED");
    let slow = call(
        &mut conn,
        json!({"op":"QUERY","rid":"fallback-rows","topic":"orders","plan":{
            "filter":{"v":1,"op":"is_missing","field":"/other"}
        }}),
    )
    .await;
    assert_eq!(
        slow["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["key"].clone())
            .collect::<Vec<_>>(),
        vec![json!("B"), json!("C")]
    );
    assert!(rt.topics.retire_query_index("orders", "amount").await);
    assert!(!rt.topics.retire_query_index("orders", "amount").await);
    assert_eq!(call(&mut conn, explain).await["strategy"], "scan");
    let mut scan = query;
    scan["rid"] = json!("without-index");
    let observed = call(&mut conn, scan).await;
    assert_eq!(observed["rows"], fresh["rows"], "{observed}");
    assert_eq!(observed["cut"], fresh["cut"]);
    let last = call(
        &mut conn,
        json!({"op":"QUERY_NEXT","rid":"last","cursor":first["cursor"]}),
    )
    .await;
    assert_eq!(last["rows"][0]["key"], "C");
    assert_eq!(last["cut"], first["cut"]);
    assert_eq!(last["rows"][0]["data"]["qty"], 300);
}

#[tokio::test]
async fn exact_commit_lookup_pins_a_historical_image_across_later_writes() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let (_rt, url) = with_settings(BrokerConfig {
        exact_history: true,
        ..Default::default()
    })
    .await;
    let (mut app, w) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_history_v1",
        ],
    )
    .await;
    assert_eq!(
        w["extensions"]["dx_history_v1"]["positions"],
        json!(["offset", "timestampNs"])
    );
    seed(&mut app, "A", 1).await;
    let get = call(
        &mut app,
        json!({"op":"GET","key":"A","topic":"orders","rid":"g"}),
    )
    .await;
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    tokio::time::sleep(Duration::from_millis(15)).await;
    seed(&mut app, "A", 2).await;
    let at = |ts: &str| {
        json!({"op":"QUERY_AS_OF","rid":"t","topic":"orders","plan":{},
        "asOf":{"generation":get["cut"]["generation"],"timestampNs":ts}})
    };
    let prior = call(&mut app, at(&time.to_string())).await;
    assert_eq!(prior["resolvedOffset"], "1", "{prior}");
    assert_eq!(prior["rows"][0]["data"]["qty"], 1);
    assert_eq!(call(&mut app, at("-1")).await["rows"], json!([]));
    assert_eq!(
        call(&mut app, at("18446744073709551615")).await["resolvedOffset"],
        "2"
    );
    for invalid in ["+1", "1000.1", "", "18446744073709551616"] {
        assert_eq!(call(&mut app, at(invalid)).await["code"], "BAD_SCHEMA");
    }
}

#[tokio::test]
async fn historical_order_lifecycle_and_changefeed_have_independent_replay_oracles() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1",
            "dx_history_v1",
        ],
    )
    .await;
    let generation = call(
        &mut writer,
        json!({"op":"DESCRIBE_TOPIC","topic":"orders","rid":"meta"}),
    )
    .await["generation"]
        .clone();
    assert!(generation.is_string());
    let cut = json!({"topic":"orders","generation":generation,"partition":"0","offset":"0"});
    let images = json!({"op":"SUBSCRIBE_CHANGES","rid":"audit","sid":"events","topic":"orders",
        "after":cut,"includeBefore":true,"includeAfter":true,"select":["/status"]});
    let capabilities = vec!["dx_extensions_v1", "dx_changefeed_v1"];
    let (mut live, _) = connect(&url, capabilities.clone()).await;
    assert_eq!(call(&mut live, images.clone()).await["op"], "ACCEPTED");
    let mut applied = vec![];
    for (i, (before, after)) in [
        (None, Some("NEW")),
        (Some("NEW"), Some("FILLED")),
        (Some("FILLED"), None),
        (None, Some("NEW")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut msg = json!({"op":"PUBLISH","topic":"orders","key":"A","rid":format!("w{i}")});
        if let Some(status) = after {
            msg["data"] = json!({"status":status,"region":"APAC"});
        } else {
            msg["delete"] = json!(true);
        }
        let ack = call(&mut writer, msg).await;
        assert_eq!(ack["offset"], (i + 1).to_string(), "{ack}");
        let change = event(&mut live, "CHANGE").await;
        let status = |tag: Option<&str>| tag.map_or(Value::Null, |s| json!({"status":s}));
        let project = |frame: &Value| {
            if frame.is_null() {
                Value::Null
            } else {
                frame["data"].clone()
            }
        };
        assert_eq!(project(&change["before"]), status(before), "{change}");
        assert_eq!(project(&change["after"]), status(after), "{change}");
        assert_eq!(change["offset"], ack["offset"]);
        applied.push(change);
    }
    for (i, state) in [None, Some("NEW"), Some("FILLED"), None, Some("NEW")]
        .into_iter()
        .enumerate()
    {
        let reply = call(
            &mut writer,
            json!({"op":"QUERY_AS_OF","rid":"asof","plan":{"select":["/status"]},
          "topic":"orders","asOf":{"offset":i.to_string(),"generation":generation}}),
        )
        .await;
        assert_eq!(reply["resolvedOffset"], i.to_string(), "{reply}");
        let rows = reply["rows"].as_array().unwrap();
        assert_eq!(rows.len(), usize::from(state.is_some()));
        if let Some(tag) = state {
            assert_eq!(rows[0]["version"], i.to_string());
            assert_eq!(rows[0]["data"], json!({"status":tag}));
        }
    }
    let (mut replay, _) = connect(&url, capabilities).await;
    assert_eq!(call(&mut replay, images).await["op"], "ACCEPTED");
    for original in applied {
        let again = event(&mut replay, "CHANGE").await;
        for name in [
            "key",
            "generation",
            "offset",
            "kind",
            "before",
            "after",
            "dseq",
        ] {
            assert_eq!(again[name], original[name], "{name} {again}");
        }
    }
}

#[tokio::test]
async fn repeated_cancel_releases_only_the_original_query_and_blocks_late_pages() {
    let (_rt, url) = broker().await;
    let (mut reader, _) =
        connect(&url, vec!["dx_extensions_v1", "dx_query_v1", "dx_read_v1"]).await;
    for key in ["B", "A", "C"] {
        seed(&mut reader, key, 42).await;
    }
    let query = json!({"op":"QUERY","topic":"orders","rid":"first","plan":{},"pageSize":1});
    let pinned = call(&mut reader, query.clone()).await;
    assert!(pinned["cursor"].is_string(), "{pinned}");
    for rid in ["cancel-1", "cancel-2"] {
        let ack = call(
            &mut reader,
            json!({"op":"QUERY_CANCEL","rid":rid,"queryId":"first"}),
        )
        .await;
        assert_eq!(ack["op"], "ACK");
    }
    let stale = call(
        &mut reader,
        json!({"op":"QUERY_NEXT","rid":"resume","cursor":pinned["cursor"]}),
    )
    .await;
    assert_eq!(stale["code"], "CURSOR_MISMATCH");
    let mut future = pinned["cut"].clone();
    future["offset"] = json!("10000");
    let pending = json!({"op":"GET","rid":"slow","topic":"orders","key":"A","minPosition":future,"deadlineMs":10000});
    reader
        .send(Message::Text(pending.to_string()))
        .await
        .unwrap();
    let cancel = json!({"op":"QUERY_CANCEL","rid":"stop","queryId":"slow"});
    reader
        .send(Message::Text(cancel.to_string()))
        .await
        .unwrap();
    let fault = event(&mut reader, "ERROR").await;
    assert_eq!(fault["rid"], "slow", "{fault}");
    assert_eq!(fault["code"], "CANCELED");
    assert_eq!(event(&mut reader, "ACK").await["rid"], "stop");
    seed(&mut reader, "D", 8).await;
    assert_eq!(call(&mut reader, query).await["cut"]["offset"], "4");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ordered_read_images_keep_their_cut_during_writes() {
    let (_rt, url) = broker().await;
    let caps = vec!["dx_extensions_v1", "dx_read_v1"];
    let (mut writer, _) = connect(&url, caps.clone()).await;
    let (mut reader, _) = connect(&url, caps).await;
    seed(&mut writer, "A", 1).await;
    seed(&mut writer, "B", 2).await;
    let batch = json!({"op":"GET_MANY","rid":"batch","keys":["A","Z","A","B"],"topic":"orders"});
    let first = call(&mut reader, batch.clone()).await;
    assert_eq!(first["cut"]["offset"], "2");
    assert_eq!(first["items"][0]["row"]["version"], "1");
    assert_eq!(first["items"][3]["row"]["version"], "2");
    let writes = async {
        for n in 3..=202 {
            seed(&mut writer, if n % 2 == 1 { "A" } else { "B" }, n).await;
        }
    };
    let reads = async {
        for _ in 0..200 {
            let frame = call(&mut reader, batch.clone()).await;
            let head = frame["cut"]["offset"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let items = &frame["items"];
            assert_eq!(items[0], items[2]);
            assert_eq!(items[1], json!({"key":"Z","found":false}));
            for (i, expected) in [(0, head - (1 - head % 2)), (3, head - head % 2)] {
                assert_eq!(items[i]["row"]["version"], expected.to_string());
                assert_eq!(items[i]["row"]["data"]["qty"], expected);
            }
        }
    };
    tokio::join!(writes, reads);
}

#[tokio::test]
async fn descending_query_keeps_ties_missing_last_and_limit_across_pages() {
    let (_rt, url) = broker().await;
    let (mut conn, _) = connect(&url, vec!["dx_extensions_v1", "dx_query_v1"]).await;
    for (key, n) in [("C", 100), ("A", 100), ("B", 200)] {
        seed(&mut conn, key, n).await;
    }
    call(&mut conn,json!({"op":"PUBLISH","rid":"empty","topic":"orders","key":"D","data":{"status":"WORKING"}})).await;
    let mut query = json!({"op":"QUERY","rid":"all","topic":"orders","pageSize":4,"plan":{"sort":[{"field":"/qty","dir":"desc"}]}});
    let full = call(&mut conn, query.clone()).await;
    let keys = |page: &Value| {
        page["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["key"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&full), vec!["B", "A", "C", "D"]);
    query["plan"]["limit"] = json!(3);
    query["pageSize"] = json!(2);
    query["rid"] = json!("short");
    let start = call(&mut conn, query).await;
    assert_eq!(keys(&start), vec!["B", "A"]);
    seed(&mut conn, "B", 1).await;
    let end = call(
        &mut conn,
        json!({"op":"QUERY_NEXT","rid":"end","cursor":start["cursor"]}),
    )
    .await;
    assert_eq!(keys(&end), vec!["C"]);
    assert_eq!(end["cut"], start["cut"]);
    assert_eq!(end["done"], true);
}

#[tokio::test]
async fn oversized_request_short_circuits_owner_and_oversized_batch_has_no_partial_data() {
    let (rt, url) = broker().await;
    let (mut app, _) = connect(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    let topic = rt.topics.default_engine();
    let owned = topic.write().await;
    let mut cmd = json!({"op":"GET_MANY","topic":"orders","rid":"oversized","keys":vec!["A";257],"deadlineMs":20});
    let denied = call(&mut app, cmd.clone()).await;
    assert_eq!(denied["code"], "BAD_SCHEMA", "{denied}");
    drop(owned);
    let ack=call(&mut app,json!({"op":"PUBLISH","topic":"orders","rid":"new","key":"A","data":{"text":"v".repeat(5000)}})).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    cmd["keys"] = json!(vec!["A"; 256]);
    cmd["deadlineMs"] = json!(5000);
    let refusal = call(&mut app, cmd).await;
    assert_eq!(refusal["code"], "TOO_LARGE", "{refusal}");
    assert!(refusal.get("items").is_none());
    seed(&mut app, "B", 500).await;
    assert_eq!(
        call(&mut app, json!({"op":"COUNT","rid":"ok","topic":"orders"})).await["count"],
        "2"
    );
}

#[tokio::test]
async fn aggregate_replay_accounts_for_retries_group_moves_and_empty_groups() {
    let (_rt, url) = broker().await;
    let caps = vec!["dx_extensions_v1", "dx_aggregate_v1"];
    let (mut source, _) = connect(&url, vec![]).await;
    let write = |key: &str, v: Value, n: &str| {
        json!({"op":"PUBLISH","topic":"orders","rid":n,"key":key,"data":v,
            "producerId":"portfolio","producerSeq":n})
    };
    for command in [
        write("A", json!({"desk":"X","qty":100}), "1"),
        write("B", json!({"desk":"X","qty":50}), "2"),
    ] {
        assert_eq!(call(&mut source, command).await["level"], "APPLIED");
    }
    let plan = json!({"op":"SUBSCRIBE_AGGREGATE","rid":"r","sid":"s","topic":"orders","groupBy":["/desk"],
        "measures":[{"as":"n","fn":"count"},{"as":"sum","fn":"sum","field":"/qty"},
                    {"as":"min","fn":"min","field":"/qty"},{"as":"max","fn":"max","field":"/qty"}]});
    let (mut screen, _) = connect(&url, caps.clone()).await;
    assert_eq!(call(&mut screen, plan.clone()).await["op"], "ACCEPTED");
    event(&mut screen, "SNAPSHOT_BEGIN").await;
    let initial = event(&mut screen, "ROWS").await;
    assert_eq!(
        initial["rows"][0]["data"],
        json!({"desk":"X","n":"2","sum":"150","min":"50","max":"100"})
    );
    let key = initial["rows"][0]["key"].clone();
    event(&mut screen, "SNAPSHOT_END").await;
    let patch = write("B", json!({"qty":75}), "3");
    assert_eq!(call(&mut source, patch.clone()).await["offset"], "3");
    let retry = call(&mut source, patch).await;
    assert_eq!(retry["duplicate"], true);
    assert_eq!(retry["offset"], "3");
    event(&mut screen, "QUERY_DIFF_BEGIN").await;
    assert_eq!(
        event(&mut screen, "UPSERT").await["data"],
        json!({"desk":"X","n":"2","sum":"175","min":"75","max":"100"})
    );
    let end = event(&mut screen, "QUERY_DIFF_END").await;
    assert_eq!(end["cut"]["offset"], "3");
    let (_rt2, url2) = broker().await;
    let (mut second, _) = connect(&url2, vec![]).await;
    for (k, doc, seq) in [
        ("A", json!({"desk":"X","qty":100}), "1"),
        ("B", json!({"desk":"X","qty":50}), "2"),
        ("B", json!({"qty":75}), "3"),
    ] {
        assert_eq!(
            call(&mut second, write(k, doc, seq)).await["level"],
            "APPLIED"
        );
    }
    let (mut replay, _) = connect(&url2, caps).await;
    assert_eq!(call(&mut replay, plan).await["op"], "ACCEPTED");
    event(&mut replay, "SNAPSHOT_BEGIN").await;
    let built = event(&mut replay, "ROWS").await;
    assert_eq!(
        built["rows"][0]["data"],
        json!({"desk":"X","n":"2","sum":"175","min":"75","max":"100"})
    );
    assert_eq!(event(&mut replay, "SNAPSHOT_END").await["cut"], end["cut"]);
    assert_eq!(
        call(&mut source, write("B", json!({"desk":"Y"}), "4")).await["offset"],
        "4"
    );
    event(&mut screen, "QUERY_DIFF_BEGIN").await;
    for (desk, n) in [("X", "100"), ("Y", "75")] {
        let changed = event(&mut screen, "UPSERT").await;
        assert_eq!(
            changed["data"],
            json!({"desk":desk,"n":"1","sum":n,"min":n,"max":n})
        );
    }
    assert_eq!(event(&mut screen, "QUERY_DIFF_END").await["count"], 2);
    call(
        &mut source,
        json!({"op":"PUBLISH","rid":"remove","topic":"orders","key":"A","delete":true}),
    )
    .await;
    event(&mut screen, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut screen, "REMOVE").await["key"], key);
    assert_eq!(event(&mut screen, "UPSERT").await["data"]["desk"], "Y");
    assert_eq!(event(&mut screen, "QUERY_DIFF_END").await["count"], 1);
}

#[tokio::test]
async fn resubscribe_after_gap_changed_generation_projection_or_bindings_rebuilds_the_image() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    seed(&mut writer, "A", 10).await;
    seed(&mut writer, "B", 30).await;
    let caps = vec!["dx_extensions_v1", "dx_live_query_v1", "dx_query_reset_v1"];
    let (mut view, _) = connect(&url, caps.clone()).await;
    let mut query = json!({"op":"SUBSCRIBE_QUERY","rid":"restore","sid":"top","topic":"orders",
        "plan":{"limit":2,"select":["/qty"],"filter":{"v":1,"op":"gte","field":"/qty","param":"min"}},
        "params":{"min":{"type":"int","value":"10"}}});
    let initial = call(&mut view, query.clone()).await;
    event(&mut view, "SNAPSHOT_BEGIN").await;
    for key in ["A", "B"] {
        assert_eq!(event(&mut view, "ROWS").await["rows"][0]["key"], key);
    }
    let prior = event(&mut view, "SNAPSHOT_END").await;
    view.close(None).await.unwrap();
    query["start"] = json!("after");
    query["checkpoint"] = prior["cut"].clone();
    let mut seen = std::collections::HashSet::new();
    for case in ["parameters", "projection", "generation", "gap"] {
        let (mut next, _) = connect(&url, caps.clone()).await;
        let mut current = query.clone();
        current["params"]["min"]["value"] = json!("20");
        let expected = match case {
            "gap" => {
                seed(&mut writer, "B", 40).await;
                "POSITION_CHANGED"
            }
            "generation" => {
                current["checkpoint"]["generation"] = json!("outdated");
                "GENERATION_CHANGED"
            }
            "projection" => {
                current["plan"]["select"] = json!(["/status"]);
                "PLAN_NOT_PINNED"
            }
            _ => "PLAN_NOT_PINNED",
        };
        let response = call(&mut next, current).await;
        assert_eq!(response["op"], "ACCEPTED", "{response}");
        assert_eq!(response["recovery"]["mode"], "snapshot");
        assert_eq!(response["recovery"]["reason"], expected);
        assert_ne!(response["planHash"], initial["planHash"]);
        if case == "projection" || case == "parameters" {
            assert!(seen.insert(response["planHash"].clone()));
        }
        let begin = event(&mut next, "SNAPSHOT_BEGIN").await;
        assert_eq!(begin["dseq"], "1");
        let record = event(&mut next, "ROWS").await;
        assert_eq!(record["rows"][0]["key"], "B");
        let expected = match case {
            "projection" => json!({"status":"WORKING"}),
            "gap" => json!({"qty":40}),
            _ => json!({"qty":30}),
        };
        assert_eq!(record["rows"][0]["data"], expected);
        let end = event(&mut next, "SNAPSHOT_END").await;
        assert_eq!(end["count"], 1);
        assert_eq!(end["cut"], begin["cut"]);
        assert_eq!(end["cut"], response["sourceCut"][0]);
        next.close(None).await.unwrap();
    }
    let (mut other, _) = connect(&url, caps).await;
    query["checkpoint"]["topic"] = json!("unrelated");
    assert_eq!(call(&mut other, query).await["code"], "BAD_SCHEMA");
}

#[tokio::test]
async fn oversized_query_edit_fences_the_epoch_and_stages_a_fresh_snapshot() {
    let (rt, url) = broker().await;
    {
        let mut writer = rt.engine.write().await;
        for i in 0..257 {
            writer
                .publish(
                    format!("{i:03}"),
                    Some(json!({"qty":i})),
                    false,
                    None,
                    "seed",
                )
                .unwrap();
        }
    }
    let (mut view, hello) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_query_reset_v1"],
    )
    .await;
    assert_eq!(
        hello["extensions"]["dx_query_reset_v1"]["limits"]["maxChanges"],
        256
    );
    let req = json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"reset","topic":"orders","plan":{"limit":257,"filter":{"v":1,"op":"lt","field":"/qty","value":{"type":"int","value":"0"}}}});
    let accepted = call(&mut view, req).await;
    event(&mut view, "SNAPSHOT_BEGIN").await;
    assert_eq!(event(&mut view, "SNAPSHOT_END").await["count"], 0);
    let mut edit = json!({"op":"MODIFY_QUERY","rid":"fill","sid":"reset","epoch":accepted["epoch"],"expectedRevision":1,"plan":{"limit":257}});
    let ack = call(&mut view, edit.clone()).await;
    assert_eq!(ack["revision"], 2, "{ack}");
    let reset = event(&mut view, "QUERY_RESET").await;
    assert_eq!(reset["epoch"], accepted["epoch"]);
    assert_eq!(reset["dseq"], "3");
    assert_eq!(reset["reason"], "DIFF_BUDGET");
    assert_eq!(reset["cut"], ack["cut"]);
    let fresh = reset["newEpoch"].clone();
    assert_ne!(fresh, accepted["epoch"]);
    let start = event(&mut view, "SNAPSHOT_BEGIN").await;
    assert_eq!(start["cut"], reset["cut"]);
    assert_eq!(start["dseq"], "1");
    assert_eq!(start["epoch"], fresh);
    for i in 0..257 {
        let part = event(&mut view, "ROWS").await;
        assert_eq!(part["rows"][0]["key"], format!("{i:03}"));
        assert_eq!(part["epoch"], fresh);
        assert_eq!(part["queryRevision"], 2);
        assert_eq!(part["dseq"], (i + 2).to_string());
    }
    let end = event(&mut view, "SNAPSHOT_END").await;
    assert_eq!(end["count"], 257);
    assert_eq!(end["cut"], ack["cut"]);
    edit["expectedRevision"] = json!(2);
    assert_eq!(
        call(&mut view, edit.clone()).await["code"],
        "REVISION_CONFLICT"
    );
    edit["epoch"] = fresh;
    assert_eq!(call(&mut view, edit).await["revision"], 3);
    event(&mut view, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut view, "QUERY_DIFF_END").await["count"], 257);
}

#[tokio::test]
async fn viewport_move_keeps_b_and_applies_concurrent_c_once() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    for (i, key) in ["A", "B", "C", "D"].iter().enumerate() {
        seed(&mut writer, key, 10 * i as i64).await;
    }
    let (mut window, _) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_live_query_v1",
            "dx_viewport_v1",
            "dx_rank_updates_v1",
        ],
    )
    .await;
    let req = json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"win","topic":"orders","plan":{"limit":2,"sort":[{"field":"/qty","dir":"asc"}]}});
    assert_eq!(call(&mut window, req).await["op"], "ACCEPTED");
    event(&mut window, "SNAPSHOT_BEGIN").await;
    for key in ["A", "B"] {
        assert_eq!(event(&mut window, "ROWS").await["rows"][0]["key"], key);
    }
    event(&mut window, "SNAPSHOT_END").await;
    let move_one = json!({"op":"MODIFY_VIEWPORT","rid":"move","subId":"win","expectedRevision":1,"offset":1,"limit":2});
    let (accepted, _) = tokio::join!(call(&mut window, move_one), seed(&mut writer, "C", 25));
    assert_eq!(accepted["revision"], 2, "{accepted}");
    let mut changed = 0;
    let mut at_switch = true;
    loop {
        let begin = event(&mut window, "QUERY_DIFF_BEGIN").await;
        if at_switch {
            assert_eq!(event(&mut window, "REMOVE").await["key"], "A");
        }
        let up = event(&mut window, "UPSERT").await;
        assert_eq!(up["key"], "C");
        assert_eq!(up["rank"], 1);
        if up["version"] == "5" {
            assert_eq!(up["data"]["qty"], 25);
            changed += 1;
        } else {
            assert!(at_switch);
            assert_eq!(up["version"], "3");
        }
        let end = event(&mut window, "QUERY_DIFF_END").await;
        assert_eq!(end["cut"], begin["cut"]);
        assert_eq!(end["count"], 2);
        if at_switch {
            assert_eq!(end["moves"], json!([["B", 0]]));
        }
        at_switch = false;
        if end["cut"]["offset"] == "5" {
            break;
        }
    }
    assert_eq!(changed, 1);
    // The next revision fences duplicate events from the concurrently applied row.
    let noop = json!({"op":"MODIFY_VIEWPORT","rid":"same","subId":"win","expectedRevision":2,"offset":1,"limit":2});
    assert_eq!(call(&mut window, noop).await["revision"], 3);
    event(&mut window, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut window, "QUERY_DIFF_END").await["count"], 2);
}

#[tokio::test]
async fn compact_moves_do_not_republish_members_without_a_data_change() {
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec![]).await;
    for (k, n) in [("A", 100), ("B", 200), ("C", 300)] {
        seed(&mut writer, k, n).await;
    }
    let (mut view, w) = connect(
        &url,
        vec![
            "dx_extensions_v1",
            "dx_live_query_v1",
            "dx_viewport_v1",
            "dx_rank_updates_v1",
        ],
    )
    .await;
    assert_eq!(w["extensions"]["dx_rank_updates_v1"]["version"], 1);
    let plan = json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"top","topic":"orders",
        "plan":{"sort":[{"field":"/qty","dir":"asc"}],"limit":2}});
    let hello = call(&mut view, plan).await;
    event(&mut view, "SNAPSHOT_BEGIN").await;
    for k in ["A", "B"] {
        assert_eq!(event(&mut view, "ROWS").await["rows"][0]["key"], k);
    }
    event(&mut view, "SNAPSHOT_END").await;
    let moved=call(&mut view,json!({"op":"MODIFY_VIEWPORT","rid":"move","subId":"top","expectedRevision":1,"offset":1,"limit":2})).await;
    assert_eq!(moved["revision"], 2);
    event(&mut view, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut view, "REMOVE").await["key"], "A");
    let new = event(&mut view, "UPSERT").await;
    assert_eq!(new["key"], "C");
    assert_eq!(new["rank"], 1);
    let end = event(&mut view, "QUERY_DIFF_END").await;
    assert_eq!(end["count"], 2);
    assert_eq!(end["moves"], json!([["B", 0]]));
    seed(&mut writer, "B", 220).await;
    event(&mut view, "QUERY_DIFF_BEGIN").await;
    let update = event(&mut view, "UPSERT").await;
    assert_eq!(update["key"], "B");
    assert_eq!(update["version"], "4");
    let done = event(&mut view, "QUERY_DIFF_END").await;
    assert!(done.get("moves").is_none());
    let clear = json!({"op":"MODIFY_QUERY","rid":"none","sid":"top","epoch":hello["epoch"],"expectedRevision":2,"plan":{
        "filter":{"v":1,"field":"/qty","op":"gt","value":{"type":"int","value":"500"}},"limit":3}});
    assert_eq!(call(&mut view, clear).await["revision"], 3);
    event(&mut view, "QUERY_DIFF_BEGIN").await;
    for k in ["B", "C"] {
        assert_eq!(event(&mut view, "REMOVE").await["key"], k);
    }
    assert_eq!(event(&mut view, "QUERY_DIFF_END").await["count"], 0);
    let empty=call(&mut view,json!({"op":"MODIFY_VIEWPORT","rid":"empty","subId":"top","expectedRevision":3,"offset":100,"limit":2})).await;
    assert_eq!(empty["revision"], 4);
    event(&mut view, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut view, "QUERY_DIFF_END").await["count"], 0);
}

#[tokio::test]
async fn working_orders_enter_and_exit_at_the_filter_boundary() {
    let (_runtime, url) = broker().await;
    let (mut user, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_rank_updates_v1"],
    )
    .await;
    let (mut owner, _) = connect(&url, vec![]).await;
    let working = json!({"v":1,"op":"and","args":[
        {"field":"/status","op":"eq","value":{"type":"string","value":"WORKING"}},
        {"field":"/qty","op":"gte","param":"minimum"}]});
    let request = json!({"op":"SUBSCRIBE_QUERY","rid":"r","sid":"desk","topic":"orders","plan":{"limit":5,"filter":working},
        "params":{"minimum":{"type":"int","value":"100"}}});
    let mut invalid = request.clone();
    invalid["params"] = json!({});
    assert_eq!(call(&mut user, invalid).await["op"], "ERROR");
    assert_eq!(call(&mut user, request).await["op"], "ACCEPTED");
    event(&mut user, "SNAPSHOT_BEGIN").await;
    assert_eq!(event(&mut user, "SNAPSHOT_END").await["count"], 0);
    seed(&mut owner, "A", 100).await;
    event(&mut user, "QUERY_DIFF_BEGIN").await;
    assert_eq!(event(&mut user, "UPSERT").await["key"], "A");
    event(&mut user, "QUERY_DIFF_END").await;
    seed(&mut owner, "B", 75).await;
    let patch = call(
        &mut owner,
        json!({"op":"PUBLISH","rid":"revise","key":"B","topic":"orders","data":{"qty":125}}),
    )
    .await;
    assert_eq!(patch["offset"], "3");
    assert_eq!(
        event(&mut user, "QUERY_DIFF_BEGIN").await["cut"]["offset"],
        "3"
    );
    let up = event(&mut user, "UPSERT").await;
    assert_eq!(up["key"], "B");
    assert_eq!(up["data"]["status"], "WORKING");
    assert_eq!(event(&mut user, "QUERY_DIFF_END").await["count"], 2);
    call(
        &mut owner,
        json!({"op":"PUBLISH","rid":"fill","topic":"orders","key":"A","data":{"status":"FILLED"}}),
    )
    .await;
    event(&mut user, "QUERY_DIFF_BEGIN").await;
    let remove = event(&mut user, "REMOVE").await;
    assert_eq!(remove["key"], "A");
    assert_eq!(remove["reason"], "FILTER_EXIT");
    let end = event(&mut user, "QUERY_DIFF_END").await;
    assert_eq!(end["moves"], json!([["B", 0]]));
    assert_eq!(end["count"], 1);
}

#[tokio::test]
async fn ranked_top_two_matches_a_full_query_after_every_seeded_transition() {
    use std::collections::{BTreeMap, HashSet};
    let (_rt, url) = broker().await;
    let (mut writer, _) = connect(&url, vec!["dx_extensions_v1", "dx_query_v1"]).await;
    let (mut app, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_rank_updates_v1"],
    )
    .await;
    let plan = json!({"limit":2,"sort":[{"field":"/qty","dir":"desc"}]});
    seed(&mut writer, "A", 300).await;
    seed(&mut writer, "B", 200).await;
    seed(&mut writer, "C", 100).await;
    let operation =
        json!({"op":"SUBSCRIBE_QUERY","rid":"desk","sid":"top","topic":"orders","plan":plan});
    assert_eq!(call(&mut app, operation).await["op"], "ACCEPTED");
    event(&mut app, "SNAPSHOT_BEGIN").await;
    let mut applied = BTreeMap::<String, (usize, Value)>::new();
    let image = |v: &Value| json!({"key":v["key"],"version":v["version"],"data":v["data"]});
    for (i, key) in ["A", "B"].into_iter().enumerate() {
        let frame = event(&mut app, "ROWS").await;
        assert_eq!(frame["rows"][0]["key"], key);
        applied.insert(key.into(), (i, image(&frame["rows"][0])));
    }
    event(&mut app, "SNAPSHOT_END").await;
    let mut previous = 3u64;
    for i in 0..100 {
        let key = ["C", "A", "B", "D", "E", "F", "G"][i * 53 % 7];
        let qty = if i == 0 {
            400
        } else {
            ((i * 41 + 7) % 10) * 50
        };
        if i > 0 && i % 7 == 0 && applied.contains_key(key) {
            let deletion = call(
                &mut writer,
                json!({"op":"PUBLISH","topic":"orders","rid":"del","key":key,"delete":true}),
            )
            .await;
            assert_eq!(deletion["level"], "APPLIED");
        } else {
            seed(&mut writer, key, qty as i64).await;
        }
        let oracle = call(
            &mut writer,
            json!({"op":"QUERY","topic":"orders","rid":"oracle","plan":plan}),
        )
        .await;
        let mut prior: Vec<_> = applied.values().cloned().collect();
        prior.sort_by_key(|p| p.0);
        if Value::Array(prior.into_iter().map(|p| p.1).collect()) == oracle["rows"] {
            continue;
        }
        let begin = event(&mut app, "QUERY_DIFF_BEGIN").await;
        let at = begin["cut"]["offset"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(at > previous && at == i as u64 + 4, "{begin}");
        previous = at;
        let mut changed = HashSet::new();
        let end = loop {
            let raw = tokio::time::timeout(Duration::from_secs(3), app.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let msg: Value = serde_json::from_str(&raw).unwrap();
            if msg["op"] == "HEARTBEAT" {
                continue;
            }
            if msg["op"] == "QUERY_DIFF_END" {
                break msg;
            }
            let key = msg["key"].as_str().unwrap().to_owned();
            assert!(changed.insert(key.clone()));
            match msg["op"].as_str().unwrap() {
                "REMOVE" => {
                    assert!(applied.remove(&key).is_some());
                }
                "UPSERT" => {
                    applied.insert(key, (msg["rank"].as_u64().unwrap() as usize, image(&msg)));
                }
                _ => panic!("unexpected {msg}"),
            }
        };
        if i == 0 {
            assert_eq!(changed, HashSet::from(["B".to_string(), "C".to_string()]));
        }
        for movement in end["moves"].as_array().into_iter().flatten() {
            let k = movement[0].as_str().unwrap();
            assert!(changed.insert(k.to_string()));
            applied.get_mut(k).unwrap().0 = movement[1].as_u64().unwrap() as usize;
        }
        assert_eq!(end["cut"], oracle["cut"]);
        assert_eq!(end["count"], applied.len());
        for (n, item) in oracle["rows"].as_array().unwrap().iter().enumerate() {
            assert_eq!(
                applied[item["key"].as_str().unwrap()],
                (n, item.clone()),
                "step {i}"
            );
        }
    }
}

fn transaction(entries: Value) -> Value {
    json!({"op":"TRANSACT","rid":"tx","topic":"orders","producerId":"bookkeeper",
        "producerSeq":"1","txnId":"spread","receipt":"local-durable","entries":entries})
}

async fn transaction_broker(dir: &std::path::Path) -> (Arc<BrokerRuntime>, String) {
    with_settings(BrokerConfig {
        transactions: true,
        data_dir: Some(dir.to_owned()),
        ..Default::default()
    })
    .await
}

async fn transaction_client(url: &str) -> Ws {
    let (ws, hello) = connect(
        url,
        vec![
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_txn_v1",
            "dx_query_v1",
            "dx_history_v1",
            "dx_live_query_v1",
            "dx_changefeed_v1",
        ],
    )
    .await;
    assert_eq!(hello["extensions"]["dx_txn_v1"]["version"], 1, "{hello}");
    ws
}

#[tokio::test]
async fn transaction_abort_commit_and_retry() {
    let dir = tempfile::tempdir().unwrap();
    let (_runtime, url) = transaction_broker(dir.path()).await;
    // APPLIED can arrive during the journal sync. Finish the seed writes before
    // testing transaction decisions so admission cannot race the previous flush.
    let (mut setup, _) = connect(&url, vec!["dx_extensions_v1", "strict_receipt"]).await;
    for (key, qty) in [("A", 100), ("B", 200)] {
        let publish = json!({"op":"PUBLISH","rid":key,"topic":"orders","key":key,
            "receipt":"DURABLE","data":{"qty":qty,"status":"WORKING"}});
        let ack = call(&mut setup, publish).await;
        assert_eq!(ack["achieved"], "DURABLE", "{ack}");
    }
    setup.close(None).await.unwrap();
    let mut writer = transaction_client(&url).await;
    let mut watcher = transaction_client(&url).await;
    let mut feed = transaction_client(&url).await;
    let listen =
        json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":{"limit":2}});
    assert_eq!(call(&mut watcher, listen).await["op"], "ACCEPTED");
    event(&mut watcher, "SNAPSHOT_BEGIN").await;
    event(&mut watcher, "ROWS").await;
    event(&mut watcher, "ROWS").await;
    event(&mut watcher, "SNAPSHOT_END").await;
    let changes = json!({"op":"SUBSCRIBE_CHANGES","rid":"s","sid":"changes","topic":"orders","includeAfter":true});
    assert_eq!(call(&mut feed, changes).await["op"], "ACCEPTED");
    let mut tx = transaction(json!([
        {"kind":"put","key":"A","data":{"qty":300},"expectedVersion":"1"},
        {"kind":"put","key":"B","data":{"qty":400},"expectedVersion":"9"}
    ]));
    let aborted = call(&mut writer, tx.clone()).await;
    assert_eq!(aborted["outcome"], "aborted", "{aborted}");
    assert_eq!(aborted["index"], 1);
    let get = json!({"op":"GET_MANY","rid":"g","topic":"orders","keys":["A","B"]});
    let before = call(&mut writer, get.clone()).await;
    assert_eq!(before["cut"]["offset"], "2");
    assert_eq!(before["items"][0]["row"]["data"]["qty"], 100);
    tx["entries"][1]["expectedVersion"] = json!("2");
    let committed = call(&mut writer, tx.clone()).await;
    assert_eq!(committed["outcome"], "applied", "{committed}");
    assert_eq!(committed["achieved"], "DURABLE");
    assert_eq!(committed["entries"][0]["offset"], "3");
    assert_eq!(committed["cut"]["offset"], "4");
    let after = call(&mut writer, get).await;
    assert_eq!(after["items"][0]["row"]["data"]["qty"], 300);
    assert_eq!(after["items"][1]["row"]["data"]["qty"], 400);
    assert_eq!(after["cut"], committed["cut"]);
    assert_eq!(
        event(&mut watcher, "QUERY_DIFF_BEGIN").await["cut"],
        committed["cut"]
    );
    assert_eq!(event(&mut watcher, "UPSERT").await["key"], "A");
    assert_eq!(event(&mut watcher, "UPSERT").await["key"], "B");
    assert_eq!(
        event(&mut watcher, "QUERY_DIFF_END").await["cut"],
        committed["cut"]
    );
    assert_eq!(event(&mut feed, "TXN_BEGIN").await["txnId"], "spread");
    assert_eq!(event(&mut feed, "CHANGE").await["key"], "A");
    assert_eq!(event(&mut feed, "CHANGE").await["key"], "B");
    assert_eq!(event(&mut feed, "TXN_END").await["cut"], committed["cut"]);
    let mut retry = tx.clone();
    retry["rid"] = json!("retry");
    let duplicate = call(&mut writer, retry.clone()).await;
    assert_eq!(duplicate["duplicate"], true, "{duplicate}");
    assert_eq!(duplicate["entries"], committed["entries"]);
    retry["entries"][1]["data"]["qty"] = json!(450);
    assert_eq!(call(&mut writer, retry).await["code"], "SEQUENCE_CONFLICT");
    let mid = json!({"op":"QUERY_AS_OF","topic":"orders","rid":"middle","plan":{},
        "asOf":{"offset":"3","generation":committed["generation"]}});
    assert_eq!(call(&mut writer, mid).await["code"], "NOT_COMMIT_BOUNDARY");
}

#[tokio::test]
async fn transaction_limits_receipts_and_conditional_mutations() {
    let (_runtime, url) = broker().await;
    let (mut plain, hello) = connect(&url, vec!["dx_extensions_v1", "dx_txn_v1"]).await;
    assert!(hello["extensions"]["dx_txn_v1"].is_null());
    let one = json!({"kind":"put","key":"A","data":{"qty":10}});
    let request = transaction(json!([one]));
    assert_eq!(
        call(&mut plain, request.clone()).await["code"],
        "UNSUPPORTED_CAPABILITY"
    );
    let dir = tempfile::tempdir().unwrap();
    let (_runtime, url) = transaction_broker(dir.path()).await;
    let mut writer = transaction_client(&url).await;
    let mut wrong = request.clone();
    wrong["entries"][0]["topic"] = json!("other");
    let mut malformed = vec![
        transaction(json!([one, one])),
        transaction(json!((0..65)
            .map(|i| json!({"kind":"put","key":format!("K{i}"),"data":{"qty":10}}))
            .collect::<Vec<_>>())),
        wrong,
    ];
    let mut bad = request.clone();
    bad["entries"][0]["expectedVersion"] = json!(1);
    malformed.push(bad);
    for msg in malformed {
        let error = call(&mut writer, msg).await;
        assert_eq!(error["code"], "BAD_SCHEMA", "{error}");
    }
    let mut quorum = request.clone();
    quorum["receipt"] = json!("quorum-durable");
    assert_eq!(
        call(&mut writer, quorum).await["code"],
        "UNSUPPORTED_RECEIPT"
    );
    let initial = call(&mut writer, request).await;
    assert_eq!(initial["cut"]["offset"], "1", "{initial}");
    let mut change = transaction(json!([
        {"kind":"delete","key":"A","expectedVersion":"1"},
        {"kind":"put","key":"B","data":{"qty":100}}
    ]));
    change["producerSeq"] = json!("2");
    change["txnId"] = json!("rotate");
    let receipt = call(&mut writer, change).await;
    assert_eq!(receipt["cut"]["offset"], "3", "{receipt}");
    let cut = call(
        &mut writer,
        json!({"op":"GET_MANY","rid":"g","topic":"orders","keys":["A","B"]}),
    )
    .await;
    assert_eq!(cut["items"][0]["found"], false);
    assert_eq!(cut["items"][1]["found"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn transaction_readers_never_cross_a_partial_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (_runtime, url) = transaction_broker(dir.path()).await;
    let mut writer = transaction_client(&url).await;
    let mut observer = transaction_client(&url).await;
    let keys = (1..=64).map(|n| format!("leg-{n}")).collect::<Vec<_>>();
    let read = json!({"op":"GET_MANY","rid":"many","topic":"orders","keys":keys});
    let writer_task = async {
        for batch in 1..=12 {
            let entries = keys
                .iter()
                .map(|key| json!({"kind":"put","key":key,"data":{"qty":batch}}))
                .collect::<Vec<_>>();
            let mut request = transaction(json!(entries));
            request["producerSeq"] = json!(batch.to_string());
            request["txnId"] = json!(format!("batch-{batch}"));
            let receipt = call(&mut writer, request).await;
            assert_eq!(receipt["outcome"], "applied", "{receipt}");
        }
    };
    let reader_task = async {
        for _ in 0..48 {
            let snapshot = call(&mut observer, read.clone()).await;
            let cut = snapshot["cut"]["offset"]
                .as_str()
                .unwrap()
                .parse::<usize>()
                .unwrap();
            assert_eq!(cut % 64, 0);
            let items = snapshot["items"].as_array().unwrap();
            assert_eq!(items.len(), 64);
            for item in items {
                if cut == 0 {
                    assert_eq!(item["found"], false)
                } else {
                    assert_eq!(item["row"]["data"]["qty"], cut / 64)
                }
            }
        }
    };
    tokio::join!(writer_task, reader_task);
    assert_eq!(call(&mut observer, read).await["cut"]["offset"], "768");
}

#[tokio::test]
async fn transaction_sync_failure_never_returns_durable() {
    // Process-local failpoints must stay isolated from other concurrent brokers.
    const RUN: &str = "VOLTS_TEST_TXN_SYNC_CHILD";
    if std::env::var_os(RUN).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "transaction_sync_failure_never_returns_durable"])
            .env(RUN, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (_runtime, url) = transaction_broker(dir.path()).await;
    let mut writer = transaction_client(&url).await;
    let mut tx = transaction(json!([{"kind":"put","key":"first","data":{"qty":10}}]));
    let applied = call(&mut writer, tx.clone()).await;
    assert_eq!(applied["cut"]["offset"], "1", "{applied}");
    tx["producerSeq"] = json!("2");
    tx["txnId"] = json!("second");
    tx["entries"][0]["key"] = json!("second");
    volts_storage::failpoint::arm_failpoint("before_sync");
    let failed = call(&mut writer, tx).await;
    volts_storage::failpoint::disarm_failpoint();
    assert_eq!(failed["code"], "OUTCOME_UNKNOWN", "{failed}");
    assert!(failed.get("achieved").is_none());
    let read = call(
        &mut writer,
        json!({"op":"GET","topic":"orders","key":"second","rid":"g"}),
    )
    .await;
    assert_eq!(read["found"], false);
    assert_eq!(read["cut"]["offset"], "1");
}

#[tokio::test]
async fn strict_floor_requires_a_synced_offset_and_an_explicit_offer() {
    let caps = vec!["dx_extensions_v1", "strict_receipt"];
    let (volatile, endpoint) = broker().await;
    let (mut strict, welcome) = connect(&endpoint, caps.clone()).await;
    let frame = json!({"op":"PUBLISH","rid":"sync","topic":"orders","key":"A",
                     "receipt":"DURABLE","data":{"qty":8}});
    assert_eq!(welcome["extensions"]["strict_receipt"]["floor"], "DURABLE");
    let denied = call(&mut strict, frame.clone()).await;
    assert_eq!(denied["code"], "UNSUPPORTED", "{denied}");
    assert_eq!(volatile.engine.read().await.committed_offset(), 0);
    let (mut ordinary, welcome) = connect(&endpoint, vec!["dx_extensions_v1"]).await;
    assert!(welcome["extensions"]["strict_receipt"].is_null());
    let legacy = call(&mut ordinary, frame.clone()).await;
    assert_eq!(legacy["level"], "APPLIED");
    assert_eq!(legacy["achieved"], "APPLIED", "{legacy}");
    assert!(volatile.engine.read().await.durable_lane().is_none());

    let dir = tempfile::tempdir().unwrap();
    let (runtime, endpoint) = with_settings(BrokerConfig {
        data_dir: Some(dir.path().to_owned()),
        ..BrokerConfig::default()
    })
    .await;
    let (mut peer, hello) = connect(&endpoint, caps).await;
    assert_eq!(hello["extensions"]["strict_receipt"]["version"], 1);
    let mut missing = frame.clone();
    missing.as_object_mut().unwrap().remove("receipt");
    assert_eq!(call(&mut peer, missing).await["code"], "BAD_SCHEMA");
    let mut requests = Vec::new();
    for index in 1..=32 {
        let mut publish = frame.clone();
        publish["rid"] = json!(format!("sync-{index}"));
        publish["key"] = json!(format!("k-{index}"));
        peer.send(Message::Text(publish.to_string())).await.unwrap();
        requests.push(publish);
    }
    let lane = runtime.engine.read().await.durable_lane().unwrap().clone();
    for (index, req) in requests.iter().enumerate() {
        let ack = event(&mut peer, "ACK").await;
        let progress = lane.wal_sync_stats();
        let offset = ack["offset"].as_str().unwrap().parse::<u64>().unwrap();
        assert_eq!(ack["rid"], req["rid"]);
        assert_eq!(ack["achieved"], "DURABLE");
        assert_eq!(offset, index as u64 + 1);
        assert!(progress.synced_through >= offset, "{progress:?} {ack}");
        assert!(progress.written_through >= progress.synced_through);
    }
}

fn declared_orders() -> BrokerConfig {
    let source = include_str!("../../../examples/manifests/orders.yaml")
        .replace("mode: journaled", "mode: memory")
        .replace(
            "symbol: {type: string,",
            "symbol: {type: string, immutable: true,",
        );
    BrokerConfig {
        topic_manifests: vec![Arc::new(
            volts_schema::manifest::Compiled::parse(source.as_bytes()).unwrap(),
        )],
        ..Default::default()
    }
}

#[tokio::test]
async fn registered_query_binds_fields_before_acceptance_and_sorts_exact_decimals() {
    let (_runtime, url) = with_settings(declared_orders()).await;
    let (mut reader, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_query_v1"],
    )
    .await;
    let mut req = json!({"op":"SUBSCRIBE_QUERY","rid":"bind","sid":"s","topic":"desk.orders",
        "plan":{"limit":2,"filter":{"v":1,"op":"gte","field":"/limitPrice","param":"min"}}});
    for param in [
        json!({"type":"int","value":"1"}),
        json!({"type":"string","value":"1.000000"}),
        json!({"type":"decimal","value":"1.0"}),
        Value::Null,
    ] {
        req["params"] = json!({"min":param});
        let invalid = call(&mut reader, req.clone()).await;
        assert_eq!(invalid["code"], "BAD_SCHEMA", "{invalid}");
    }
    req["params"] = json!({"min":{"type":"decimal","value":"1.000000"}});
    for (field, test) in [
        ("select", json!(["/never"])),
        ("sort", json!([{"field":"/private","dir":"asc"}])),
    ] {
        let mut invalid = req.clone();
        invalid["plan"][field] = test;
        assert_eq!(call(&mut reader, invalid).await["code"], "BAD_SCHEMA");
    }
    let mut invalid = req.clone();
    invalid["plan"]["filter"]["field"] = json!("/unknown");
    assert_eq!(call(&mut reader, invalid).await["code"], "BAD_SCHEMA");
    let (mut publisher, _) = connect(&url, vec![]).await;
    for (key, price) in [("A", "10.000000"), ("B", "2.000000")] {
        let write = json!({"op":"PUBLISH","rid":"p","topic":"desk.orders","key":key,"data":{"orderId":key,"symbol":"V","leavesQty":"1","status":"OPEN","limitPrice":price}});
        let ack = call(&mut publisher, write).await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    req["plan"]["sort"] = json!([{"field":"/limitPrice","dir":"asc"}]);
    let initial = call(&mut reader, req.clone()).await;
    assert_eq!(initial["op"], "ACCEPTED", "{initial}");
    event(&mut reader, "SNAPSHOT_BEGIN").await;
    for id in ["B", "A"] {
        assert_eq!(event(&mut reader, "ROWS").await["rows"][0]["key"], id);
    }
    event(&mut reader, "SNAPSHOT_END").await;
    let edit = json!({"op":"MODIFY_QUERY","rid":"bad","sid":"s","epoch":initial["epoch"],"expectedRevision":1,
        "params":{"min":{"type":"bool","value":false}}});
    assert_eq!(call(&mut reader, edit).await["code"], "BAD_SCHEMA");
    let answer=call(&mut reader,json!({"op":"QUERY","topic":"desk.orders","rid":"q","plan":req["plan"],"params":req["params"]})).await;
    assert_eq!(answer["rows"][0]["key"], "B", "{answer}");
}

#[tokio::test]
async fn declared_topic_validates_exact_images_before_commit() {
    let config = declared_orders();
    let description = config.topic_manifests[0].describe();
    let (_runtime, url) = with_settings(config).await;
    let (mut ws, _) = connect(&url, vec!["dx_extensions_v1", "dx_read_v1", "dx_query_v1"]).await;
    let mut request = json!({"op":"DESCRIBE_TOPIC","topic":"desk.orders","rid":"meta"});
    let result = call(&mut ws, request.clone()).await;
    assert_eq!(result["schemaHash"], description["schemaHash"], "{result}");
    let image = json!({"orderId":"A","symbol":"V","leavesQty":"9007199254740993","status":"OPEN","limitPrice":"12.340000"});
    let publish = json!({"op":"PUBLISH","topic":"desk.orders","rid":"put","key":"A","data":image});
    assert_eq!(call(&mut ws, publish.clone()).await["level"], "APPLIED");
    for (field, bad) in [
        ("orderId", json!("B")),
        ("leavesQty", json!(1)),
        ("status", json!("FAIL")),
        ("symbol", json!("W")),
        ("limitPrice", json!("12.34")),
        ("other", Value::Null),
    ] {
        let mut write = publish.clone();
        write["data"][field] = bad;
        let reply = call(&mut ws, write).await;
        assert_eq!(reply["code"], "BAD_SCHEMA", "{field}: {reply}");
    }
    request["op"] = json!("GET");
    request["key"] = json!("A");
    let row = call(&mut ws, request.clone()).await;
    assert_eq!(row["row"]["data"], image, "{row}");
    assert_eq!(row["row"]["version"], "1");
    let mut next = publish.clone();
    next["data"].as_object_mut().unwrap().remove("limitPrice");
    assert_eq!(call(&mut ws, next.clone()).await["level"], "APPLIED");
    let updated = call(&mut ws, request).await;
    assert_eq!(updated["row"]["data"], next["data"]);
}

#[tokio::test]
async fn declared_topic_rejects_drift_and_transaction_bypass() {
    let dir = tempfile::tempdir().unwrap();
    let source = include_bytes!("../../../examples/manifests/orders.yaml");
    let settings = BrokerConfig {
        topic_manifests: vec![Arc::new(
            volts_schema::manifest::Compiled::parse(source).unwrap(),
        )],
        data_dir: Some(dir.path().into()),
        transactions: true,
        ..Default::default()
    };
    drop(BrokerRuntime::new(settings.clone()).unwrap());
    let mut drift = settings.clone();
    drift.topic_manifests.clear();
    assert!(matches!(
        BrokerRuntime::new(drift),
        Err(volts_broker::BrokerInitError::Manifest(_))
    ));
    let (_runtime, url) = with_settings(settings).await;
    let mut writer = transaction_client(&url).await;
    let image = json!({"orderId":"A","symbol":"V","leavesQty":"9007199254740993","status":"OPEN","limitPrice":null});
    let mut tx = transaction(
        json!([{"kind":"put","key":"A","data":image},{"kind":"put","key":"B","data":image}]),
    );
    tx["topic"] = json!("desk.orders");
    let reply = call(&mut writer, tx.clone()).await;
    assert_eq!(reply["code"], "BAD_SCHEMA", "{reply}");
    tx["entries"][1]["data"]["orderId"] = json!("B");
    let ack = call(&mut writer, tx).await;
    assert_eq!(ack["outcome"], "applied", "{ack}");
    let row = call(
        &mut writer,
        json!({"op":"GET","topic":"desk.orders","rid":"r","key":"A"}),
    )
    .await;
    assert_eq!(row["row"]["data"], image, "{row}");
    assert_eq!(row["row"]["version"], "1");
}
