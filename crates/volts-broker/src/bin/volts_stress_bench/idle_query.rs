//! Q22-05. One negotiated query session, no operation during measurement.
use super::{json, Broker, Duration, Instant, Message, StdTcpStream, Value};
use tokio_tungstenite::tungstenite::{client, WebSocket};

pub(super) type Session = WebSocket<StdTcpStream>;

fn call(ws: &mut Session, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        assert!(Instant::now() < until, "idle audit deadline");
        match ws.read().unwrap() {
            Message::Text(text) => {
                let reply: Value = serde_json::from_str(&text).unwrap();
                if reply["op"] == "HEARTBEAT" {
                    continue;
                }
                assert_eq!(req["rid"], reply["rid"], "{reply}");
                return reply;
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            _ => panic!("unexpected idle traffic"),
        }
    }
}

pub(super) fn open(b: &Broker) -> Session {
    let tcp = StdTcpStream::connect(("127.0.0.1", b.spec.ws_port)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tcp.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let (mut ws, _) = client(b.ws_url.as_str(), tcp).unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","versions":[1],"rid":"q22","capabilities":["dx_extensions_v1","dx_query_v1","dx_read_v1","dx_changefeed_v1"]}),
    );
    assert_eq!(welcome["op"], "WELCOME");
    for cap in ["dx_query_v1", "dx_read_v1", "dx_changefeed_v1"] {
        assert_eq!(welcome["extensions"][cap]["version"], 1, "{welcome}");
    }
    ws
}

pub(super) fn verify(ws: &mut Session) {
    // Check liveness on the original socket only after the metrics cut.
    let reply = call(ws, json!({"op":"COUNT","rid":"end","topic":"bench.ramp"}));
    assert_eq!(reply["op"], "COUNT_RESULT", "{reply}");
    eprintln!("[Q22] idle session verified");
}
