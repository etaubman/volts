//! One blocking caller drives a socket. Only HELLO consumes a reply internally.
//! Reading frames separately preserves ordering even when updates race publish ACKs.

use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::runtime::{Builder, Runtime};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::header, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use volts_protocol::{decode_frame, ProtocolLimits, SUBPROTOCOL};

use crate::set_error;

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Opaque handle allocated by [`volts_session_open`] and consumed by
/// [`volts_session_close`]. Its current-thread runtime advances during calls.
pub struct Session {
    socket: Socket,
    runtime: Runtime,
    wait: Duration,
    // Keep the handshake separate from the per-read storage. Its address
    // remains valid even when a later frame replaces every field below.
    welcome: CString,
    /// Reused storage for the seven NUL-terminated strings returned by [`volts_session_next`].
    arena: Vec<u8>,
}

/// One row for [`volts_session_publish_batch`].
#[repr(C)]
pub struct PublishItem {
    rid: *const c_char,
    topic: *const c_char,
    key: *const c_char,
    data_json: *const c_char,
}

/// Layout must match volts_frame in include/volts.h. Session owns the buffers.
#[repr(C)]
pub struct Frame {
    op: *const c_char,
    rid: *const c_char,
    sid: *const c_char,
    key: *const c_char,
    level: *const c_char,
    offset: *const c_char,
    json: *const c_char,
}

// Translate Rust errors and unwinding panics into the ABI's failure value.
// The thread-local error slot outlives the failing call.
fn ffi<T>(failure: T, call: impl FnOnce() -> Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(Ok(result)) => return result,
        Ok(Err(err)) => set_error(err.to_string()),
        Err(_) => set_error("unexpected client failure"),
    }
    failure
}

// SAFETY: the caller supplies a readable, terminated string for this call.
unsafe fn text<'a>(ptr: *const c_char) -> Result<&'a str> {
    if ptr.is_null() {
        return Err("null string".into());
    }
    Ok(unsafe { CStr::from_ptr(ptr) }.to_str()?)
}

async fn receive(socket: &mut Socket) -> Result<(String, Value)> {
    while let Some(message) = socket.next().await {
        match message? {
            Message::Text(raw) => {
                let frame = decode_frame(&ProtocolLimits::default(), raw.as_bytes())?;
                return Ok((raw, frame));
            }
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) => continue,
            _ => return Err("expected a JSON text frame".into()),
        }
    }
    Err("broker closed connection".into())
}

#[derive(Clone, Copy, PartialEq)]
enum Profile {
    Basic,
    Reads,
    Streams,
}

async fn connect(url: &str, token: Option<&str>, profile: Profile) -> Result<(Socket, CString)> {
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert(header::SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL.parse()?);
    let (mut socket, response) = connect_async(request).await?;
    if response
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|p| p.to_str().ok())
        != Some(SUBPROTOCOL)
    {
        return Err("broker did not negotiate flux.json.v1".into());
    }
    let mut hello = json!({
        "op":"HELLO", "rid":"hello", "versions":[1], "client":"volts-ffi",
        "capabilities":["snapshot","progress"]
    });
    if profile != Profile::Basic {
        hello["capabilities"] = json!([
            "snapshot",
            "progress",
            "dx_extensions_v1",
            "dx_read_v1",
            "dx_query_v1"
        ]);
    }
    if profile == Profile::Streams {
        hello["capabilities"]
            .as_array_mut()
            .expect("static capability list")
            .push(json!("dx_changefeed_v1"));
    }
    if let Some(token) = token {
        hello["token"] = json!(token);
    }
    socket.send(Message::Text(hello.to_string())).await?;
    let (welcome, reply) = receive(&mut socket).await?;
    if profile == Profile::Streams && reply["op"] == "ERROR" {
        return Err(welcome.into());
    }
    if reply["op"] != "WELCOME" || reply["version"] != 1 || reply["rid"] != "hello" {
        return Err(format!("expected WELCOME, received {reply}").into());
    }
    if profile == Profile::Streams && reply["extensions"]["dx_changefeed_v1"]["version"] != 1 {
        return Err("UNSUPPORTED_CAPABILITY".into());
    }
    Ok((socket, CString::new(welcome)?))
}

/// Connect and complete protocol negotiation within one timeout budget.
/// Returns a new handle on success or a null pointer on failure.
///
/// # Safety
/// URL and optional token must be readable NUL-terminated strings.
#[no_mangle]
pub unsafe extern "C" fn volts_session_open(
    url: *const c_char,
    token: *const c_char,
    timeout_ms: u32,
) -> *mut Session {
    unsafe { open(url, token, timeout_ms, Profile::Basic) }
}

/// Open a session that offers v1 data reads and query pagination.
/// A legacy peer can still accept HELLO. Check capabilities before sending.
///
/// # Safety
/// URL and optional token must be valid NUL-terminated strings.
#[no_mangle]
pub unsafe extern "C" fn volts_session_open_dx(
    url: *const c_char,
    token: *const c_char,
    timeout_ms: u32,
) -> *mut Session {
    unsafe { open(url, token, timeout_ms, Profile::Reads) }
}

/// Require changefeed v1 in addition to offering application reads.
/// A HELLO refusal leaves the complete JSON error in volts_last_error.
///
/// # Safety
/// URL and optional token must be readable NUL-terminated strings.
#[no_mangle]
pub unsafe extern "C" fn volts_session_open_streams(
    url: *const c_char,
    token: *const c_char,
    timeout_ms: u32,
) -> *mut Session {
    unsafe { open(url, token, timeout_ms, Profile::Streams) }
}

unsafe fn open(
    url: *const c_char,
    token: *const c_char,
    timeout_ms: u32,
    profile: Profile,
) -> *mut Session {
    ffi(ptr::null_mut(), || {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err("open a blocking session outside a Tokio runtime".into());
        }
        if timeout_ms == 0 {
            return Err("timeout must be positive".into());
        }
        let url = unsafe { text(url)? };
        let token = if token.is_null() {
            None
        } else {
            Some(unsafe { text(token)? })
        };
        let wait = Duration::from_millis(timeout_ms.into());
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let (socket, welcome) =
            match runtime.block_on(async { timeout(wait, connect(url, token, profile)).await }) {
                Ok(result) => result?,
                Err(_) => {
                    // A blocking DNS lookup may still be in progress.
                    runtime.shutdown_background();
                    return Err("connect timed out".into());
                }
            };
        Ok(Box::into_raw(Box::new(Session {
            socket,
            runtime,
            wait,
            welcome,
            arena: Vec::new(),
        })))
    })
}

/// Borrow the original `WELCOME` JSON, including the negotiated limits.
///
/// # Safety
/// A non-null session must be live. The returned string is borrowed until close.
#[no_mangle]
pub unsafe extern "C" fn volts_session_welcome(session: *const Session) -> *const c_char {
    ffi(ptr::null(), || {
        let session = unsafe { session.as_ref() }.ok_or("null session")?;
        Ok(session.welcome.as_ptr())
    })
}

/// Release all session storage even if the closing handshake times out.
///
/// # Safety
/// The session must be live, exclusively held and closed exactly once. NULL is valid.
#[no_mangle]
pub unsafe extern "C" fn volts_session_close(session: *mut Session) {
    if !session.is_null() {
        ffi((), || {
            let Session {
                runtime,
                mut socket,
                wait,
                ..
            } = *unsafe { Box::from_raw(session) };
            if tokio::runtime::Handle::try_current().is_err() {
                let _ = runtime.block_on(async { timeout(wait, socket.close(None)).await });
            }
            runtime.shutdown_background();
            Ok(())
        });
    }
}

fn prepare_publish_command(rid: &str, topic: &str, key: &str, data_json: &str) -> Result<String> {
    let data: Value = serde_json::from_str(data_json)?;
    if !data.is_object() {
        return Err("publish data must be a JSON object".into());
    }
    let command = json!({
        "op":"PUBLISH","rid":rid, "topic":topic, "key":key, "data":data
    });
    let frame = command.to_string();
    decode_frame(&ProtocolLimits::default(), frame.as_bytes())?;
    Ok(frame)
}

// SAFETY: session is an exclusive handle from volts_session_open.
fn send_validated(session: &mut Session, frame: String) -> Result<i32> {
    session
        .runtime
        .block_on(async { timeout(session.wait, session.socket.send(Message::Text(frame))).await })
        .map_err(|_| -> Box<dyn std::error::Error> { "send timed out".into() })??;
    Ok(0)
}

// SAFETY: session is an exclusive handle from volts_session_open.
unsafe fn send(session: *mut Session, frame: String) -> Result<i32> {
    let session = unsafe { session.as_mut() }.ok_or("null session")?;
    decode_frame(&ProtocolLimits::default(), frame.as_bytes())?;
    send_validated(session, frame)
}

fn field_text<'a>(value: &'a Value, name: &str) -> &'a str {
    value.get(name).and_then(|v| v.as_str()).unwrap_or("")
}

fn reserve_frame(arena: &mut Vec<u8>, total: usize) -> Result<()> {
    // Retain the previous storage if capacity expansion fails. A fallible
    // reserve lets the caller see a local error before we publish any pointers.
    arena
        .try_reserve(total.saturating_sub(arena.len()))
        .map_err(|_| "frame storage unavailable")?;
    arena.clear();
    Ok(())
}

fn frame_from_arena(arena: &mut Vec<u8>, raw: &str, value: &Value) -> Result<Frame> {
    if raw.bytes().any(|b| b == 0) {
        return Err("embedded nul in Volts string".into());
    }
    let op = field_text(value, "op");
    let rid = field_text(value, "rid");
    let sid = field_text(value, "sid");
    let key = field_text(value, "key");
    let level = field_text(value, "level");
    let offset = field_text(value, "offset");
    let total =
        op.len() + rid.len() + sid.len() + key.len() + level.len() + offset.len() + raw.len() + 7;
    reserve_frame(arena, total)?;
    let mut write = |text: &str| -> Result<usize> {
        if text.bytes().any(|b| b == 0) {
            return Err("embedded nul in Volts string".into());
        }
        let start = arena.len();
        arena.extend_from_slice(text.as_bytes());
        arena.push(0);
        Ok(start)
    };
    let op_off = write(op)?;
    let rid_off = write(rid)?;
    let sid_off = write(sid)?;
    let key_off = write(key)?;
    let level_off = write(level)?;
    let offset_off = write(offset)?;
    let json_off = write(raw)?;
    let base = arena.as_ptr();
    // SAFETY: arena is not mutated until the next read after all offsets are recorded.
    Ok(Frame {
        op: unsafe { base.add(op_off) as *const c_char },
        rid: unsafe { base.add(rid_off) as *const c_char },
        sid: unsafe { base.add(sid_off) as *const c_char },
        key: unsafe { base.add(key_off) as *const c_char },
        level: unsafe { base.add(level_off) as *const c_char },
        offset: unsafe { base.add(offset_off) as *const c_char },
        json: unsafe { base.add(json_off) as *const c_char },
    })
}

/// Send a JSON command. Zero means the socket write completed. Read replies
/// separately with [`volts_session_next`], correlating by request ID.
///
/// # Safety
/// Non-null arguments must be an exclusive open session and a NUL-terminated JSON command.
#[no_mangle]
pub unsafe extern "C" fn volts_session_send(session: *mut Session, frame: *const c_char) -> i32 {
    ffi(-1, || unsafe { send(session, text(frame)?.to_owned()) })
}

fn dx_version(session: &Session, name: &str) -> Result<bool> {
    let reply: Value = serde_json::from_slice(session.welcome.as_bytes())?;
    Ok(reply["extensions"][name]["version"] == 1)
}

/// 1 for accepted version 1, 0 for absent or unsupported, negative for invalid input.
///
/// # Safety
/// Use a live session and a NUL-terminated UTF-8 name.
#[no_mangle]
pub unsafe extern "C" fn volts_session_supports(
    session: *const Session,
    name: *const c_char,
) -> i32 {
    ffi(-1, || {
        let session = unsafe { session.as_ref() }.ok_or("null session")?;
        Ok(i32::from(dx_version(session, unsafe { text(name)? })?))
    })
}

/// Send a read or query command. Read replies in wire order with volts_session_next.
///
/// # Safety
/// The session must be live and exclusive. Input strings must be NUL-terminated UTF-8.
#[no_mangle]
pub unsafe extern "C" fn volts_session_read(
    session: *mut Session,
    operation: *const c_char,
    rid: *const c_char,
    fields_json: *const c_char,
) -> i32 {
    ffi(-1, || {
        let session = unsafe { session.as_mut() }.ok_or("null session")?;
        let op = unsafe { text(operation)? };
        let capability = match op {
            "GET" | "GET_MANY" | "COUNT" | "DESCRIBE_TOPIC" => "dx_read_v1",
            "QUERY" | "QUERY_NEXT" | "EXPLAIN_QUERY" | "QUERY_CANCEL" => "dx_query_v1",
            _ => return Err("unknown read operation".into()),
        };
        if !dx_version(session, capability)? {
            return Err("UNSUPPORTED_CAPABILITY".into());
        }
        let request_id = unsafe { text(rid)? };
        let raw = unsafe { text(fields_json)? };
        if request_id.is_empty() || request_id.len() > 128 {
            return Err("invalid request ID".into());
        }
        let limits = ProtocolLimits::default();
        if raw.len() > limits.limits.max_frame_bytes {
            return Err("request too large".into());
        }
        let mut body: Value = serde_json::from_str(raw)?;
        let fields = body.as_object_mut().ok_or("expected a JSON object")?;
        if fields.contains_key("op") || fields.contains_key("rid") {
            return Err("op and rid are separate arguments".into());
        }
        fields.insert("rid".into(), json!(request_id));
        fields.insert("op".into(), json!(op));
        let frame = serde_json::to_string(&body)?;
        decode_frame(&ProtocolLimits::default(), frame.as_bytes())?;
        send_validated(session, frame)
    })
}

/// Send a primary-key lookup. The row image is available in the matching GET_RESULT.
///
/// # Safety
/// The session must be live and exclusive. Input strings must be NUL-terminated UTF-8.
#[no_mangle]
pub unsafe extern "C" fn volts_session_get(
    session: *mut Session,
    rid: *const c_char,
    topic: *const c_char,
    key: *const c_char,
) -> i32 {
    ffi(-1, || {
        let topic = unsafe { text(topic)? };
        let key = unsafe { text(key)? };
        let payload = CString::new(json!({"topic":topic,"key":key}).to_string())?;
        let status = unsafe { volts_session_read(session, c"GET".as_ptr(), rid, payload.as_ptr()) };
        Ok(status)
    })
}

/// Request current rows and live updates. Collect every `ROWS` frame for
/// `sid` through `SNAPSHOT_END` before exposing the initial view.
///
/// # Safety
/// Supply an exclusive open session and NUL-terminated strings. Filter may be NULL.
#[no_mangle]
pub unsafe extern "C" fn volts_session_subscribe(
    session: *mut Session,
    rid: *const c_char,
    sid: *const c_char,
    topic: *const c_char,
    filter: *const c_char,
) -> i32 {
    ffi(-1, || unsafe {
        let mut command = json!({
            "op":"SUBSCRIBE", "rid":text(rid)?, "sid":text(sid)?, "topic":text(topic)?,
            "mode":"snapshot_live"
        });
        if !filter.is_null() {
            command["where"] = json!(text(filter)?);
        }
        send(session, command.to_string())
    })
}

/// Send a full JSON object for `key`. The corresponding `UPSERT` may reach
/// this session before the broker acknowledges the write.
///
/// # Safety
/// Supply an exclusive open session and NUL-terminated strings.
#[no_mangle]
pub unsafe extern "C" fn volts_session_publish(
    session: *mut Session,
    rid: *const c_char,
    topic: *const c_char,
    key: *const c_char,
    data_json: *const c_char,
) -> i32 {
    ffi(-1, || unsafe {
        let session = session.as_mut().ok_or("null session")?;
        let frame =
            prepare_publish_command(text(rid)?, text(topic)?, text(key)?, text(data_json)?)?;
        send_validated(session, frame)
    })
}

/// Send up to `count` validated publish commands in one runtime entry. On failure,
/// `sent` reports how many writes completed and the session may need reconciliation.
///
/// # Safety
/// Non-null `items` must hold `count` readable entries. `sent` may be NULL.
#[no_mangle]
pub unsafe extern "C" fn volts_session_publish_batch(
    session: *mut Session,
    items: *const PublishItem,
    count: usize,
    sent: *mut usize,
) -> i32 {
    ffi(-1, || unsafe {
        let session = session.as_mut().ok_or("null session")?;
        if items.is_null() && count != 0 {
            return Err("null publish batch".into());
        }
        let slice = std::slice::from_raw_parts(items, count);
        let mut completed = 0usize;
        let result: Result<()> = session.runtime.block_on(async {
            for item in slice {
                let frame = prepare_publish_command(
                    text(item.rid)?,
                    text(item.topic)?,
                    text(item.key)?,
                    text(item.data_json)?,
                )?;
                timeout(session.wait, session.socket.send(Message::Text(frame)))
                    .await
                    .map_err(|_| "send timed out")??;
                completed += 1;
            }
            Ok(())
        });
        if !sent.is_null() {
            *sent = completed;
        }
        result?;
        Ok(0)
    })
}

/// Read one JSON frame, including broker errors and heartbeats. Only a
/// return value of one initializes `out`. Zero indicates an idle timeout
/// and a negative result indicates a local failure.
///
/// # Safety
/// Non-null arguments must be an exclusive open session and a writable frame. All returned strings
/// are borrowed until the next read on this session or session close.
#[no_mangle]
pub unsafe extern "C" fn volts_session_next(session: *mut Session, out: *mut Frame) -> i32 {
    ffi(-1, || {
        let session = unsafe { session.as_mut() }.ok_or("null session")?;
        if out.is_null() {
            return Err("null output frame".into());
        }
        let Ok(result) = session
            .runtime
            .block_on(async { timeout(session.wait, receive(&mut session.socket)).await })
        else {
            return Ok(0);
        };
        let (raw, value) = result?;
        let frame = frame_from_arena(&mut session.arena, &raw, &value)?;
        unsafe { out.write(frame) };
        Ok(1)
    })
}

#[cfg(test)]
mod arena_tests {
    use super::*;

    #[test]
    fn capacity_failure_reports_error_and_leaves_arena_reusable() {
        let mut arena = b"previous".to_vec();
        let rc = ffi(-1, || {
            reserve_frame(&mut arena, usize::MAX)?;
            Ok(0)
        });
        assert_eq!(rc, -1);
        assert_eq!(arena, b"previous");
        assert_eq!(
            unsafe { text(crate::volts_last_error()).unwrap() },
            "frame storage unavailable"
        );
        reserve_frame(&mut arena, 100).unwrap();
        assert!(arena.is_empty() && arena.capacity() >= 100);
    }

    #[test]
    fn arena_frame_reuses_storage_without_extra_allocations() {
        let mut arena = Vec::new();
        let value = json!({
            "op":"UPSERT","rid":"r","sid":"s","key":"k","level":"","offset":"1"
        });
        let frame = frame_from_arena(&mut arena, r#"{"op":"UPSERT","rid":"r"}"#, &value).unwrap();
        assert_eq!(unsafe { text(frame.op).unwrap() }, "UPSERT");
        let value2 = json!({"op":"ACK","rid":"r2"});
        let frame2 = frame_from_arena(&mut arena, r#"{"op":"ACK","rid":"r2"}"#, &value2).unwrap();
        assert_eq!(unsafe { text(frame2.op).unwrap() }, "ACK");
        assert!(arena.len() < 512);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::MaybeUninit;
    use std::net::TcpListener;
    use std::thread;
    use tokio_tungstenite::tungstenite::{
        accept_hdr,
        handshake::server::{Request, Response},
    };

    #[test]
    fn panics_are_reported_as_failures_at_the_ffi_boundary() {
        let status = ffi(-1, || panic!("test panic"));
        assert_eq!(status, -1);
        assert_eq!(
            unsafe { text(crate::volts_last_error()).unwrap() },
            "unexpected client failure"
        );
    }

    #[test]
    fn last_error_belongs_to_the_calling_thread() {
        let message = unsafe {
            assert!(volts_session_open(ptr::null(), ptr::null(), 100).is_null());
            crate::volts_last_error()
        };
        thread::spawn(|| unsafe {
            assert_eq!(volts_session_next(ptr::null_mut(), ptr::null_mut()), -1);
            assert_eq!(text(crate::volts_last_error()).unwrap(), "null session");
        })
        .join()
        .unwrap();
        assert_eq!(unsafe { text(message).unwrap() }, "null string");
    }

    #[test]
    #[allow(clippy::result_large_err)] // tungstenite's handshake callback signature
    fn live_session_preserves_frame_order_and_can_read_after_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = CString::new(format!("ws://{}/v1/ws", listener.local_addr().unwrap())).unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut socket = accept_hdr(stream, |req: &Request, mut res: Response| {
                assert_eq!(req.headers()[header::SEC_WEBSOCKET_PROTOCOL], SUBPROTOCOL);
                res.headers_mut()
                    .insert(header::SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL.parse().unwrap());
                Ok(res)
            })
            .unwrap();
            let hello: Value =
                serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(hello["token"], "test-token");
            let welcome = json!({"op":"WELCOME","version":1,"rid":hello["rid"]});
            socket.send(Message::Text(welcome.to_string())).unwrap();
            let sub: Value =
                serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(sub["where"], "/region = 'EMEA'");
            assert_eq!(sub["mode"], "snapshot_live");
            let publish: Value =
                serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
            assert_eq!(publish["key"], "a\"b");
            assert_eq!(publish["data"]["quantity"], 25);
            for frame in [
                json!({"op":"UPSERT","key":publish["key"],"sid":sub["sid"],"offset":"12"}),
                json!({"op":"ACK","rid":publish["rid"],"level":"APPLIED","offset":"12"}),
            ] {
                socket.send(Message::Text(frame.to_string())).unwrap();
            }
            let raw = socket.read().unwrap().into_text().unwrap();
            assert_eq!(raw, r#"{"op":"UNSUBSCRIBE","rid":"u","sid":"book"}"#);
            assert!(matches!(socket.read().unwrap(), Message::Close(_)));
        });

        unsafe {
            let session = volts_session_open(url.as_ptr(), c"test-token".as_ptr(), 5000);
            assert!(!session.is_null());
            assert_eq!(
                crate::volts_validate_welcome_json(volts_session_welcome(session)),
                0
            );
            let mut frame = MaybeUninit::uninit();
            (*session).wait = Duration::from_millis(5);
            assert_eq!(volts_session_next(session, frame.as_mut_ptr()), 0);
            (*session).wait = Duration::from_secs(5);
            assert_eq!(volts_session_send(session, c"{}".as_ptr()), -1);
            assert_eq!(
                volts_session_subscribe(
                    session,
                    c"s".as_ptr(),
                    c"book".as_ptr(),
                    c"orders".as_ptr(),
                    c"/region = 'EMEA'".as_ptr(),
                ),
                0
            );
            for (data, expected) in [(c"[]", -1), (c"{\"quantity\":25}", 0)] {
                assert_eq!(
                    volts_session_publish(
                        session,
                        c"fill".as_ptr(),
                        c"orders".as_ptr(),
                        c"a\"b".as_ptr(),
                        data.as_ptr(),
                    ),
                    expected
                );
            }
            assert_eq!(volts_session_next(session, frame.as_mut_ptr()), 1);
            let event = frame.assume_init_ref();
            assert_eq!(text(event.op).unwrap(), "UPSERT");
            assert_eq!(text(event.sid).unwrap(), "book");
            assert_eq!(text(event.key).unwrap(), "a\"b");
            assert_eq!(volts_session_next(session, frame.as_mut_ptr()), 1);
            let ack = frame.assume_init_ref();
            assert_eq!(text(ack.rid).unwrap(), "fill");
            assert_eq!(text(ack.level).unwrap(), "APPLIED");
            assert_eq!(text(ack.offset).unwrap(), "12");
            let raw = cr#"{"op":"UNSUBSCRIBE","rid":"u","sid":"book"}"#;
            assert_eq!(volts_session_send(session, raw.as_ptr()), 0);
            volts_session_close(session);
        }
        server.join().unwrap();
    }
}
