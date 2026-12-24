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
    strings: Vec<CString>,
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

async fn connect(url: &str, token: Option<&str>) -> Result<(Socket, CString)> {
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
    if let Some(token) = token {
        hello["token"] = json!(token);
    }
    socket.send(Message::Text(hello.to_string())).await?;
    let (welcome, reply) = receive(&mut socket).await?;
    if reply["op"] != "WELCOME" || reply["version"] != 1 || reply["rid"] != "hello" {
        return Err(format!("expected WELCOME, received {reply}").into());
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
            match runtime.block_on(async { timeout(wait, connect(url, token)).await }) {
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
            strings: Vec::new(),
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

// SAFETY: session is an exclusive handle from volts_session_open.
unsafe fn send(session: *mut Session, frame: String) -> Result<i32> {
    let session = unsafe { session.as_mut() }.ok_or("null session")?;
    decode_frame(&ProtocolLimits::default(), frame.as_bytes())?;
    session
        .runtime
        .block_on(async { timeout(session.wait, session.socket.send(Message::Text(frame))).await })
        .map_err(|_| "send timed out")??;
    Ok(0)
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
        let data: Value = serde_json::from_str(text(data_json)?)?;
        if !data.is_object() {
            return Err("publish data must be a JSON object".into());
        }
        let command = json!({
            "op":"PUBLISH","rid":text(rid)?, "topic":text(topic)?, "key":text(key)?, "data":data
        });
        send(session, command.to_string())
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
        // Each CString owns a separate allocation. Growing the vector moves
        // the owners while the pointers handed to C keep their addresses.
        // Build every field before publishing the frame to the caller.
        session.strings.clear();
        let mut store = |s: CString| {
            let ptr = s.as_ptr();
            session.strings.push(s);
            ptr
        };
        let field = |name: &str| CString::new(value[name].as_str().unwrap_or(""));
        let frame = Frame {
            op: store(field("op")?),
            rid: store(field("rid")?),
            sid: store(field("sid")?),
            key: store(field("key")?),
            level: store(field("level")?),
            offset: store(field("offset")?),
            json: store(CString::new(raw)?),
        };
        unsafe { out.write(frame) };
        Ok(1)
    })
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
