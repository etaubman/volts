//! Exercise return codes at the C boundary independently of the command-line examples.

use std::ffi::{CStr, CString};
use std::net::TcpListener;
use std::ptr;
use std::thread;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::{
    accept_hdr,
    handshake::server::{Request, Response},
    http::header,
    Message,
};
use volts_protocol::SUBPROTOCOL;

use crate::session::*;
use crate::*;

fn error() -> String {
    let ptr = volts_last_error();
    assert!(!ptr.is_null());
    unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().into()
}

#[test]
fn binary_errors_leave_the_destination_untouched() {
    let mut frame = golden_welcome_frame();
    let mut guard = [0x57; 256];
    unsafe {
        assert_eq!(
            CStr::from_ptr(volts_version()).to_bytes(),
            env!("CARGO_PKG_VERSION").as_bytes()
        );
        assert_eq!(
            volts_golden_welcome_frame(ptr::null_mut(), frame.len()),
            frame.len() as isize
        );
        assert_eq!(
            volts_golden_welcome_frame(guard.as_mut_ptr(), frame.len() - 1),
            -2
        );
        assert_eq!(error(), "buffer too small");
        let n = volts_decode_frame(frame.as_ptr(), frame.len(), ptr::null_mut(), guard.len());
        assert!(n > 0);
        assert_eq!(
            volts_decode_frame(ptr::null(), 0, guard.as_mut_ptr(), guard.len()),
            -1
        );
        assert_eq!(error(), "null data");
        assert_eq!(
            volts_decode_frame(frame.as_ptr(), usize::MAX, guard.as_mut_ptr(), guard.len()),
            -1
        );
        assert_eq!(error(), "invalid frame length");
        assert_eq!(
            volts_decode_frame(
                frame.as_ptr(),
                frame.len(),
                guard.as_mut_ptr(),
                n as usize - 1
            ),
            -2
        );
        for len in 0..frame.len() {
            assert_eq!(
                volts_decode_frame(frame.as_ptr(), len, guard.as_mut_ptr(), guard.len()),
                -3
            );
        }
        assert_eq!(error(), "incomplete frame");
        frame[5] = 255;
        assert_eq!(
            volts_decode_frame(frame.as_ptr(), frame.len(), guard.as_mut_ptr(), guard.len()),
            -4
        );
        assert_eq!(error(), "unknown command");
    }
    assert_eq!(guard, [0x57; 256]);
}

#[test]
fn invalid_welcome_diagnostics_distinguish_encoding_and_protocol() {
    for (s, status, reason) in [
        (ptr::null(), -1, "null payload"),
        (c"\xff".as_ptr(), -2, "invalid utf8"),
        (c"{".as_ptr(), -3, "invalid json"),
        (c"[]".as_ptr(), -4, "expected WELCOME"),
        (c"{\"op\":42}".as_ptr(), -4, "expected WELCOME"),
    ] {
        assert_eq!(unsafe { volts_validate_welcome_json(s) }, status);
        assert_eq!(error(), reason);
    }
    // A message from a foreign source can itself be unsuitable for a C string.
    set_error("interior\0nul");
    assert_eq!(error(), "error");
}

#[test]
fn invalid_handles_and_strings_report_errors_without_io() {
    unsafe {
        assert!(volts_session_open(c"invalid".as_ptr(), ptr::null(), 0).is_null());
        assert_eq!(error(), "timeout must be positive");
        assert!(volts_session_open(c"ws://localhost".as_ptr(), c"\xff".as_ptr(), 1).is_null());
        assert!(error().contains("utf-8"));
        assert!(volts_session_open(c"no url".as_ptr(), ptr::null(), 100).is_null());
        assert!(volts_session_welcome(ptr::null()).is_null());
        assert_eq!(error(), "null session");
        assert_eq!(volts_session_send(ptr::null_mut(), c"{}".as_ptr()), -1);
        assert_eq!(error(), "null session");
        assert_eq!(volts_session_send(ptr::null_mut(), ptr::null()), -1);
        assert_eq!(error(), "null string");
        volts_session_close(ptr::null_mut());
    }
}

#[test]
fn blocking_open_inside_an_async_runtime_is_refused_before_io() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let handle = unsafe { volts_session_open(c"ws://localhost".as_ptr(), ptr::null(), 100) };
        assert!(handle.is_null());
        assert!(error().contains("outside a Tokio runtime"));
    });
}

#[test]
fn a_stalled_handshake_honors_the_open_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = CString::new(format!("ws://{}/v1/ws", listener.local_addr().unwrap())).unwrap();
    let session = unsafe { volts_session_open(url.as_ptr(), ptr::null(), 25) };
    assert!(session.is_null());
    assert_eq!(error(), "connect timed out");
}

/// Bind before launching the server so the client never races for a free port.
#[allow(clippy::result_large_err)]
fn peer(messages: Option<Vec<Message>>) -> (CString, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = CString::new(format!("ws://{}/v1/ws", listener.local_addr().unwrap())).unwrap();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut socket = accept_hdr(stream, |req: &Request, mut res: Response| {
            assert_eq!(req.headers()[header::SEC_WEBSOCKET_PROTOCOL], SUBPROTOCOL);
            if messages.is_some() {
                res.headers_mut()
                    .insert(header::SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL.parse().unwrap());
            }
            Ok(res)
        })
        .unwrap();
        if let Some(messages) = messages {
            let hello: Value =
                serde_json::from_str(socket.read().unwrap().to_text().unwrap()).unwrap();
            assert!(hello.get("token").is_none());
            for frame in messages {
                socket.send(frame).unwrap();
            }
            // Keep the socket alive until the client finishes. It may reply to a ping.
            while let Ok(Message::Pong(_)) = socket.read() {}
        }
    });
    (url, server)
}

#[test]
fn unnegotiated_or_invalid_welcome_never_yields_a_session() {
    let (url, server) = peer(None);
    assert!(unsafe { volts_session_open(url.as_ptr(), ptr::null(), 5000) }.is_null());
    assert!(error().contains("negotiate"));
    server.join().unwrap();

    for (reply, reason) in [
        (Message::Close(None), "closed"),
        (Message::Binary(vec![1]), "JSON text"),
        (Message::Text("{}".into()), "op"),
        (
            Message::Text(json!({"op":"WELCOME","version":1,"rid":"other"}).to_string()),
            "expected WELCOME",
        ),
        (
            Message::Text(json!({"op":"WELCOME","version":2,"rid":"hello"}).to_string()),
            "expected WELCOME",
        ),
        (
            Message::Text(json!({"op":"ERROR","code":"AUTH_FAILED"}).to_string()),
            "AUTH_FAILED",
        ),
    ] {
        let (url, server) = peer(Some(vec![reply]));
        assert!(unsafe { volts_session_open(url.as_ptr(), ptr::null(), 5000) }.is_null());
        assert!(error().contains(reason), "{}", error());
        server.join().unwrap();
    }
}

#[test]
fn reads_skip_control_frames_and_refuse_to_truncate_embedded_nul() {
    let (url, server) = peer(Some(vec![
        Message::Ping(vec![3]),
        Message::Pong(vec![4]),
        Message::Text(json!({"op":"WELCOME","version":1,"rid":"hello"}).to_string()),
        Message::Text(json!({"op":"UPSERT","key":"left\0right"}).to_string()),
        Message::Text(json!({"op":"HEARTBEAT"}).to_string()),
    ]));
    unsafe {
        let session = volts_session_open(url.as_ptr(), ptr::null(), 5000);
        assert!(!session.is_null());
        assert_eq!(volts_session_next(session, ptr::null_mut()), -1);
        assert_eq!(error(), "null output frame");
        let mut frame = std::mem::MaybeUninit::uninit();
        assert_eq!(volts_session_next(session, frame.as_mut_ptr()), -1);
        assert!(error().contains("nul"));
        assert_eq!(volts_session_next(session, frame.as_mut_ptr()), 1);
        volts_session_close(session);
    }
    server.join().unwrap();
}
