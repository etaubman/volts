//! C ABI for blocking WebSocket sessions and binary frame decoding.

#![allow(clippy::manual_c_str_literals)]

#[cfg(test)]
mod abi_tests;
mod session;

use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::ptr;

use volts_protocol::{decode_binary_frame, golden_welcome_frame, DecodeOutcome};

// A failure on another thread must never invalidate a returned error pointer.
thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_error(msg: impl Into<String>) {
    let message = CString::new(msg.into()).unwrap_or_else(|_| c"error".to_owned());
    LAST_ERROR.set(Some(message));
}

/// Returns library version string (caller must not free).
#[no_mangle]
#[allow(clippy::manual_c_str_literals)]
pub extern "C" fn volts_version() -> *const c_char {
    static VER: &[u8] = concat!(env!("CARGO_PKG_VERSION"), "\0").as_bytes();
    VER.as_ptr() as *const c_char
}

/// Borrowed until the next failing call on this thread, or thread exit.
#[no_mangle]
pub extern "C" fn volts_last_error() -> *const c_char {
    LAST_ERROR.with_borrow(|message| message.as_ref().map_or(ptr::null(), |s| s.as_ptr()))
}

/// Decode a `flux.bin.v1` frame. Returns payload length or negative error code.
///
/// # Safety
/// Non-null `data` must point to `len` valid bytes. Non-null `out_payload`
/// must point to `out_cap` writable bytes.
#[no_mangle]
pub unsafe extern "C" fn volts_decode_frame(
    data: *const u8,
    len: usize,
    out_payload: *mut u8,
    out_cap: usize,
) -> isize {
    if data.is_null() {
        set_error("null data");
        return -1;
    }
    let slice = unsafe { std::slice::from_raw_parts(data, len) };
    match decode_binary_frame(slice) {
        DecodeOutcome::Complete(decoded) => {
            if decoded.payload.len() > out_cap {
                set_error("buffer too small");
                return -2;
            }
            if !out_payload.is_null() && out_cap > 0 {
                unsafe {
                    ptr::copy_nonoverlapping(
                        decoded.payload.as_ptr(),
                        out_payload,
                        decoded.payload.len(),
                    );
                }
            }
            decoded.payload.len() as isize
        }
        DecodeOutcome::Need(_) => {
            set_error("incomplete frame");
            -3
        }
        DecodeOutcome::Error(e) => {
            set_error(e.to_string());
            -4
        }
    }
}

/// Write golden welcome frame into `out` if capacity suffices. Returns frame length or negative error.
///
/// # Safety
/// `out` must point to `out_cap` writable bytes when non-null.
#[no_mangle]
pub unsafe extern "C" fn volts_golden_welcome_frame(out: *mut u8, out_cap: usize) -> isize {
    let frame = golden_welcome_frame();
    if frame.len() > out_cap {
        set_error("buffer too small");
        return -2;
    }
    if !out.is_null() {
        unsafe {
            ptr::copy_nonoverlapping(frame.as_ptr(), out, frame.len());
        }
    }
    frame.len() as isize
}

/// Validate UTF-8 JSON payload starts with WELCOME op. Returns 0 on success.
///
/// # Safety
/// Non-null `payload` must point to a readable, NUL-terminated byte string.
#[no_mangle]
pub unsafe extern "C" fn volts_validate_welcome_json(payload: *const c_char) -> i32 {
    if payload.is_null() {
        set_error("null payload");
        return -1;
    }
    let s = unsafe { CStr::from_ptr(payload) };
    let Ok(text) = s.to_str() else {
        set_error("invalid utf8");
        return -2;
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(text) else {
        set_error("invalid json");
        return -3;
    };
    if v.get("op").and_then(|x| x.as_str()) != Some("WELCOME") {
        set_error("expected WELCOME");
        return -4;
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ffi_golden_roundtrip() {
        let mut buf = vec![0u8; 4096];
        let n = unsafe { volts_golden_welcome_frame(buf.as_mut_ptr(), buf.len()) };
        assert!(n > 0);
        let mut payload = vec![0u8; 4096];
        let plen = unsafe {
            volts_decode_frame(
                buf.as_ptr(),
                n as usize,
                payload.as_mut_ptr(),
                payload.len(),
            )
        };
        assert!(plen > 0);
        payload.truncate(plen as usize);
        let cstr = CString::new(payload).unwrap();
        assert_eq!(unsafe { volts_validate_welcome_json(cstr.as_ptr()) }, 0);
    }
}
