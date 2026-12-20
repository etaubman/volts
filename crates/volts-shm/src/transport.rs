//! Transport selection: shared memory with TCP/WS fallback.

#[derive(Debug, Clone, Copy)]
pub enum TransportMode {
    SharedMemory,
    TcpFallback,
    WebSocketFallback,
}

pub fn fallback_ws_available() -> bool {
    std::env::var("VOLTS_FORCE_SHM_ONLY").is_err()
}

pub fn select_transport(shm_ok: bool) -> TransportMode {
    if shm_ok && cfg!(target_os = "linux") {
        TransportMode::SharedMemory
    } else if fallback_ws_available() {
        TransportMode::WebSocketFallback
    } else {
        TransportMode::TcpFallback
    }
}
