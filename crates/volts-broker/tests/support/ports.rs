//! Fixed multiprocess-test ports, moved below the kernel's ephemeral port range: parallel
//! tests' outgoing connections take source ports from that range and can otherwise hold a
//! port a broker is about to bind.

/// A test's fixed port (`35000..39000`), shifted to sit just below the ephemeral range.
/// The same input always maps to the same port, so restarts rebind the address they had.
pub fn port(fixed: u16) -> u16 {
    assert!(
        (35_000..39_000).contains(&fixed),
        "test port {fixed} outside 35000..39000"
    );
    ephemeral_floor().saturating_sub(4_000).max(10_000) + (fixed - 35_000)
}

fn ephemeral_floor() -> u16 {
    std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
        .ok()
        .and_then(|s| s.split_whitespace().next()?.parse().ok())
        .unwrap_or(32_768)
}
