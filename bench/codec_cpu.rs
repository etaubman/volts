//! Linux single-thread benchmark clock. Wall time and scheduler accounting
//! cannot substitute for this counter in a short CPU microbenchmark.
#[cfg(target_os = "linux")]
pub fn thread_ns() -> Option<u64> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes one timespec to the live local variable.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 {
        return None;
    }
    u64::try_from(time.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(time.tv_nsec).ok()?)
}

#[cfg(not(target_os = "linux"))]
pub fn thread_ns() -> Option<u64> {
    None
}
