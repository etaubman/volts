// Harness-only block inserted immediately after the engine records its cut.
// Use a fixed slot per (book, offset), independent of thread scheduling.
{
    use std::os::unix::fs::FileExt;
    static TRACE: std::sync::OnceLock<Option<std::fs::File>> = std::sync::OnceLock::new();
    if offset > 125 {
        if let Some(book) = self.topic_name.strip_prefix("book") {
            if let Some(file) = TRACE.get_or_init(|| {
                std::env::var_os("VOLTS_DESK_TRACE")
                    .map(|path| std::fs::File::create_new(path).unwrap())
            }) {
                let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
                // SAFETY: ts is writable and lives until clock_gettime returns.
                assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) }, 0);
                let ns = ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64;
                let index = (offset - 126) * 40 + book.parse::<u64>().unwrap();
                file.write_all_at(&ns.to_le_bytes(), index * 8).unwrap();
            }
        }
    }
}
