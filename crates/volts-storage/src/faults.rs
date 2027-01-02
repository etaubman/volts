//! One-shot, thread-local plans. A child process can terminate without unwinding.
use std::{
    cell::Cell,
    io::{self, Write},
    time::Duration,
};

#[derive(Clone, Copy, Debug)]
pub enum Action {
    Full,
    Io,
    Tear(usize),
    Delay(Duration),
    Exit,
}

thread_local! {
    static PLAN: Cell<Option<(&'static str,Action)>> = const { Cell::new(None) };
}

pub fn arm(site: &'static str, action: Action) {
    assert!(PLAN.replace(Some((site, action))).is_none());
}

pub fn consumed() {
    assert!(PLAN.take().is_none(), "fault site was not reached");
}

pub fn take(site: &str) -> Option<Action> {
    let (target, action) = PLAN.get()?;
    if site != target {
        return None;
    }
    PLAN.set(None);
    Some(action)
}

fn apply(action: Option<Action>) -> io::Result<()> {
    match action {
        Some(Action::Full) => return Err(io::ErrorKind::StorageFull.into()),
        Some(Action::Io) => {
            return Err(io::Error::from_raw_os_error(if cfg!(windows) {
                1117
            } else {
                5
            }))
        }
        Some(Action::Delay(d)) => std::thread::sleep(d),
        Some(Action::Exit) => std::process::exit(91),
        Some(Action::Tear(_)) => panic!("tear requires a write site"),
        None => {}
    }
    Ok(())
}

pub fn hit(site: &str) -> io::Result<()> {
    apply(take(site))
}

pub fn write(site: &str, out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    if let Some(action) = take(site) {
        inject_write(action, out, bytes)?;
    }
    out.write_all(bytes)
}

pub fn inject_write(action: Action, out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    if let Action::Tear(n) = action {
        assert!(n < bytes.len());
        out.write_all(&bytes[..n])?;
        out.flush()?;
        return apply(Some(Action::Io));
    }
    apply(Some(action))
}

#[test]
fn one_shot_write_faults_and_delay() {
    let mut bytes = Vec::new();
    arm("write", Action::Full);
    hit("other").unwrap();
    assert_eq!(
        write("write", &mut bytes, b"abc").unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    consumed();
    arm("write", Action::Tear(2));
    assert!(write("write", &mut bytes, b"abc").is_err());
    consumed();
    assert_eq!(bytes, b"ab");
    let delay = Duration::from_millis(5);
    arm("sync", Action::Delay(delay));
    let start = std::time::Instant::now();
    hit("sync").unwrap();
    consumed();
    assert!(start.elapsed() >= delay);
}

#[test]
fn named_exit() {
    if std::env::var_os("VOLTS_W0_EXIT_CHILD").is_some() {
        arm("before_append", Action::Exit);
        crate::failpoint::check(crate::failpoint::FailPoint::BeforeAppend).unwrap();
        panic!("missed exit");
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "faults::named_exit"])
        .env("VOLTS_W0_EXIT_CHILD", "1")
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(91));
}
