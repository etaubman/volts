use connect_worker::{serve, Task};
use std::{os::unix::fs::MetadataExt, path::Path};
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("lab directory required")?;
    let dir = Path::new(&dir);
    let mut task = Task::open(&dir.join("task.sqlite"), "lab-worker", "orders.v1", true)?;
    for i in 1..=16 {
        task.enqueue(&format!("id-{i}"), format!("order-{i}").as_bytes())?;
    }
    if task.prefix()? == 16 && !task.checkpoint_pending()? {
        println!("all 16 confirmed");
        return Ok(());
    }
    let sock = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "task.sock".into());
    if !sock.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.') {
        return Err("invalid socket name".into());
    }
    serve(&dir.join(sock), dir.metadata()?.uid(), task).await
}
