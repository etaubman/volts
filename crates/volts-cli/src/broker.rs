//! Minimal HTTP client for broker admin routes used by the CLI.

use anyhow::{Context, Result};
use serde_json::Value;

const CONNECT_TIMEOUT_SECS: u64 = 2;
const READ_TIMEOUT_SECS: u64 = 10;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdminClient {
    base: String,
    token: Option<String>,
}

impl AdminClient {
    pub fn new(admin_url: String) -> Result<Self> {
        let base = normalize_base(&admin_url)?;
        Ok(Self { base, token: None })
    }

    pub fn with_token(mut self, token: Option<String>) -> Self {
        self.token = token.filter(|t| !t.is_empty());
        self
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    pub fn topics(&self) -> Result<Value> {
        self.get_json("/admin/v1/topics")
    }

    pub fn sql(&self, sql: &str, explain: bool) -> Result<Value> {
        let body = serde_json::json!({ "sql": sql, "explain": explain });
        self.post_json("/admin/v1/sql", &body)
    }

    fn get_json(&self, path: &str) -> Result<Value> {
        let url = format!("{}{path}", self.base);
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .timeout_read(std::time::Duration::from_secs(READ_TIMEOUT_SECS))
            .build();
        let mut req = agent.get(&url);
        if let Some(token) = &self.token {
            req = req.set("Authorization", &format!("Bearer {token}"));
        }
        let response = req
            .call()
            .with_context(|| format!("broker admin GET {url} failed"))?;
        let status = response.status();
        let text = response
            .into_string()
            .context("broker admin response body")?;
        if !(200..300).contains(&status) {
            anyhow::bail!("broker admin GET {url} returned HTTP {status}: {text}");
        }
        serde_json::from_str(&text).with_context(|| format!("broker admin JSON from {url}"))
    }

    fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{path}", self.base);
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .timeout_read(std::time::Duration::from_secs(READ_TIMEOUT_SECS))
            .build();
        let mut req = agent.post(&url).set("Content-Type", "application/json");
        if let Some(token) = &self.token {
            req = req.set("Authorization", &format!("Bearer {token}"));
        }
        let response = req
            .send_json(body)
            .with_context(|| format!("broker admin POST {url} failed"))?;
        let status = response.status();
        let text = response
            .into_string()
            .context("broker admin response body")?;
        if !(200..300).contains(&status) {
            anyhow::bail!("broker admin POST {url} returned HTTP {status}: {text}");
        }
        serde_json::from_str(&text).with_context(|| format!("broker admin JSON from {url}"))
    }
}

fn normalize_base(admin_url: &str) -> Result<String> {
    let trimmed = admin_url.trim();
    if trimmed.is_empty() {
        anyhow::bail!("admin URL must not be empty");
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    Ok(with_scheme.trim_end_matches('/').to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    struct MockAdmin {
        addr: std::net::SocketAddr,
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl MockAdmin {
        fn spawn(topics_json: &'static str, sql_json: &'static str) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_flag = stop.clone();
            let handle = thread::spawn(move || {
                while !stop_flag.load(Ordering::Relaxed) {
                    if let Ok((mut stream, _)) = listener.accept() {
                        serve_once(&mut stream, topics_json, sql_json);
                    } else {
                        thread::sleep(Duration::from_millis(5));
                    }
                }
            });
            Self {
                addr,
                stop,
                handle: Some(handle),
            }
        }

        fn url(&self) -> String {
            format!("http://{}", self.addr)
        }
    }

    impl Drop for MockAdmin {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn serve_once(stream: &mut TcpStream, topics_json: &str, sql_json: &str) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf = [0u8; 4096];
        let n = stream.read(&mut buf).unwrap_or(0);
        if n == 0 {
            return;
        }
        let req = String::from_utf8_lossy(&buf[..n]);
        let first = req.lines().next().unwrap_or("");
        let (status, body) = if first.contains("GET /admin/v1/topics") {
            (200, topics_json)
        } else if first.contains("POST /admin/v1/sql") {
            (200, sql_json)
        } else {
            (404, r#"{"error":"not found"}"#)
        };
        let response = format!(
            "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
    }

    #[test]
    fn mock_admin_topics_and_sql() {
        let mock = MockAdmin::spawn(
            r#"{"topics":["orders","fills"],"default":"orders"}"#,
            r#"{"mode":"execute","rows":[],"rowCount":0}"#,
        );
        let client = AdminClient::new(mock.url()).unwrap();
        let topics = client.topics().unwrap();
        assert_eq!(topics["topics"], serde_json::json!(["orders", "fills"]));
        let sql = client.sql("SELECT 1", false).unwrap();
        assert_eq!(sql["mode"], "execute");
    }

    #[test]
    fn unreachable_admin_fails_without_fallback() {
        let client = AdminClient::new("http://127.0.0.1:1".into()).unwrap();
        let err = client.topics().unwrap_err().to_string();
        assert!(
            err.contains("failed") || err.contains("refused") || err.contains("Connection"),
            "{err}"
        );
    }
}
