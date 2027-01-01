use std::sync::{Arc, Mutex};

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::plane::{validate_route, Action, Command, ControlError, ControlPlane, ReadyState, Role};

pub async fn serve(listener: TcpListener, plane: Arc<Mutex<ControlPlane>>) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let plane = Arc::clone(&plane);
        tokio::spawn(async move {
            let _ = handle(stream, plane).await;
        });
    }
}

async fn handle(mut stream: TcpStream, plane: Arc<Mutex<ControlPlane>>) -> std::io::Result<()> {
    let mut buf = vec![0u8; 16_384];
    let n = stream.read(&mut buf).await?;
    let request = String::from_utf8_lossy(&buf[..n]);
    let (status, body) = dispatch(&request, &plane);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    Ok(())
}

fn dispatch(request: &str, plane: &Arc<Mutex<ControlPlane>>) -> (&'static str, String) {
    let mut lines = request.split("\r\n");
    let start = lines.next().unwrap_or("");
    let mut parts = start.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/");
    let mut role = None;
    let mut if_match = None;
    for line in lines.by_ref() {
        if line.is_empty() {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("authorization: bearer ") {
            role = parse_role(value.trim());
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("if-match: ") {
            if_match = value.trim().parse().ok();
        }
    }
    let body = request.split("\r\n\r\n").nth(1).unwrap_or("");
    match (method, path) {
        ("GET", "/connect/v1/livez") => {
            let plane = plane.lock().expect("control plane");
            ("200 OK", plane.livez().to_string())
        }
        ("GET", "/connect/v1/readyz") => {
            let plane = plane.lock().expect("control plane");
            let ready = plane.readyz();
            let code = if ready == ReadyState::Ready {
                "200 OK"
            } else {
                "503 Service Unavailable"
            };
            (code, format!("{ready:?}"))
        }
        ("GET", "/connect/v1/metrics") => {
            let plane = plane.lock().expect("control plane");
            ("200 OK", plane.metrics())
        }
        ("GET", "/connect/v1/routes") => {
            if role.is_none() {
                return ("401 Unauthorized", "unauthenticated".into());
            }
            let plane = plane.lock().expect("control plane");
            let body = plane
                .routes()
                .map(|route| {
                    format!(
                        "{} {:?} {}",
                        route.route_id, route.state, route.event_identity
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            ("200 OK", body)
        }
        ("POST", "/connect/v1/validate") => {
            if !matches!(
                role,
                Some(Role::Editor | Role::Operator | Role::RecoveryAdmin)
            ) {
                return ("403 Forbidden", "unauthorized".into());
            }
            match validate_route(body) {
                Ok(signature) => ("200 OK", signature),
                Err(err) => ("422 Unprocessable Entity", err.to_string()),
            }
        }
        ("POST", path)
            if path.starts_with("/connect/v1/routes/") && path.ends_with("/commands") =>
        {
            let Some(role) = role else {
                return ("401 Unauthorized", "unauthenticated".into());
            };
            let route_id = path
                .trim_start_matches("/connect/v1/routes/")
                .trim_end_matches("/commands")
                .trim_end_matches('/');
            let parsed: Result<CommandBody, _> = serde_json::from_str(body);
            let Ok(parsed) = parsed else {
                return ("400 Bad Request", "malformed".into());
            };
            let Some(expected_revision) = if_match else {
                return ("412 Precondition Failed", "revision required".into());
            };
            let action = match parsed.op.as_str() {
                "pause" => Action::Pause {
                    route_id: route_id.to_string(),
                },
                "resume" => Action::Resume {
                    route_id: route_id.to_string(),
                },
                "rotate-secret" => Action::RotateSecret {
                    route_id: route_id.to_string(),
                    secret: parsed.secret.unwrap_or_default(),
                },
                _ => return ("400 Bad Request", "unknown command".into()),
            };
            let mut plane = plane.lock().expect("control plane");
            match plane.apply(Command {
                id: parsed.id,
                principal: format!("{role:?}"),
                role,
                expected_revision,
                action,
                reason: parsed.reason.unwrap_or_else(|| "http".into()),
            }) {
                Ok(result) => ("200 OK", serde_json::to_string(&result).unwrap_or_default()),
                Err(ControlError::MutationsOff | ControlError::Unauthorized) => {
                    ("403 Forbidden", "unauthorized".into())
                }
                Err(ControlError::StaleRevision) => ("412 Precondition Failed", "stale".into()),
                Err(ControlError::CommandConflict) => ("409 Conflict", "conflict".into()),
                Err(err) => ("400 Bad Request", err.to_string()),
            }
        }
        ("GET", path) if path.starts_with("/connect/v1/commands/") => {
            if role.is_none() {
                return ("401 Unauthorized", "unauthenticated".into());
            }
            let id = path.trim_start_matches("/connect/v1/commands/");
            let plane = plane.lock().expect("control plane");
            match plane.command(id) {
                Some(result) => ("200 OK", serde_json::to_string(result).unwrap_or_default()),
                None => ("404 Not Found", "missing".into()),
            }
        }
        _ => ("404 Not Found", "missing".into()),
    }
}

#[derive(Deserialize)]
struct CommandBody {
    id: String,
    op: String,
    secret: Option<String>,
    reason: Option<String>,
}

fn parse_role(value: &str) -> Option<Role> {
    match value {
        "viewer" => Some(Role::Viewer),
        "editor" => Some(Role::Editor),
        "operator" => Some(Role::Operator),
        "investigator" => Some(Role::Investigator),
        "recovery-admin" => Some(Role::RecoveryAdmin),
        "monitor" => Some(Role::Monitor),
        _ => None,
    }
}
