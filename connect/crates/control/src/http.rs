use crate::{validate_route, Action, Command, ControlError, ControlPlane, ReadyState, Role};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
    Request, Response,
};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};
use tokio_rustls::TlsAcceptor;

type Plane = Arc<Mutex<ControlPlane>>;
type Reply = Response<Full<Bytes>>;

pub async fn serve(listener: TcpListener, plane: Plane) -> std::io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(std::io::Error::other("loopback required"));
    }
    let limit = Arc::new(Semaphore::new(64));
    loop {
        let permit = limit.clone().acquire_owned().await.unwrap();
        let (stream, _) = listener.accept().await?;
        let plane = plane.clone();
        let tls = plane
            .lock()
            .map_err(|_| std::io::Error::other("unavailable"))?
            .tls
            .as_ref()
            .map(|t| TlsAcceptor::from(t.config.clone()));
        tokio::spawn(async move {
            let _permit = permit;
            let service = service_fn(move |req| handle(req, plane.clone()));
            let _ = timeout(Duration::from_secs(10), async move {
                let mut builder = http1::Builder::new();
                builder.keep_alive(false).max_buf_size(16384);
                if let Some(tls) = tls {
                    if let Ok(stream) = tls.accept(stream).await {
                        let _ = builder
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    }
                } else {
                    let _ = builder
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                }
            })
            .await;
        });
    }
}
fn reply(status: u16, body: impl Into<Bytes>) -> Reply {
    Response::builder()
        .status(status)
        .header("cache-control", "no-store")
        .header("content-type", "text/plain; charset=utf-8")
        .body(Full::new(body.into()))
        .unwrap()
}
fn json(data: impl serde::Serialize) -> Reply {
    let mut response = reply(200, serde_json::to_vec(&data).unwrap());
    response
        .headers_mut()
        .insert("content-type", "application/json".parse().unwrap());
    response
}

async fn handle(req: Request<Incoming>, plane: Plane) -> Result<Reply, Infallible> {
    let (parts, body) = req.into_parts();
    let Ok(body) = Limited::new(body, 16384).collect().await else {
        return Ok(reply(413, "invalid or oversized request"));
    };
    let bytes = body.to_bytes();
    let Ok(body) = std::str::from_utf8(&bytes) else {
        return Ok(reply(400, "invalid encoding"));
    };
    let Ok(mut plane) = plane.lock() else {
        return Ok(reply(503, "unavailable"));
    };
    Ok(dispatch(&parts, body, &mut plane))
}
fn dispatch(parts: &hyper::http::request::Parts, body: &str, plane: &mut ControlPlane) -> Reply {
    let Some(path) = parts.uri.path().strip_prefix("/connect/v1/") else {
        return reply(404, "missing");
    };
    if parts.uri.query().is_some() {
        return reply(400, "unexpected query");
    }
    let method = parts.method.as_str();
    match (method, path) {
        ("GET", "livez") => return reply(200, plane.livez()),
        ("GET", "readyz") => {
            let state = plane.readyz();
            return reply(
                if state == ReadyState::Ready { 200 } else { 503 },
                format!("{state:?}"),
            );
        }
        _ => {}
    }
    let single = |key: &'static str| {
        let mut values = parts.headers.get_all(key).iter();
        let value = values.next()?.to_str().ok()?;
        values.next().is_none().then_some(value)
    };
    let Some((principal, role)) = single("authorization")
        .and_then(|s| s.strip_prefix("Bearer "))
        .and_then(|s| plane.identities.lookup(s))
    else {
        return reply(401, "unauthenticated");
    };
    if path == "metrics" && method == "GET" {
        return reply(200, plane.metrics());
    }
    if role == Role::Monitor {
        return reply(403, "denied");
    }
    let segments: Vec<_> = path.split('/').collect();
    match (method, segments.as_slice()) {
        ("GET", ["routes"]) => {
            let rows: Vec<_> = plane
                .routes()
                .map(|route| {
                    serde_json::json!({
                    "route_id":route.route_id,
                    "state":route.state,
                    "revision":route.revision,
                    "event_identity":route.event_identity
                    })
                })
                .collect();
            json(serde_json::json!({"revision":plane.revision(),"routes":rows}))
        }
        ("GET", ["routes", id, "preview"]) => match plane.preview(id) {
            Ok(p) => reply(200, p),
            Err(_) => reply(404, "missing"),
        },
        ("GET", ["audit"]) if matches!(role, Role::Investigator | Role::RecoveryAdmin) => {
            json(plane.audit().iter().rev().take(100).collect::<Vec<_>>())
        }
        ("GET", ["commands", id]) => match plane.command(id) {
            Some(result)
                if plane
                    .audit()
                    .iter()
                    .any(|a| a.command_id == *id && a.principal == principal) =>
            {
                json(result)
            }
            _ => reply(404, "missing"),
        },
        ("POST", ["validate"])
            if matches!(role, Role::Editor | Role::Operator | Role::RecoveryAdmin) =>
        {
            match validate_route(body) {
                Ok(s) => reply(200, s),
                Err(_) => reply(422, "invalid route"),
            }
        }
        ("POST", ["routes", _, "commands"]) | ("POST", ["commands"]) => {
            let Some(expected_revision) = single("if-match").and_then(|s| s.parse().ok()) else {
                return reply(412, "revision required");
            };
            let Ok(cmd) = serde_json::from_str::<CommandBody>(body) else {
                return reply(400, "malformed");
            };
            if single("authorization")
                .and_then(|s| s.strip_prefix("Bearer "))
                .is_some_and(|token| cmd.id.contains(token))
            {
                return reply(400, "invalid id");
            }
            let action = match (segments.as_slice(), cmd.op.as_str(), cmd.secret) {
                (["routes", id, "commands"], "pause", None) => Action::Pause {
                    route_id: id.to_string(),
                },
                (["routes", id, "commands"], "resume", None) => Action::Resume {
                    route_id: id.to_string(),
                },
                (["routes", id, "commands"], "rotate-secret", Some(secret)) => {
                    Action::RotateSecret {
                        route_id: id.to_string(),
                        secret,
                    }
                }
                (["commands"], "reload-tls", Some(cert_ref)) => Action::ReloadTls { cert_ref },
                _ => return reply(400, "invalid operation"),
            };
            match plane.apply(Command {
                id: cmd.id,
                principal,
                role,
                expected_revision,
                action,
                reason: cmd.reason.unwrap_or_default(),
            }) {
                Ok(r) => json(r),
                Err(
                    ControlError::Unauthorized
                    | ControlError::MutationsOff
                    | ControlError::RouteDenied,
                ) => reply(403, "denied"),
                Err(ControlError::StaleRevision) => reply(412, "stale"),
                Err(ControlError::CommandConflict) => reply(409, "conflict"),
                Err(_) => reply(400, "command rejected"),
            }
        }
        _ => reply(404, "missing"),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommandBody {
    id: String,
    op: String,
    secret: Option<String>,
    reason: Option<String>,
}
