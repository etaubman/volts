use std::collections::BTreeSet;

use connect_control::{
    Action, Command, ControlConfig, ControlError, ControlPlane, ReadyState, Role,
};

fn plane_with_mutations() -> ControlPlane {
    let config = ControlConfig {
        mutations_enabled: true,
        allow_routes: BTreeSet::from(["orders".into()]),
        checkpoint_root: std::env::temp_dir().join(format!("connect-f07-{}", std::process::id())),
        ..ControlConfig::default()
    };
    let mut plane = ControlPlane::new(config).unwrap();
    plane.register_route("orders", "origin-1");
    plane
        .add_principal(
            "ops".into(),
            Role::Operator,
            "local-f07-test-only-operator-00000000",
        )
        .unwrap();
    plane.put_secret("kafka-a", "CANARY-SECRET-VALUE");
    plane.put_secret("kafka-b", "CANARY-SECRET-ROTATED");
    plane
}

fn command(id: &str, role: Role, revision: u64, action: Action) -> Command {
    Command {
        id: id.into(),
        principal: "ops".into(),
        role,
        expected_revision: revision,
        action,
        reason: "test".into(),
    }
}

#[test]
fn mutations_are_off_by_default() {
    let mut plane = ControlPlane::new(ControlConfig::default()).unwrap();
    plane.register_route("orders", "origin-1");
    let err = plane
        .apply(command(
            "c1",
            Role::Operator,
            1,
            Action::Pause {
                route_id: "orders".into(),
            },
        ))
        .unwrap_err();
    assert_eq!(err, ControlError::MutationsOff);
    assert!(plane.audit().is_empty());
    assert_eq!(plane.route("orders").unwrap().state, ReadyState::Ready);
}

#[test]
fn unauthorized_and_stale_commands_do_nothing() {
    let mut plane = plane_with_mutations();
    let revision = 1;
    assert_eq!(
        plane
            .apply(command(
                "viewer-pause",
                Role::Viewer,
                revision,
                Action::Pause {
                    route_id: "orders".into(),
                },
            ))
            .unwrap_err(),
        ControlError::Unauthorized
    );
    assert_eq!(
        plane
            .apply(command(
                "stale-pause",
                Role::Operator,
                99,
                Action::Pause {
                    route_id: "orders".into(),
                },
            ))
            .unwrap_err(),
        ControlError::StaleRevision
    );
    assert!(plane.audit().is_empty());
    assert_eq!(plane.route("orders").unwrap().revision, 1);
}

#[test]
fn accepted_mutation_writes_one_audit_record_and_ready_states() {
    let mut plane = plane_with_mutations();
    assert_eq!(plane.readyz(), ReadyState::Ready);
    let result = plane
        .apply(command(
            "pause-1",
            Role::Operator,
            1,
            Action::Pause {
                route_id: "orders".into(),
            },
        ))
        .unwrap();
    assert_eq!(result.status, "completed");
    assert_eq!(plane.audit().len(), 1);
    assert_eq!(plane.audit()[0].command_id, "pause-1");
    assert_eq!(plane.readyz(), ReadyState::Paused);
    let replay = plane
        .apply(command(
            "pause-1",
            Role::Operator,
            1,
            Action::Pause {
                route_id: "orders".into(),
            },
        ))
        .unwrap();
    assert_eq!(replay, result);
    assert_eq!(plane.audit().len(), 1);
    plane
        .apply(command(
            "resume-1",
            Role::Operator,
            2,
            Action::Resume {
                route_id: "orders".into(),
            },
        ))
        .unwrap();
    assert_eq!(plane.readyz(), ReadyState::Ready);
}

#[test]
fn rotation_preserves_event_identity_and_hides_canaries() {
    let mut plane = plane_with_mutations();
    let before = plane.route("orders").unwrap().event_identity.clone();
    plane
        .apply(command(
            "rotate-1",
            Role::RecoveryAdmin,
            1,
            Action::RotateSecret {
                route_id: "orders".into(),
                secret: "secret://kafka-b".into(),
            },
        ))
        .unwrap();
    assert_eq!(plane.route("orders").unwrap().event_identity, before);
    assert_eq!(
        plane.route("orders").unwrap().secret_name.as_deref(),
        Some("kafka-b")
    );
    assert!(!plane.scan_for_canary("CANARY-SECRET-VALUE"));
    assert!(!plane.scan_for_canary("CANARY-SECRET-ROTATED"));
    assert!(plane.preview("orders").unwrap().contains("preview=no-data"));
    assert_eq!(
        plane
            .apply(command(
                "inline",
                Role::RecoveryAdmin,
                2,
                Action::RotateSecret {
                    route_id: "orders".into(),
                    secret: "CANARY-SECRET-VALUE".into(),
                },
            ))
            .unwrap_err(),
        ControlError::InlineSecret
    );
}

#[test]
fn readiness_distinguishes_recovering_blocked_and_paused() {
    let mut plane = plane_with_mutations();
    plane.mark_recovering("orders").unwrap();
    assert_eq!(plane.readyz(), ReadyState::Recovering);
    plane.mark_blocked("orders").unwrap();
    assert_eq!(plane.readyz(), ReadyState::Blocked);
    plane
        .apply(command(
            "pause-ready",
            Role::Operator,
            1,
            Action::Pause {
                route_id: "orders".into(),
            },
        ))
        .unwrap();
    assert_eq!(plane.readyz(), ReadyState::Paused);
}

#[test]
fn non_loopback_bind_is_rejected() {
    let config = ControlConfig {
        bind: "0.0.0.0:9070".into(),
        ..ControlConfig::default()
    };
    match ControlPlane::new(config) {
        Err(ControlError::BindDenied) => {}
        Err(err) => panic!("expected bind denial, got {err}"),
        Ok(_) => panic!("expected bind denial"),
    }
}

#[tokio::test]
async fn loopback_admin_serves_livez_and_closed_port_fails() {
    use std::sync::{Arc, Mutex};

    use connect_control::serve;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let plane = Arc::new(Mutex::new(plane_with_mutations()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(listener, plane));
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /connect/v1/livez HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut body = String::new();
    stream.read_to_string(&mut body).await.unwrap();
    assert!(body.contains("200 OK"));
    assert!(body.contains("ok"));

    let mut command = TcpStream::connect(addr).await.unwrap();
    let payload = r#"{"id":"http-pause","op":"pause","reason":"http"}"#;
    let request = format!(
        "POST /connect/v1/routes/orders/commands HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer local-f07-test-only-operator-00000000\r\nIf-Match: 1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    );
    command.write_all(request.as_bytes()).await.unwrap();
    let mut command_body = String::new();
    command.read_to_string(&mut command_body).await.unwrap();
    assert!(command_body.contains("200 OK"));
    assert!(command_body.contains("http-pause"));

    let mut replay = TcpStream::connect(addr).await.unwrap();
    replay.write_all(request.as_bytes()).await.unwrap();
    let mut replay_body = String::new();
    replay.read_to_string(&mut replay_body).await.unwrap();
    assert!(replay_body.contains("200 OK"));

    let closed = TcpStream::connect("127.0.0.1:1").await;
    assert!(closed.is_err());
}

#[test]
fn worker_classes_get_separate_checkpoint_directories() {
    let plane = plane_with_mutations();
    plane.write_isolation_dirs().unwrap();
    assert_ne!(plane.isolation_dir("native"), plane.isolation_dir("jvm"));
    assert!(plane.isolation_dir("native").ends_with("native"));
}

#[test]
fn journal_recovers_a_lost_response_without_reapplying() {
    let dir = std::env::temp_dir().join(format!("f07-replay-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("journal");
    let mut plane = plane_with_mutations();
    plane.open_journal(&path).unwrap();
    let mut pause = command(
        "pause",
        Role::Operator,
        1,
        Action::Pause {
            route_id: "orders".into(),
        },
    );
    pause.reason = "CANARY-SECRET-VALUE".into();
    let original = plane.apply(pause.clone()).unwrap();
    drop(plane);
    let mut plane = plane_with_mutations();
    plane.open_journal(&path).unwrap();
    assert_eq!(plane.apply(pause.clone()).unwrap(), original);
    assert_eq!(plane.audit().len(), 1);
    assert_eq!(plane.route("orders").unwrap().revision, 2);
    assert_eq!(plane.readyz(), ReadyState::Paused);
    pause.action = Action::Resume {
        route_id: "orders".into(),
    };
    assert_eq!(plane.apply(pause), Err(ControlError::CommandConflict));
    assert_eq!(plane.audit().len(), 1);
    assert!(!plane.scan_for_canary("CANARY-SECRET-VALUE"));
    drop(plane);
    assert!(!String::from_utf8_lossy(&std::fs::read(path).unwrap()).contains("CANARY-SECRET-VALUE"));
}

async fn request<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    mut stream: S,
    token: &str,
    path: &str,
    revision: u64,
    payload: &str,
) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let head=format!("POST /connect/v1/{path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nIf-Match: {revision}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",payload.len());
    stream.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    stream.write_all(payload.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response
}

#[tokio::test]
async fn fragmented_requests_require_configured_principals() {
    use tokio::net::{TcpListener, TcpStream};
    let plane = std::sync::Arc::new(std::sync::Mutex::new(plane_with_mutations()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(connect_control::serve(listener, plane.clone()));
    for (token, revision, status) in [
        ("operator", 1, 401),
        ("local-f07-test-only-operator-00000000", 9, 412),
        ("local-f07-test-only-operator-00000000", 1, 200),
    ] {
        let response = request(
            TcpStream::connect(addr).await.unwrap(),
            token,
            "routes/orders/commands",
            revision,
            r#"{"id":"pause","op":"pause"}"#,
        )
        .await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{response}"
        );
    }
    let plane = plane.lock().unwrap();
    assert_eq!(plane.audit().len(), 1);
    assert_eq!(plane.audit()[0].principal, "ops");
}

#[tokio::test]
async fn tls_reload_switches_live_certificate_and_keeps_identity() {
    use std::sync::{Arc, Mutex};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::{
        rustls::{crypto::aws_lc_rs, ClientConfig, RootCertStore},
        TlsConnector,
    };
    let dir = std::env::temp_dir().join(format!("f07-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cert = dir.join("cert.pem");
    let key = dir.join("key.pem");
    let generate = || {
        let pair = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(&cert, pair.cert.pem()).unwrap();
        std::fs::write(&key, pair.key_pair.serialize_pem()).unwrap();
        pair.cert.der().clone()
    };
    let old = generate();
    let mut plane = plane_with_mutations();
    plane.configure_tls("admin", &cert, &key).unwrap();
    let token = "local-f07-test-only-recovery-00000000";
    plane
        .add_principal("recovery".into(), Role::RecoveryAdmin, token)
        .unwrap();
    let plane = Arc::new(Mutex::new(plane));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(connect_control::serve(listener, plane.clone()));
    let new = generate();
    let mut roots = RootCertStore::empty();
    roots.add(old.clone()).unwrap();
    roots.add(new.clone()).unwrap();
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(config));
    // Hold an authenticated route read open across both mutations. A
    // connection negotiated with the old certificate must still complete.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut pending = connector
        .connect(
            "localhost".try_into().unwrap(),
            TcpStream::connect(addr).await.unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pending.get_ref().1.peer_certificates().unwrap()[0], old);
    let query = format!(
        "GET /connect/v1/routes HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n"
    );
    pending.write_all(query.as_bytes()).await.unwrap();
    pending.flush().await.unwrap();
    for (revision, leaf, path, body) in [
        (
            1,
            old,
            "commands",
            r#"{"id":"tls","op":"reload-tls","secret":"secret://admin"}"#,
        ),
        (
            2,
            new,
            "routes/orders/commands",
            r#"{"id":"rotate","op":"rotate-secret","secret":"secret://kafka-b"}"#,
        ),
    ] {
        let stream = connector
            .connect(
                "localhost".try_into().unwrap(),
                TcpStream::connect(addr).await.unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stream.get_ref().1.peer_certificates().unwrap()[0], leaf);
        let response = request(stream, token, path, revision, body).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(!response.contains("CANARY"));
        let plane = plane.lock().unwrap();
        assert_eq!(plane.route("orders").unwrap().event_identity, "origin-1");
        assert!(!plane.scan_for_canary("CANARY-SECRET-ROTATED"));
    }
    pending.write_all(b"\r\n").await.unwrap();
    let mut reply = String::new();
    pending.read_to_string(&mut reply).await.unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"));
    assert!(!reply.contains("CANARY"));
    assert!(!reply.contains(token));
    let routes: serde_json::Value =
        serde_json::from_str(reply.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(routes["revision"], 3);
    assert_eq!(routes["routes"][0]["event_identity"], "origin-1");
    assert_eq!(plane.lock().unwrap().audit().len(), 2);
}

#[tokio::test]
async fn admin_process_restart_and_redaction() {
    use std::process::{Command as Process, Stdio};
    use tokio::net::TcpStream;
    let dir = std::env::temp_dir().join(format!("f07-process-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let token = "local-operator-CANARY-000000000000000";
    let secret = "CANARY-CONNECT-DATA";
    std::fs::write(dir.join("token"), token).unwrap();
    std::fs::write(dir.join("data"), secret).unwrap();
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let config = serde_json::json!({
        "bind":addr.to_string(),"checkpoint_root":dir,"mutations_enabled":true,
        "routes":{"orders":"stable"},
        "principals":{"ops":{"role":"operator","token_file":dir.join("token")}},
        "secrets":{"lab":dir.join("data")}
    });
    let path = dir.join("config.json");
    std::fs::write(&path, config.to_string()).unwrap();
    let binary = env!("CARGO_BIN_EXE_connect-admin");
    let missing = Process::new(binary)
        .arg("validate")
        .arg(dir.join(secret))
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&missing.stderr).contains("CANARY"));
    let mut results = Vec::new();
    for _ in 0..2 {
        let mut child = Process::new(binary)
            .arg("serve")
            .arg(&path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stream = None;
        for _ in 0..100 {
            if let Ok(sock) = TcpStream::connect(addr).await {
                stream = Some(sock);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let response = request(
            stream.expect("startup"),
            token,
            "routes/orders/commands",
            1,
            r#"{"id":"retry","op":"pause","reason":"CANARY-CONNECT-DATA"}"#,
        )
        .await;
        child.kill().unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(!response.contains("CANARY"));
        assert!(!String::from_utf8_lossy(&output.stdout).contains("CANARY"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("CANARY"));
        results.push(response.split_once("\r\n\r\n").unwrap().1.to_owned());
    }
    assert_eq!(results[0], results[1]);
    let db = rusqlite::Connection::open(dir.join("admin.sqlite")).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM commands", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        1
    );
    let output = Process::new(binary)
        .arg("validate")
        .arg(dir.join("data"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("CANARY"));
}

#[test]
fn deny_unlisted_routes_and_invalid_worker_bounds() {
    let mut plane = plane_with_mutations();
    plane.register_route("other", "stable");
    assert_eq!(
        plane.apply(command(
            "deny",
            Role::Operator,
            1,
            Action::Pause {
                route_id: "other".into()
            }
        )),
        Err(ControlError::RouteDenied)
    );
    assert!(plane.audit().is_empty());
    let mut config = ControlConfig::default();
    config.worker_cpu.insert("jvm".into(), 0);
    assert!(ControlPlane::new(config).is_err());
}

#[test]
fn resume_cannot_bypass_recovery_or_reconciliation_after_restart() {
    for state in [ReadyState::Blocked, ReadyState::Recovering] {
        let path = std::env::temp_dir().join(format!("f07-{state:?}-{}.db", std::process::id()));
        let mut plane = plane_with_mutations();
        plane.open_journal(&path).unwrap();
        if state == ReadyState::Blocked {
            plane.mark_blocked("orders").unwrap();
        } else {
            plane.mark_recovering("orders").unwrap();
        }
        let resume = |revision| {
            command(
                "resume",
                Role::Operator,
                revision,
                Action::Resume {
                    route_id: "orders".into(),
                },
            )
        };
        assert!(plane.apply(resume(1)).is_err());
        assert_eq!(plane.readyz(), state);
        assert_eq!(plane.revision(), 1);
        assert!(plane.audit().is_empty());
        for rev in 1..=2 {
            plane
                .apply(command(
                    &format!("pause-{rev}"),
                    Role::Operator,
                    rev,
                    Action::Pause {
                        route_id: "orders".into(),
                    },
                ))
                .unwrap();
        }
        drop(plane);
        let mut plane = plane_with_mutations();
        plane.open_journal(&path).unwrap();
        assert_eq!(plane.readyz(), ReadyState::Paused);
        let result = plane.apply(resume(3)).unwrap();
        assert_eq!(plane.readyz(), state);
        drop(plane);
        let mut plane = plane_with_mutations();
        plane.open_journal(&path).unwrap();
        assert_eq!(plane.apply(resume(3)).unwrap(), result);
        assert_eq!(plane.readyz(), state);
        assert_eq!(plane.audit().len(), 3);
    }
}
