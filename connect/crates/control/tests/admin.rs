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
        "POST /connect/v1/routes/orders/commands HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer operator\r\nIf-Match: 1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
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
