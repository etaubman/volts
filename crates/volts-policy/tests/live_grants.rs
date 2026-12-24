use volts_policy::{
    live::token_fingerprint, Action, Denial, LiveAuth, PrincipalSpec, Revocation, Role,
};

fn identity(role: Role) -> PrincipalSpec {
    PrincipalSpec {
        id: "desk".into(),
        tenant: "north".into(),
        roles: vec![role],
        topics: vec!["orders.*".into()],
        tokens: vec![],
        token_sha256: vec![token_fingerprint("test-token").to_uppercase()],
    }
}

#[test]
fn elevated_roles_still_require_a_matching_topic_grant() {
    for (role, allowed, forbidden) in [
        (Role::Admin, Action::Admin, None),
        (Role::Operator, Action::Write, Some(Action::Admin)),
        (Role::Writer, Action::Write, Some(Action::Read)),
        (Role::QueueConsumer, Action::QueueAck, Some(Action::Write)),
    ] {
        let auth = LiveAuth::from_principals(vec![identity(role)]).unwrap();
        let cred = auth.authenticate(Some("test-token")).unwrap();
        auth.authorize(&cred, allowed, "orders.open").unwrap();
        assert_eq!(
            auth.authorize(&cred, allowed, "orders2.open"),
            Err(Denial::TopicNotEntitled("orders2.open".into()))
        );
        if let Some(action) = forbidden {
            assert_eq!(
                auth.authorize(&cred, action, "orders.open"),
                Err(Denial::RoleMissing(action))
            );
        }
    }
}

#[test]
fn a_rejected_file_or_revocation_never_partially_updates_live_grants() {
    let mut auth = LiveAuth::from_principals(vec![identity(Role::Reader)]).unwrap();
    let original = auth.describe();
    let duplicate = identity(Role::Admin);
    assert!(auth
        .sync_principals(vec![duplicate.clone(), duplicate])
        .is_err());
    let mut missing_id = identity(Role::Writer);
    missing_id.id.clear();
    assert!(auth.sync_principals(vec![missing_id]).is_err());
    for change in [
        Revocation::Token {
            token: None,
            token_sha256: None,
        },
        Revocation::Token {
            token: Some("not-listed".into()),
            token_sha256: None,
        },
        Revocation::Role {
            principal: "absent".into(),
            role: Role::Reader,
        },
        Revocation::Topic {
            principal: "absent".into(),
            topic: "orders.*".into(),
        },
        Revocation::Principal {
            principal: "absent".into(),
        },
    ] {
        assert!(auth.revoke(&change).is_err(), "accepted {change:?}");
        assert_eq!(auth.describe(), original);
    }
    let cred = auth.authenticate(Some("test-token")).unwrap();
    assert_eq!(
        auth.authorize(&cred, Action::Admin, "orders.open"),
        Err(Denial::RoleMissing(Action::Admin))
    );
}

#[test]
fn file_reload_preserves_administrative_revocations_for_existing_and_new_sessions() {
    let spec = identity(Role::Reader);
    for (change, expected) in [
        (
            Revocation::Principal {
                principal: spec.id.clone(),
            },
            Denial::PrincipalRevoked,
        ),
        (
            Revocation::Token {
                token: None,
                token_sha256: Some(spec.token_sha256[0].clone()),
            },
            Denial::TokenRevoked,
        ),
    ] {
        let mut auth = LiveAuth::from_principals(vec![spec.clone()]).unwrap();
        let before = auth.authenticate(Some("test-token")).unwrap();
        auth.revoke(&change).unwrap();
        auth.sync_principals(vec![spec.clone()]).unwrap();
        assert_eq!(auth.check(&before), Err(expected.clone()), "{change:?}");
        assert_eq!(auth.authenticate(Some("test-token")), Err(expected));
    }
}
