use volts_policy::{
    tls::{ClientAuthMode, TlsListenerConfig},
    RuntimeProfileConfig,
};

#[test]
fn hardened_listener_requires_tls_for_public_ingress_and_lists_each_problem() {
    let mut profile = RuntimeProfileConfig::prod_defaults();
    profile.bind_public = true;
    assert!(profile.validate().is_ok());
    profile.tls = None;
    assert!(profile
        .validate()
        .unwrap_err()
        .iter()
        .any(|e| e.contains("TLS listener")));
    profile.require_tls = false;
    profile.cors_origins.push("*".into());
    profile.allow_anonymous_ingress = true;
    let errors = profile.validate().unwrap_err();
    for reason in ["public bind", "wildcard", "anonymous"] {
        assert!(errors.iter().any(|e| e.contains(reason)), "{errors:?}");
    }
}

#[test]
fn listener_validation_checks_both_paths_and_rejects_obsolete_protocols() {
    let mut listener = TlsListenerConfig::placeholder();
    listener.client_auth = ClientAuthMode::Required;
    for version in ["TLS1_2", "TLS1_3"] {
        listener.min_protocol = version.into();
        assert!(listener.validate().is_ok());
    }
    for (cert, key) in [("", "server.key"), ("server.crt", "")] {
        let missing = TlsListenerConfig {
            cert_pem_path: cert.into(),
            key_pem_path: key.into(),
            ..listener.clone()
        };
        assert!(missing.validate().unwrap_err().contains("paths"));
    }
    listener.min_protocol = "TLS1_1".into();
    let reason = listener.validate().unwrap_err();
    assert!(reason.contains("protocol"));
    // Explicit TLS configuration must also be checked on the development profile.
    for mut profile in [
        RuntimeProfileConfig::dev_defaults(),
        RuntimeProfileConfig::prod_defaults(),
    ] {
        profile.tls = Some(listener.clone());
        assert!(profile.validate().unwrap_err().contains(&reason));
    }
}
