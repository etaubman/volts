//! Operator-facing startup banner and listen-address validation (Wave 10 turnkey).

use std::net::SocketAddr;
use std::path::Path;

use tracing::info;

use crate::config::BrokerConfig;

/// Parse `host:port` with a field label suitable for CLI errors (no panics).
pub fn parse_listen_addr(field: &str, raw: &str) -> anyhow::Result<SocketAddr> {
    raw.parse().map_err(|e| {
        anyhow::anyhow!("invalid {field} {raw:?}: {e} (expected host:port, e.g. 127.0.0.1:9000)")
    })
}

/// Broader startup checks beyond runtime profile policy validation.
pub fn validate_startup(config: &BrokerConfig) -> Result<(), Vec<String>> {
    let mut errs = config.validate_profile().err().unwrap_or_default();

    if config.ws_bind.port() == 0 {
        errs.push("ws_bind port must not be 0".into());
    }
    if config.admin_bind.port() == 0 {
        errs.push("admin_bind port must not be 0".into());
    }
    if config.ws_bind == config.admin_bind {
        errs.push("ws_bind and admin_bind must use different addresses".into());
    }
    if let Err(why) = config.desk_performance.validate() {
        errs.push(why);
    }
    if let Some(ref dir) = config.data_dir {
        validate_data_dir(dir, &mut errs);
    }
    if let Some(ref auth) = config.auth_file {
        if !auth.exists() {
            errs.push(format!("auth file {} does not exist", auth.display()));
        }
    }
    if let Some(ref tls) = config.tls {
        for (label, path) in [
            ("tls certificate", &tls.cert_path),
            ("tls key", &tls.key_path),
        ] {
            if !path.exists() {
                errs.push(format!("{label} {} does not exist", path.display()));
            }
        }
    }

    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs)
    }
}

fn validate_data_dir(dir: &Path, errs: &mut Vec<String>) {
    if dir.is_file() {
        errs.push(format!(
            "data path {} is a file, not a directory",
            dir.display()
        ));
        return;
    }
    if !dir.exists() {
        if let Some(parent) = dir.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                errs.push(format!(
                    "data directory parent {} does not exist (cannot create {})",
                    parent.display(),
                    dir.display()
                ));
            }
        }
    }
}

pub fn log_startup_banner(config: &BrokerConfig, demo_mode: bool) {
    let mode = if demo_mode {
        "demo (cold-start showcase)"
    } else if config.native_read_only {
        "native read-only single-node"
    } else if config.native_data_dir.is_some() {
        "native journaled single-node"
    } else if config.codec_registry {
        "native volatile single-node"
    } else if config.data_dir.is_some() {
        "durable single-node"
    } else {
        "volatile single-node"
    };
    info!(
        target: "volts_broker::startup",
        ws = %config.ws_bind,
        admin = %config.admin_bind,
        generation = %config.generation,
        profile = ?config.runtime.profile,
        mode,
        codec_registry = config.codec_registry,
        native_layouts = config.codec_layouts.len(),
        protobuf = config.enable_protobuf,
        mixed = config.native_mixed,
        native_binds = config.codec_registry && !config.native_no_bind,
        demo_seed = config.demo.as_ref().map(|d| d.seed),
        "Volts broker starting — WebSocket /v1/ws, admin health at /healthz and /readyz"
    );
}

pub fn log_shutdown_complete() {
    info!(
        target: "volts_broker::lifecycle",
        "Volts broker shutdown complete (listeners drained, durable state flushed when configured)"
    );
}
