//! Client listener: plain TCP or TLS (rustls with ring), with a bounded TLS handshake and
//! request-header read, and certificate reload that only affects new connections.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::Router;
use hyper_util::rt::{TokioIo, TokioTimer};
use parking_lot::{Mutex, RwLock};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Certificate chain and private key, both PEM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

/// Concurrent TLS/plain handshakes and HTTP upgrades allowed (R06).
pub const MAX_CONCURRENT_HANDSHAKES: usize = 512;

#[derive(Debug, Clone)]
pub struct TransportAdmission {
    permits: Arc<tokio::sync::Semaphore>,
}

impl Default for TransportAdmission {
    fn default() -> Self {
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_HANDSHAKES)),
        }
    }
}

#[derive(Debug, Default)]
pub struct TransportCounters {
    pub accepted: AtomicU64,
    pub tls_handshake_failures: AtomicU64,
    pub handshake_timeouts: AtomicU64,
    pub handshake_admission_denied: AtomicU64,
    pub accept_transient_errors: AtomicU64,
    pub accept_resource_errors: AtomicU64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TransportCounterSnapshot {
    pub accepted: u64,
    pub tls_handshake_failures: u64,
    pub handshake_timeouts: u64,
    pub handshake_admission_denied: u64,
    pub accept_transient_errors: u64,
    pub accept_resource_errors: u64,
}

impl TransportCounters {
    pub fn snapshot(&self) -> TransportCounterSnapshot {
        TransportCounterSnapshot {
            accepted: self.accepted.load(Ordering::Relaxed),
            tls_handshake_failures: self.tls_handshake_failures.load(Ordering::Relaxed),
            handshake_timeouts: self.handshake_timeouts.load(Ordering::Relaxed),
            handshake_admission_denied: self.handshake_admission_denied.load(Ordering::Relaxed),
            accept_transient_errors: self.accept_transient_errors.load(Ordering::Relaxed),
            accept_resource_errors: self.accept_resource_errors.load(Ordering::Relaxed),
        }
    }
}

struct Loaded {
    config: Arc<ServerConfig>,
    cert_sha256: String,
    modification_times: (Option<SystemTime>, Option<SystemTime>),
}

/// The live TLS server configuration. A reload builds a new configuration from the files
/// and swaps it in only if it is valid; established sessions keep the one they were
/// accepted with.
pub struct TlsReloader {
    files: TlsFiles,
    current: RwLock<Loaded>,
    reloads: AtomicU64,
    failures: AtomicU64,
    last_error: Mutex<Option<String>>,
    attempted: Mutex<(Option<SystemTime>, Option<SystemTime>)>,
}

impl TlsReloader {
    pub fn load(files: TlsFiles) -> Result<Self, String> {
        let loaded = build(&files)?;
        Ok(Self {
            attempted: Mutex::new(loaded.modification_times),
            files,
            current: RwLock::new(loaded),
            reloads: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            last_error: Mutex::new(None),
        })
    }

    pub fn acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.current.read().config.clone())
    }

    /// Reload the files; on failure the current certificate stays in service.
    pub fn reload(&self) -> Result<Value, String> {
        match build(&self.files) {
            Ok(loaded) => {
                let previous = std::mem::replace(&mut *self.current.write(), loaded);
                self.reloads.fetch_add(1, Ordering::Relaxed);
                *self.last_error.lock() = None;
                let status = self.status();
                tracing::info!(
                    cert_sha256 = %status["certSha256"],
                    previous = %previous.cert_sha256,
                    "tls certificate reloaded"
                );
                Ok(status)
            }
            Err(e) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(error = %e, "tls reload failed; keeping the current certificate");
                *self.last_error.lock() = Some(e.clone());
                Err(e)
            }
        }
    }

    /// Reload when either file's modification time changed since the last attempt.
    pub fn reload_if_changed(&self) -> Option<Result<Value, String>> {
        let now = modification_times(&self.files);
        {
            let mut attempted = self.attempted.lock();
            if *attempted == now {
                return None;
            }
            *attempted = now;
        }
        Some(self.reload())
    }

    pub fn status(&self) -> Value {
        let cur = self.current.read();
        json!({
            "enabled": true,
            "certPath": self.files.cert_path.display().to_string(),
            "certSha256": cur.cert_sha256,
            "reloads": self.reloads.load(Ordering::Relaxed),
            "reloadFailures": self.failures.load(Ordering::Relaxed),
            "lastError": *self.last_error.lock(),
        })
    }
}

fn modification_times(files: &TlsFiles) -> (Option<SystemTime>, Option<SystemTime>) {
    let m = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
    (m(&files.cert_path), m(&files.key_path))
}

/// Errors name the file and what was wrong, never its contents.
fn build(files: &TlsFiles) -> Result<Loaded, String> {
    let modification_times = modification_times(files);
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&files.cert_path)
        .map_err(|_| format!("{}: unreadable certificate file", files.cert_path.display()))?
        .collect::<Result<_, _>>()
        .map_err(|_| format!("{}: invalid PEM certificate", files.cert_path.display()))?;
    if certs.is_empty() {
        return Err(format!(
            "{}: no certificate found",
            files.cert_path.display()
        ));
    }
    let key = PrivateKeyDer::from_pem_file(&files.key_path)
        .map_err(|_| format!("{}: no usable private key", files.key_path.display()))?;
    // ring, not aws-lc-rs: aws-lc-sys needs CMake and NASM on the Windows runners.
    #[allow(deprecated)]
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("tls protocol versions: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs.clone(), key)
        .map_err(|e| {
            format!(
                "{} / {}: certificate and key rejected ({e})",
                files.cert_path.display(),
                files.key_path.display()
            )
        })?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Loaded {
        config: Arc::new(config),
        cert_sha256: hex::encode(Sha256::digest(certs[0].as_ref())),
        modification_times,
    })
}

#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    pub handshake: Duration,
    pub header_read: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            handshake: DEFAULT_HANDSHAKE_TIMEOUT,
            header_read: DEFAULT_HEADER_READ_TIMEOUT,
        }
    }
}

/// Accept connections until `shutdown` completes. Each connection serves HTTP/1.1 with
/// upgrades (the WebSocket handshake) behind an optional TLS handshake.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    tls: Option<Arc<TlsReloader>>,
    timeouts: Timeouts,
    counters: Arc<TransportCounters>,
    admission: Arc<TransportAdmission>,
    shutdown: impl std::future::Future<Output = ()>,
) -> std::io::Result<()> {
    tokio::pin!(shutdown);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = &mut shutdown => return Ok(()),
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(e) => {
                match e.kind() {
                    ErrorKind::WouldBlock | ErrorKind::Interrupted => {
                        counters
                            .accept_transient_errors
                            .fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    ErrorKind::OutOfMemory | ErrorKind::PermissionDenied => {
                        counters
                            .accept_resource_errors
                            .fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    _ => {
                        counters
                            .accept_transient_errors
                            .fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
                continue;
            }
        };
        let Ok(permit) = admission.permits.clone().try_acquire_owned() else {
            counters
                .handshake_admission_denied
                .fetch_add(1, Ordering::Relaxed);
            drop(stream);
            continue;
        };
        let _ = stream.set_nodelay(true);
        counters.accepted.fetch_add(1, Ordering::Relaxed);
        let app = app.clone();
        let acceptor = tls.as_ref().map(|t| t.acceptor());
        let counters = counters.clone();
        tokio::spawn(async move {
            let _permit = permit;
            match acceptor {
                None => serve_connection(stream, app, timeouts.header_read).await,
                Some(acceptor) => {
                    // Held here so a stalled handshake's socket closes only after it is
                    // counted; peers that see the close can rely on the counters.
                    let accept = acceptor.accept(stream);
                    tokio::pin!(accept);
                    match tokio::time::timeout(timeouts.handshake, &mut accept).await {
                        Ok(Ok(tls)) => serve_connection(tls, app, timeouts.header_read).await,
                        Ok(Err(_)) => {
                            counters
                                .tls_handshake_failures
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            counters.handshake_timeouts.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        });
    }
}

async fn serve_connection<I>(io: I, app: Router, header_read: Duration)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = hyper_util::service::TowerToHyperService::new(app);
    let _ = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read)
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades()
        .await;
}
