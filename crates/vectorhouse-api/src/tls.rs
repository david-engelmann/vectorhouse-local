//! Native TLS and optional mTLS server configuration, self-signed certificate generation,
//! and graceful HTTPS serving via `tokio-rustls` + `hyper-util`.

use std::fs::{self, File};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HttpConnBuilder;
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use crate::error::ApiError;

/// TLS / mTLS listener configuration block (`[tls]` in `vectorhouse.toml`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TlsConfig {
    /// Enable HTTPS termination on the daemon listener.
    #[serde(default)]
    pub enabled: bool,
    /// PEM certificate chain file path.
    #[serde(default)]
    pub cert_path: Option<PathBuf>,
    /// PEM private key file path.
    #[serde(default)]
    pub key_path: Option<PathBuf>,
    /// Optional CA bundle path enabling mutual TLS (client certificate verification).
    #[serde(default)]
    pub client_ca_path: Option<PathBuf>,
    /// Automatically generate a self-signed localhost certificate if `cert_path` / `key_path` are unset.
    #[serde(default)]
    pub auto_generate_self_signed: bool,
}

/// Generates a self-signed localhost certificate and private key PEM pair using `rcgen`.
pub fn generate_self_signed_pem(cert_out: &Path, key_out: &Path) -> Result<(), ApiError> {
    let san = vec!["localhost".to_string(), "127.0.0.1".to_string()];
    let certified = rcgen::generate_simple_self_signed(san)
        .map_err(|e| ApiError::Internal(format!("failed generating self-signed cert: {e}")))?;

    if let Some(parent) = cert_out.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ApiError::Internal(format!("failed creating cert dir: {e}")))?;
    }
    if let Some(parent) = key_out.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ApiError::Internal(format!("failed creating key dir: {e}")))?;
    }
    fs::write(cert_out, certified.cert.pem())
        .map_err(|e| ApiError::Internal(format!("failed writing cert PEM: {e}")))?;
    fs::write(key_out, certified.key_pair.serialize_pem())
        .map_err(|e| ApiError::Internal(format!("failed writing key PEM: {e}")))?;
    Ok(())
}

/// Builds a [`TlsAcceptor`] supporting standard TLS or mutual TLS when `client_ca_path` is set.
pub fn build_tls_acceptor(cfg: &TlsConfig, data_dir: &Path) -> Result<TlsAcceptor, ApiError> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let (cert_path, key_path) = match (&cfg.cert_path, &cfg.key_path) {
        (Some(c), Some(k)) => (c.clone(), k.clone()),
        _ if cfg.auto_generate_self_signed => {
            let c = data_dir.join("certs").join("server.crt");
            let k = data_dir.join("certs").join("server.key");
            if !c.exists() || !k.exists() {
                generate_self_signed_pem(&c, &k)?;
            }
            (c, k)
        }
        _ => {
            return Err(ApiError::InvalidParameter(
                "tls.enabled=true requires cert_path & key_path or auto_generate_self_signed=true"
                    .into(),
            ));
        }
    };

    let certs = load_certs(&cert_path)?;
    let key = load_private_key(&key_path)?;

    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| ApiError::InvalidParameter(format!("invalid TLS protocol config: {e}")))?;
    let config = if let Some(ca_path) = &cfg.client_ca_path {
        let ca_certs = load_certs(ca_path)?;
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots
                .add(cert)
                .map_err(|e| ApiError::InvalidParameter(format!("invalid client CA cert: {e}")))?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| {
                ApiError::InvalidParameter(format!("failed building mTLS client verifier: {e}"))
            })?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| ApiError::InvalidParameter(format!("invalid TLS cert/key pair: {e}")))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| ApiError::InvalidParameter(format!("invalid TLS cert/key pair: {e}")))?
    };

    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Serves an Axum [`Router`] over TLS/mTLS (HTTP/1.1 + HTTP/2 auto-negotiation) with graceful shutdown.
pub async fn serve_with_tls(
    listener: TcpListener,
    router: Router,
    acceptor: TlsAcceptor,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ApiError> {
    tokio::pin!(shutdown);
    let http_builder = HttpConnBuilder::new(TokioExecutor::new());

    loop {
        tokio::select! {
            () = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                let (tcp_stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(error = %e, "TLS TCP accept error");
                        continue;
                    }
                };
                let acceptor = acceptor.clone();
                let router = router.clone();
                let builder = http_builder.clone();
                tokio::spawn(async move {
                    let tls_stream = match acceptor.accept(tcp_stream).await {
                        Ok(s) => s,
                        Err(e) => {
                            tracing::debug!(peer = %peer, error = %e, "TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(tls_stream);
                    let service = TowerToHyperService::new(router);
                    if let Err(e) = builder.serve_connection(io, service).await {
                        tracing::debug!(peer = %peer, error = %e, "TLS HTTP connection ended");
                    }
                });
            }
        }
    }
    Ok(())
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, ApiError> {
    let _ = File::open(path).map_err(|e| {
        ApiError::InvalidParameter(format!("failed opening cert `{}`: {e}", path.display()))
    })?;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(path)
        .map_err(|e| {
            ApiError::InvalidParameter(format!("failed reading cert `{}`: {e}", path.display()))
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| {
            ApiError::InvalidParameter(format!("failed parsing cert `{}`: {e}", path.display()))
        })?;
    if certs.is_empty() {
        return Err(ApiError::InvalidParameter(format!(
            "no PEM certificates found in `{}`",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, ApiError> {
    let _ = File::open(path).map_err(|e| {
        ApiError::InvalidParameter(format!("failed opening key `{}`: {e}", path.display()))
    })?;
    PrivateKeyDer::from_pem_file(path).map_err(|e| {
        ApiError::InvalidParameter(format!("failed parsing key `{}`: {e}", path.display()))
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn generates_and_loads_self_signed_tls_and_mtls_acceptor() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = TlsConfig {
            enabled: true,
            auto_generate_self_signed: true,
            ..TlsConfig::default()
        };
        assert!(build_tls_acceptor(&cfg, dir.path()).is_ok());

        let cert_path = dir.path().join("certs").join("server.crt");
        let key_path = dir.path().join("certs").join("server.key");
        let mtls_cfg = TlsConfig {
            enabled: true,
            cert_path: Some(cert_path.clone()),
            key_path: Some(key_path),
            client_ca_path: Some(cert_path),
            auto_generate_self_signed: false,
        };
        assert!(build_tls_acceptor(&mtls_cfg, dir.path()).is_ok());
    }
}
