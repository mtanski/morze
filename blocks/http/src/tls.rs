//! TLS and mTLS configuration builders backed by `rustls` + `ring`.
//!
//! Produces `Arc<rustls::ServerConfig>` and `Arc<rustls::ClientConfig>` values
//! consumed by `HttpServer`, `MetricsServer`, and TLS clients.

use std::fmt;
use std::sync::{Arc, OnceLock};

use rustls::crypto::ring;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

/// Maximum allowed PEM input size for certificate parsing.
pub const MAX_PEM_BYTES: usize = 256 * 1024;

/// Maximum allowed number of certificates in a single PEM bundle.
pub const MAX_PEM_CERTS: usize = 64;

/// Errors returned by TLS configuration builders and PEM parsers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsError {
    /// Invalid certificate DER/PEM input.
    InvalidCertificate(String),
    /// Invalid private key DER/PEM input.
    InvalidPrivateKey(String),
    /// Invalid TLS server or client configuration.
    Config(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TlsError::InvalidCertificate(msg) => write!(f, "invalid tls certificate: {msg}"),
            TlsError::InvalidPrivateKey(msg) => write!(f, "invalid tls private key: {msg}"),
            TlsError::Config(msg) => write!(f, "tls config error: {msg}"),
        }
    }
}

impl std::error::Error for TlsError {}

#[allow(deprecated)] // rustls marks ring::default_provider deprecated (no PQ support).
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
    Arc::clone(PROVIDER.get_or_init(|| Arc::new(ring::default_provider())))
}

/// Parse one or more PEM-encoded certificates into owned DER certificates.
pub fn certs_from_pem(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    if pem.len() > MAX_PEM_BYTES {
        return Err(TlsError::InvalidCertificate(format!(
            "pem input length {} exceeds max {MAX_PEM_BYTES}",
            pem.len()
        )));
    }
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        if certs.len() >= MAX_PEM_CERTS {
            return Err(TlsError::InvalidCertificate(format!(
                "pem certificate count exceeds max {MAX_PEM_CERTS}"
            )));
        }
        let cert = item.map_err(|e| TlsError::InvalidCertificate(e.to_string()))?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(TlsError::InvalidCertificate("no certificates found in pem".into()));
    }
    Ok(certs)
}

/// Parse a PEM-encoded private key (PKCS#8, PKCS#1 RSA, or SEC1 EC).
pub fn private_key_from_pem(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsError> {
    if pem.len() > MAX_PEM_BYTES {
        return Err(TlsError::InvalidPrivateKey(format!(
            "pem input length {} exceeds max {MAX_PEM_BYTES}",
            pem.len()
        )));
    }
    PrivateKeyDer::from_pem_slice(pem).map_err(|e| TlsError::InvalidPrivateKey(e.to_string()))
}

/// Build a `RootCertStore` from DER-encoded CA certificates.
pub fn root_store_from_der(ca_certs: &[CertificateDer<'_>]) -> Result<RootCertStore, TlsError> {
    if ca_certs.is_empty() {
        return Err(TlsError::InvalidCertificate("root CA list is empty".into()));
    }
    let mut store = RootCertStore::empty();
    for cert in ca_certs {
        store
            .add(cert.clone().into_owned())
            .map_err(|e| TlsError::InvalidCertificate(e.to_string()))?;
    }
    Ok(store)
}

/// Build a `RootCertStore` from PEM-encoded CA certificates.
pub fn root_store_from_pem(ca_pem: &[u8]) -> Result<RootCertStore, TlsError> {
    let certs = certs_from_pem(ca_pem)?;
    root_store_from_der(&certs)
}

/// Build a `rustls::ServerConfig` using the `ring` crypto provider.
///
/// When `client_ca_certs` is `Some`, mutual TLS (mTLS) is enabled and clients
/// must present a valid certificate chain signed by one of the provided CAs.
pub fn build_server_config_der(
    cert_chain: Vec<CertificateDer<'static>>,
    private_key: PrivateKeyDer<'static>,
    client_ca_certs: Option<&[CertificateDer<'_>]>,
) -> Result<Arc<ServerConfig>, TlsError> {
    if cert_chain.is_empty() {
        return Err(TlsError::InvalidCertificate("server cert chain is empty".into()));
    }
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| TlsError::Config(e.to_string()))?;

    let config = match client_ca_certs {
        Some(cas) => {
            let roots = Arc::new(root_store_from_der(cas)?);
            let verifier = WebPkiClientVerifier::builder(roots)
                .build()
                .map_err(|e| TlsError::Config(e.to_string()))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(cert_chain, private_key)
                .map_err(|e| TlsError::Config(e.to_string()))?
        }
        None => builder
            .with_no_client_auth()
            .with_single_cert(cert_chain, private_key)
            .map_err(|e| TlsError::Config(e.to_string()))?,
    };
    Ok(Arc::new(config))
}

/// Build a `rustls::ServerConfig` from PEM-encoded certificate chain, key, and
/// optional client CA certificates for mTLS.
pub fn build_server_config_pem(
    cert_chain_pem: &[u8],
    private_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<Arc<ServerConfig>, TlsError> {
    let certs = certs_from_pem(cert_chain_pem)?;
    let key = private_key_from_pem(private_key_pem)?;
    let cas = match client_ca_pem {
        Some(pem) => Some(certs_from_pem(pem)?),
        None => None,
    };
    build_server_config_der(certs, key, cas.as_deref())
}

/// Build a `rustls::ClientConfig` using the `ring` crypto provider.
///
/// When `client_auth` is `Some((cert_chain, private_key))`, mutual TLS (mTLS)
/// client authentication is configured.
pub fn build_client_config_der(
    server_ca_certs: &[CertificateDer<'_>],
    client_auth: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<Arc<ClientConfig>, TlsError> {
    let roots = root_store_from_der(server_ca_certs)?;
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| TlsError::Config(e.to_string()))?
        .with_root_certificates(roots);

    let config = match client_auth {
        Some((chain, key)) => {
            if chain.is_empty() {
                return Err(TlsError::InvalidCertificate("client cert chain is empty".into()));
            }
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| TlsError::Config(e.to_string()))?
        }
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

/// Build a `rustls::ServerConfig` from PEM files on disk (off-lane only).
///
/// Validates each file size against [`MAX_PEM_BYTES`] before reading.
pub fn build_server_config_pem_files(
    cert_path: &std::path::Path,
    key_path: &std::path::Path,
    client_ca_path: Option<&std::path::Path>,
) -> Result<Arc<ServerConfig>, TlsError> {
    reactor::assert_not_in_reactor_lane("build_server_config_pem_files");
    fn read_bounded_pem(path: &std::path::Path, is_key: bool) -> Result<Vec<u8>, TlsError> {
        let map_err = |msg: String| {
            if is_key {
                TlsError::InvalidPrivateKey(msg)
            } else {
                TlsError::InvalidCertificate(msg)
            }
        };
        let meta = std::fs::metadata(path)
            .map_err(|e| map_err(format!("stat {}: {e}", path.display())))?;
        if meta.len() > MAX_PEM_BYTES as u64 {
            return Err(map_err(format!(
                "{} length {} exceeds max {MAX_PEM_BYTES}",
                path.display(),
                meta.len()
            )));
        }
        std::fs::read(path).map_err(|e| map_err(format!("read {}: {e}", path.display())))
    }
    let cert_pem = read_bounded_pem(cert_path, false)?;
    let key_pem = read_bounded_pem(key_path, true)?;
    let ca_pem = match client_ca_path {
        Some(p) => Some(read_bounded_pem(p, false)?),
        None => None,
    };
    build_server_config_pem(&cert_pem, &key_pem, ca_pem.as_deref())
}

/// Build a `rustls::ClientConfig` from PEM-encoded CA certificates and optional
/// client certificate chain and private key for mTLS.
pub fn build_client_config_pem(
    server_ca_pem: &[u8],
    client_cert_pem: Option<&[u8]>,
    client_key_pem: Option<&[u8]>,
) -> Result<Arc<ClientConfig>, TlsError> {
    let cas = certs_from_pem(server_ca_pem)?;
    let client_auth = match (client_cert_pem, client_key_pem) {
        (Some(cert), Some(key)) => Some((certs_from_pem(cert)?, private_key_from_pem(key)?)),
        (None, None) => None,
        _ => {
            return Err(TlsError::Config(
                "client cert and client key must both be provided for mTLS".into(),
            ));
        }
    };
    build_client_config_der(&cas, client_auth)
}
