//! Optional sans-IO TLS and mTLS adapters backed by `rustls` + `ring`.
//!
//! These adapters never touch sockets directly. Callers feed received
//! ciphertext via [`TlsServerAdapter::feed_ciphertext`] /
//! [`TlsClientAdapter::feed_ciphertext`], advance the TLS state machine with
//! `process_packets`, read decrypted bytes via `drain_plaintext`, queue
//! outbound bytes via `write_plaintext`, and flush encrypted records via
//! `drain_ciphertext`.

use std::fmt;
use std::io::{self, Cursor, Read, Write};
use std::sync::{Arc, OnceLock};

use rustls::crypto::ring;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, ClientConnection, ConnectionCommon, RootCertStore, ServerConfig, ServerConnection, SideData};

/// Default maximum buffered ciphertext allowed between `process_packets()` calls.
pub const DEFAULT_MAX_CIPHERTEXT_BYTES: usize = 64 * 1024;

/// Maximum single TLS record size (16 KiB plaintext + framing/AEAD overhead).
pub const MAX_TLS_RECORD_BYTES: usize = 16 * 1024 + 2048;

/// Maximum allowed PEM input size for certificate parsing.
pub const MAX_PEM_BYTES: usize = 256 * 1024;

/// Maximum allowed number of certificates in a single PEM bundle.
pub const MAX_PEM_CERTS: usize = 64;

/// Snapshot of the TLS connection I/O state from the last `process_packets()` call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TlsIoState {
    pub plaintext_bytes_to_read: usize,
    pub tls_bytes_to_write: usize,
    pub peer_has_closed: bool,
}

/// Errors returned by TLS configuration and sans-IO adapter operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsError {
    /// Underlying `rustls` protocol or handshake error.
    Protocol(String),
    /// Invalid certificate DER/PEM input.
    InvalidCertificate(String),
    /// Invalid private key DER/PEM input.
    InvalidPrivateKey(String),
    /// Invalid TLS server or client configuration.
    Config(String),
    /// Inbound ciphertext exceeds the configured buffer limit.
    CiphertextTooLarge { len: usize, max: usize },
    /// Peer closed the transport without a TLS `close_notify` alert.
    UnexpectedEof,
    /// Underlying in-memory I/O error.
    Io(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TlsError::Protocol(msg) => write!(f, "tls protocol error: {msg}"),
            TlsError::InvalidCertificate(msg) => write!(f, "invalid tls certificate: {msg}"),
            TlsError::InvalidPrivateKey(msg) => write!(f, "invalid tls private key: {msg}"),
            TlsError::Config(msg) => write!(f, "tls config error: {msg}"),
            TlsError::CiphertextTooLarge { len, max } => {
                write!(f, "tls ciphertext length {len} exceeds max {max}")
            }
            TlsError::UnexpectedEof => write!(f, "unexpected eof without tls close_notify"),
            TlsError::Io(msg) => write!(f, "tls io error: {msg}"),
        }
    }
}

impl std::error::Error for TlsError {}

impl From<rustls::Error> for TlsError {
    fn from(err: rustls::Error) -> Self {
        TlsError::Protocol(err.to_string())
    }
}

/// Zero-copy bounded `Write` adapter used by `drain_ciphertext`.
struct LimitedVecWriter<'a> {
    out: &'a mut Vec<u8>,
    remaining: usize,
}

impl Write for LimitedVecWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let take = buf.len().min(self.remaining);
        self.out.extend_from_slice(&buf[..take]);
        self.remaining -= take;
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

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

/// Tracks TLS record framing so incomplete record bytes remain accounted for
/// across `feed_ciphertext` and `process_packets` cycles.
#[derive(Default)]
struct CiphertextTracker {
    /// Total unconsumed ciphertext bytes (pending complete records + incomplete tail).
    buffered_ciphertext: usize,
    /// Bytes accumulated in the current incomplete TLS record.
    incomplete_bytes: usize,
    /// Partial 5-byte TLS record header.
    header_buf: [u8; 5],
    /// Number of valid bytes in `header_buf` (`0..=5`).
    header_len: usize,
    /// Remaining payload bytes expected for the current TLS record.
    record_remaining: usize,
}

impl CiphertextTracker {
    fn observe(&mut self, data: &[u8]) {
        let mut pos = 0usize;
        while pos < data.len() {
            if self.header_len < 5 {
                let take = (5 - self.header_len).min(data.len() - pos);
                self.header_buf[self.header_len..self.header_len + take]
                    .copy_from_slice(&data[pos..pos + take]);
                self.header_len += take;
                self.incomplete_bytes = self.incomplete_bytes.saturating_add(take);
                pos += take;
                if self.header_len == 5 {
                    let payload_len =
                        u16::from_be_bytes([self.header_buf[3], self.header_buf[4]]) as usize;
                    if payload_len == 0 {
                        self.header_len = 0;
                        self.record_remaining = 0;
                        self.incomplete_bytes = 0;
                    } else {
                        self.record_remaining = payload_len;
                    }
                }
            } else {
                let take = self.record_remaining.min(data.len() - pos);
                self.record_remaining -= take;
                self.incomplete_bytes = self.incomplete_bytes.saturating_add(take);
                pos += take;
                if self.record_remaining == 0 {
                    self.header_len = 0;
                    self.incomplete_bytes = 0;
                }
            }
        }
    }

    fn on_process_packets(&mut self, peer_has_closed: bool) {
        if !peer_has_closed {
            self.buffered_ciphertext = self.incomplete_bytes;
        }
    }
}

fn feed_ciphertext_inner<S: SideData>(
    conn: &mut ConnectionCommon<S>,
    data: &[u8],
    tracker: &mut CiphertextTracker,
    max_ciphertext_bytes: usize,
) -> Result<usize, TlsError> {
    let next = tracker
        .buffered_ciphertext
        .checked_add(data.len())
        .ok_or(TlsError::CiphertextTooLarge {
            len: usize::MAX,
            max: max_ciphertext_bytes,
        })?;
    if next > max_ciphertext_bytes {
        return Err(TlsError::CiphertextTooLarge {
            len: next,
            max: max_ciphertext_bytes,
        });
    }
    let n = conn
        .read_tls(&mut Cursor::new(data))
        .map_err(|e| TlsError::Io(e.to_string()))?;
    tracker.buffered_ciphertext += n;
    tracker.observe(&data[..n]);
    Ok(n)
}

fn process_packets_inner<S: SideData>(
    conn: &mut ConnectionCommon<S>,
    tracker: &mut CiphertextTracker,
    last_io_state: &mut TlsIoState,
) -> Result<(), TlsError> {
    let state = conn.process_new_packets()?;
    let peer_has_closed = last_io_state.peer_has_closed || state.peer_has_closed();
    tracker.on_process_packets(peer_has_closed);
    *last_io_state = TlsIoState {
        plaintext_bytes_to_read: state.plaintext_bytes_to_read(),
        tls_bytes_to_write: state.tls_bytes_to_write(),
        peer_has_closed,
    };
    Ok(())
}

fn drain_plaintext_inner<S: SideData>(
    conn: &mut ConnectionCommon<S>,
    out: &mut Vec<u8>,
    max_bytes: usize,
    last_io_state: &mut TlsIoState,
) -> Result<usize, TlsError> {
    if max_bytes == 0 {
        return Ok(0);
    }
    let mut reader = conn.reader();
    let mut total = 0usize;
    let mut scratch = [0u8; 4096];
    while total < max_bytes {
        let want = (max_bytes - total).min(scratch.len());
        match reader.read(&mut scratch[..want]) {
            Ok(0) => {
                last_io_state.peer_has_closed = true;
                break;
            }
            Ok(n) => {
                out.extend_from_slice(&scratch[..n]);
                total += n;
                last_io_state.plaintext_bytes_to_read =
                    last_io_state.plaintext_bytes_to_read.saturating_sub(n);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(TlsError::UnexpectedEof);
            }
            Err(e) => return Err(TlsError::Io(e.to_string())),
        }
    }
    Ok(total)
}

fn write_plaintext_inner<S: SideData>(
    conn: &mut ConnectionCommon<S>,
    data: &[u8],
) -> Result<usize, TlsError> {
    conn.writer()
        .write(data)
        .map_err(|e| TlsError::Io(e.to_string()))
}

fn drain_ciphertext_inner<S: SideData>(
    conn: &mut ConnectionCommon<S>,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<usize, TlsError> {
    if max_bytes == 0 {
        return Ok(0);
    }
    let mut total = 0usize;
    while conn.wants_write() && total < max_bytes {
        let mut writer = LimitedVecWriter {
            out,
            remaining: max_bytes - total,
        };
        let n = conn
            .write_tls(&mut writer)
            .map_err(|e| TlsError::Io(e.to_string()))?;
        if n == 0 {
            break;
        }
        total += n;
    }
    Ok(total)
}

/// Sans-IO TLS server connection adapter.
pub struct TlsServerAdapter {
    conn: ServerConnection,
    tracker: CiphertextTracker,
    max_ciphertext_bytes: usize,
    last_io_state: TlsIoState,
}

impl TlsServerAdapter {
    /// Create a new server adapter with [`DEFAULT_MAX_CIPHERTEXT_BYTES`].
    pub fn new(config: Arc<ServerConfig>) -> Result<Self, TlsError> {
        Self::with_max_ciphertext(config, DEFAULT_MAX_CIPHERTEXT_BYTES)
    }

    /// Create a new server adapter with an explicit max buffered ciphertext cap.
    pub fn with_max_ciphertext(
        config: Arc<ServerConfig>,
        max_ciphertext_bytes: usize,
    ) -> Result<Self, TlsError> {
        let conn = ServerConnection::new(config)?;
        Ok(Self {
            conn,
            tracker: CiphertextTracker::default(),
            max_ciphertext_bytes,
            last_io_state: TlsIoState::default(),
        })
    }

    /// Feed received TLS ciphertext into the connection, enforcing the buffer cap.
    pub fn feed_ciphertext(&mut self, data: &[u8]) -> Result<usize, TlsError> {
        feed_ciphertext_inner(
            &mut self.conn,
            data,
            &mut self.tracker,
            self.max_ciphertext_bytes,
        )
    }

    /// Advance the TLS handshake / decrypt newly received TLS records.
    pub fn process_packets(&mut self) -> Result<(), TlsError> {
        process_packets_inner(&mut self.conn, &mut self.tracker, &mut self.last_io_state)
    }

    /// Drain up to `max_bytes` of decrypted plaintext into `out`.
    pub fn drain_plaintext(&mut self, out: &mut Vec<u8>, max_bytes: usize) -> Result<usize, TlsError> {
        drain_plaintext_inner(&mut self.conn, out, max_bytes, &mut self.last_io_state)
    }

    /// Queue application plaintext to be encrypted into outbound TLS records.
    pub fn write_plaintext(&mut self, data: &[u8]) -> Result<usize, TlsError> {
        write_plaintext_inner(&mut self.conn, data)
    }

    /// Drain up to `max_bytes` of outbound TLS ciphertext into `out`.
    pub fn drain_ciphertext(&mut self, out: &mut Vec<u8>, max_bytes: usize) -> Result<usize, TlsError> {
        drain_ciphertext_inner(&mut self.conn, out, max_bytes)
    }

    pub fn last_io_state(&self) -> TlsIoState {
        self.last_io_state
    }

    pub fn peer_has_closed(&self) -> bool {
        self.last_io_state.peer_has_closed
    }

    pub fn is_handshaking(&self) -> bool {
        self.conn.is_handshaking()
    }

    pub fn wants_read(&self) -> bool {
        self.conn.wants_read()
    }

    pub fn wants_write(&self) -> bool {
        self.conn.wants_write()
    }

    pub fn peer_certificates(&self) -> Option<&[CertificateDer<'static>]> {
        self.conn.peer_certificates()
    }

    pub fn send_close_notify(&mut self) {
        self.conn.send_close_notify();
    }
}

/// Sans-IO TLS client connection adapter.
pub struct TlsClientAdapter {
    conn: ClientConnection,
    tracker: CiphertextTracker,
    max_ciphertext_bytes: usize,
    last_io_state: TlsIoState,
}

impl TlsClientAdapter {
    /// Create a new client adapter with [`DEFAULT_MAX_CIPHERTEXT_BYTES`].
    pub fn new(config: Arc<ClientConfig>, server_name: ServerName<'static>) -> Result<Self, TlsError> {
        Self::with_max_ciphertext(config, server_name, DEFAULT_MAX_CIPHERTEXT_BYTES)
    }

    /// Create a new client adapter with an explicit max buffered ciphertext cap.
    pub fn with_max_ciphertext(
        config: Arc<ClientConfig>,
        server_name: ServerName<'static>,
        max_ciphertext_bytes: usize,
    ) -> Result<Self, TlsError> {
        let conn = ClientConnection::new(config, server_name)?;
        Ok(Self {
            conn,
            tracker: CiphertextTracker::default(),
            max_ciphertext_bytes,
            last_io_state: TlsIoState::default(),
        })
    }

    /// Feed received TLS ciphertext into the connection, enforcing the buffer cap.
    pub fn feed_ciphertext(&mut self, data: &[u8]) -> Result<usize, TlsError> {
        feed_ciphertext_inner(
            &mut self.conn,
            data,
            &mut self.tracker,
            self.max_ciphertext_bytes,
        )
    }

    /// Advance the TLS handshake / decrypt newly received TLS records.
    pub fn process_packets(&mut self) -> Result<(), TlsError> {
        process_packets_inner(&mut self.conn, &mut self.tracker, &mut self.last_io_state)
    }

    /// Drain up to `max_bytes` of decrypted plaintext into `out`.
    pub fn drain_plaintext(&mut self, out: &mut Vec<u8>, max_bytes: usize) -> Result<usize, TlsError> {
        drain_plaintext_inner(&mut self.conn, out, max_bytes, &mut self.last_io_state)
    }

    /// Queue application plaintext to be encrypted into outbound TLS records.
    pub fn write_plaintext(&mut self, data: &[u8]) -> Result<usize, TlsError> {
        write_plaintext_inner(&mut self.conn, data)
    }

    /// Drain up to `max_bytes` of outbound TLS ciphertext into `out`.
    pub fn drain_ciphertext(&mut self, out: &mut Vec<u8>, max_bytes: usize) -> Result<usize, TlsError> {
        drain_ciphertext_inner(&mut self.conn, out, max_bytes)
    }

    pub fn last_io_state(&self) -> TlsIoState {
        self.last_io_state
    }

    pub fn peer_has_closed(&self) -> bool {
        self.last_io_state.peer_has_closed
    }

    pub fn is_handshaking(&self) -> bool {
        self.conn.is_handshaking()
    }

    pub fn wants_read(&self) -> bool {
        self.conn.wants_read()
    }

    pub fn wants_write(&self) -> bool {
        self.conn.wants_write()
    }

    pub fn peer_certificates(&self) -> Option<&[CertificateDer<'static>]> {
        self.conn.peer_certificates()
    }

    pub fn send_close_notify(&mut self) {
        self.conn.send_close_notify();
    }
}
