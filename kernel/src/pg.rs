//! Bounded asynchronous PostgreSQL connection pool with TLS (`rustls` + `NoTls`), automatic reconnect, and dirty-connection isolation.

use std::io::BufReader;
use std::sync::{Arc, Mutex as StdMutex};

use futures_util::future::BoxFuture;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore, SignatureScheme};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::{AsyncMessage, Client, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::types::{internal, Failure};

const DEFAULT_POOL_MAX: usize = 8;

fn pool_max() -> usize {
  std::env::var("EIGOS_KERNEL_PG_POOL_MAX")
    .ok()
    .and_then(|v| v.parse::<usize>().ok())
    .filter(|&v| v > 0)
    .unwrap_or(DEFAULT_POOL_MAX)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgSslMode {
  Disable,
  Prefer,
  Require,
  VerifyCa,
  VerifyFull,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTlsOptions {
  pub cleaned_dsn: String,
  pub mode: PgSslMode,
  pub root_cert_path: Option<String>,
}

fn decode_percent(input: &str) -> String {
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'%'
      && i + 2 < bytes.len()
      && let (Some(hi), Some(lo)) = ((bytes[i + 1] as char).to_digit(16), (bytes[i + 2] as char).to_digit(16))
    {
      out.push(((hi << 4) | lo) as u8);
      i += 3;
      continue;
    }
    out.push(bytes[i]);
    i += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

fn parse_mode_str(raw: &str) -> PgSslMode {
  match raw.trim().to_ascii_lowercase().as_str() {
    "disable" | "allow" => PgSslMode::Disable,
    "prefer" => PgSslMode::Prefer,
    "require" => PgSslMode::Require,
    "verify-ca" => PgSslMode::VerifyCa,
    "verify-full" => PgSslMode::VerifyFull,
    _ => PgSslMode::Disable,
  }
}

/// Extracts `sslmode` and `sslrootcert` from URI/keyword DSN or `PGSSLMODE`/`PGSSLROOTCERT`, and rewrites parameters
/// unsupported by `tokio_postgres::Config` (`sslrootcert`, `sslmode=verify-*`) into a clean DSN.
pub fn parse_pg_tls_options(database: &str) -> PgTlsOptions {
  let mut mode: Option<PgSslMode> = None;
  let mut root_cert: Option<String> = None;
  let cleaned_dsn = if database.starts_with("postgres://") || database.starts_with("postgresql://") {
    if let Some((base, query)) = database.split_once('?') {
      let mut kept: Vec<String> = Vec::new();
      for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
          "sslmode" => {
            let parsed = parse_mode_str(&decode_percent(v));
            mode = Some(parsed);
            match parsed {
              PgSslMode::Disable => kept.push("sslmode=disable".to_string()),
              PgSslMode::Prefer => kept.push("sslmode=prefer".to_string()),
              PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => {
                kept.push("sslmode=require".to_string());
              }
            }
          }
          "sslrootcert" => {
            let decoded = decode_percent(v);
            if !decoded.is_empty() {
              root_cert = Some(decoded);
            }
          }
          _ => kept.push(pair.to_string()),
        }
      }
      if kept.is_empty() {
        base.to_string()
      } else {
        format!("{base}?{}", kept.join("&"))
      }
    } else {
      database.to_string()
    }
  } else {
    let mut kept: Vec<String> = Vec::new();
    for token in database.split_whitespace() {
      if let Some(v) = token.strip_prefix("sslmode=") {
        let parsed = parse_mode_str(v.trim_matches('\''));
        mode = Some(parsed);
        let mapped = match parsed {
          PgSslMode::Disable => "sslmode=disable",
          PgSslMode::Prefer => "sslmode=prefer",
          PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => "sslmode=require",
        };
        kept.push(mapped.to_string());
      } else if let Some(v) = token.strip_prefix("sslrootcert=") {
        let cleaned = v.trim_matches('\'');
        if !cleaned.is_empty() {
          root_cert = Some(cleaned.to_string());
        }
      } else {
        kept.push(token.to_string());
      }
    }
    kept.join(" ")
  };

  let effective_mode = mode.unwrap_or_else(|| {
    std::env::var("PGSSLMODE")
      .ok()
      .filter(|v| !v.trim().is_empty())
      .map(|v| parse_mode_str(&v))
      .unwrap_or(PgSslMode::Disable)
  });
  let effective_root = root_cert.or_else(|| std::env::var("PGSSLROOTCERT").ok().filter(|v| !v.trim().is_empty()));
  PgTlsOptions { cleaned_dsn, mode: effective_mode, root_cert_path: effective_root }
}

/// Verifier for `sslmode=require` (without `verify-ca`/`verify-full`): encrypts transport without CA hostname check,
/// matching libpq's `sslmode=require` behavior on self-signed internal certificates.
#[derive(Debug)]
struct NoCertVerify(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for NoCertVerify {
  fn verify_server_cert(
    &self,
    _end_entity: &CertificateDer<'_>,
    _intermediates: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    _now: UnixTime,
  ) -> Result<ServerCertVerified, RustlsError> {
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, RustlsError> {
    rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, RustlsError> {
    rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.0.signature_verification_algorithms.supported_schemes()
  }
}

/// Verifier for `sslmode=verify-ca`: verifies the certificate chain against trusted roots without checking server SAN/hostname.
#[derive(Debug)]
struct CaOnlyVerifier(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for CaOnlyVerifier {
  fn verify_server_cert(
    &self,
    end_entity: &CertificateDer<'_>,
    intermediates: &[CertificateDer<'_>],
    server_name: &ServerName<'_>,
    ocsp_response: &[u8],
    now: UnixTime,
  ) -> Result<ServerCertVerified, RustlsError> {
    match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now) {
      Ok(ok) => Ok(ok),
      Err(RustlsError::InvalidCertificate(rustls::CertificateError::NotValidForName)) => {
        Ok(ServerCertVerified::assertion())
      }
      Err(RustlsError::InvalidCertificate(rustls::CertificateError::NotValidForNameContext { .. })) => {
        Ok(ServerCertVerified::assertion())
      }
      Err(other) => Err(other),
    }
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, RustlsError> {
    self.0.verify_tls12_signature(message, cert, dss)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> Result<HandshakeSignatureValid, RustlsError> {
    self.0.verify_tls13_signature(message, cert, dss)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.0.supported_verify_schemes()
  }
}

fn build_rustls_connector(mode: PgSslMode, root_cert_path: Option<&str>) -> Result<MakeRustlsConnect, String> {
  let provider = Arc::new(rustls::crypto::ring::default_provider());
  let builder = ClientConfig::builder_with_provider(provider.clone())
    .with_safe_default_protocol_versions()
    .map_err(|e| e.to_string())?;

  let config = if matches!(mode, PgSslMode::Prefer | PgSslMode::Require) && root_cert_path.is_none() {
    builder
      .dangerous()
      .with_custom_certificate_verifier(Arc::new(NoCertVerify(provider)))
      .with_no_client_auth()
  } else {
    let mut roots = RootCertStore::empty();
    if let Some(path) = root_cert_path {
      let pem = std::fs::read(path).map_err(|e| format!("failed to read sslrootcert {path}: {e}"))?;
      let mut reader = BufReader::new(pem.as_slice());
      for cert in rustls_pemfile::certs(&mut reader) {
        let cert = cert.map_err(|e| format!("invalid PEM certificate in {path}: {e}"))?;
        roots.add(cert).map_err(|e| format!("rejected root certificate in {path}: {e}"))?;
      }
    } else {
      roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    if mode == PgSslMode::VerifyCa {
      let inner = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .map_err(|e| e.to_string())?;
      builder.dangerous().with_custom_certificate_verifier(Arc::new(CaOnlyVerifier(inner))).with_no_client_auth()
    } else {
      builder.with_root_certificates(roots).with_no_client_auth()
    }
  };

  Ok(MakeRustlsConnect::new(config))
}

async fn connect_notls(dsn: &str) -> Result<Client, tokio_postgres::Error> {
  let (client, connection) = tokio_postgres::connect(dsn, NoTls).await?;
  tokio::spawn(async move { let _ = connection.await; });
  Ok(client)
}

async fn connect_tls(dsn: &str, connector: MakeRustlsConnect) -> Result<Client, tokio_postgres::Error> {
  let (client, connection) = tokio_postgres::connect(dsn, connector).await?;
  tokio::spawn(async move { let _ = connection.await; });
  Ok(client)
}

pub async fn connect_raw(database: &str) -> Result<Client, String> {
  let opts = parse_pg_tls_options(database);
  match opts.mode {
    PgSslMode::Disable => connect_notls(&opts.cleaned_dsn).await.map_err(|e| e.to_string()),
    PgSslMode::Prefer => {
      let connector = build_rustls_connector(opts.mode, opts.root_cert_path.as_deref())?;
      match connect_tls(&opts.cleaned_dsn, connector).await {
        Ok(client) => Ok(client),
        Err(_) => {
          let fallback_dsn = opts.cleaned_dsn.replace("sslmode=prefer", "sslmode=disable");
          connect_notls(&fallback_dsn).await.map_err(|e| e.to_string())
        }
      }
    }
    PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => {
      let connector = build_rustls_connector(opts.mode, opts.root_cert_path.as_deref())?;
      connect_tls(&opts.cleaned_dsn, connector).await.map_err(|e| e.to_string())
    }
  }
}

async fn connect_notls_listen(dsn: &str) -> Result<(Client, UnboundedReceiver<String>), tokio_postgres::Error> {
  let (client, mut connection) = tokio_postgres::connect(dsn, NoTls).await?;
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  tokio::spawn(async move {
    while let Some(Ok(msg)) = futures_util::future::poll_fn(|cx| connection.poll_message(cx)).await {
      if let AsyncMessage::Notification(n) = msg
        && tx.send(n.payload().to_string()).is_err()
      {
        break;
      }
    }
  });
  Ok((client, rx))
}

async fn connect_tls_listen(dsn: &str, connector: MakeRustlsConnect) -> Result<(Client, UnboundedReceiver<String>), tokio_postgres::Error> {
  let (client, mut connection) = tokio_postgres::connect(dsn, connector).await?;
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  tokio::spawn(async move {
    while let Some(Ok(msg)) = futures_util::future::poll_fn(|cx| connection.poll_message(cx)).await {
      if let AsyncMessage::Notification(n) = msg
        && tx.send(n.payload().to_string()).is_err()
      {
        break;
      }
    }
  });
  Ok((client, rx))
}

/// Connects a dedicated unpooled PostgreSQL listener client that forwards `NOTIFY` payloads onto an unbounded channel.
pub async fn connect_listener(database: &str) -> Result<(Client, UnboundedReceiver<String>), String> {
  let opts = parse_pg_tls_options(database);
  match opts.mode {
    PgSslMode::Disable => connect_notls_listen(&opts.cleaned_dsn).await.map_err(|e| e.to_string()),
    PgSslMode::Prefer => {
      let connector = build_rustls_connector(opts.mode, opts.root_cert_path.as_deref())?;
      match connect_tls_listen(&opts.cleaned_dsn, connector).await {
        Ok(pair) => Ok(pair),
        Err(_) => {
          let fallback_dsn = opts.cleaned_dsn.replace("sslmode=prefer", "sslmode=disable");
          connect_notls_listen(&fallback_dsn).await.map_err(|e| e.to_string())
        }
      }
    }
    PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => {
      let connector = build_rustls_connector(opts.mode, opts.root_cert_path.as_deref())?;
      connect_tls_listen(&opts.cleaned_dsn, connector).await.map_err(|e| e.to_string())
    }
  }
}

struct PoolInner {
  database: String,
  idle: Vec<Client>,
}

/// Lightweight bounded async pool of `tokio_postgres::Client` connections.
/// Connections are returned to the idle list ONLY when explicitly marked clean and still open,
/// so errors, timeouts, or cancelled transactions never return poisoned connections.
pub struct PgPool {
  max_conns: usize,
  permits: Arc<Semaphore>,
  inner: StdMutex<PoolInner>,
}

/// A checked-out PostgreSQL client. Returned to `PgPool` on drop only if `mark_clean()` was called
/// and the underlying connection is still open.
pub struct PooledClient {
  pool: Arc<PgPool>,
  database: String,
  client: Option<Client>,
  from_idle: bool,
  clean: bool,
  _permit: OwnedSemaphorePermit,
}

impl PooledClient {
  pub fn client_mut(&mut self) -> &mut Client {
    self.client.as_mut().expect("pooled client already taken")
  }

  /// Whether this connection was reused from the idle pool (eligible for one transparent reconnect retry).
  #[allow(clippy::wrong_self_convention)]
  pub fn from_idle(&self) -> bool { self.from_idle }

  /// Marks this connection healthy and outside any open transaction so `Drop` returns it to the pool.
  pub fn mark_clean(&mut self) { self.clean = true; }

  /// Drops the underlying connection immediately instead of returning it to the pool.
  pub fn discard(&mut self) {
    self.clean = false;
    self.client = None;
  }
}

impl Drop for PooledClient {
  fn drop(&mut self) {
    if !self.clean { return; }
    let Some(client) = self.client.take() else { return };
    if client.is_closed() { return; }
    if let Ok(mut inner) = self.pool.inner.lock()
      && inner.database == self.database
      && inner.idle.len() < self.pool.max_conns
    {
      inner.idle.push(client);
    }
  }
}

/// Outcome of a pooled operation: distinguishes PostgreSQL transport/query errors (eligible for idle reconnect retry)
/// from application-level errors (e.g. `stale` or `over_budget`) that must NOT trigger a reconnect retry.
pub enum PgOpError {
  Pg(tokio_postgres::Error),
  App(Failure),
}

impl From<tokio_postgres::Error> for PgOpError {
  fn from(error: tokio_postgres::Error) -> Self { Self::Pg(error) }
}

impl From<Failure> for PgOpError {
  fn from(error: Failure) -> Self { Self::App(error) }
}

impl PgPool {
  pub fn new() -> Arc<Self> {
    let max_conns = pool_max();
    Arc::new(Self {
      max_conns,
      permits: Arc::new(Semaphore::new(max_conns)),
      inner: StdMutex::new(PoolInner { database: String::new(), idle: Vec::new() }),
    })
  }

  pub fn idle_count(&self) -> usize {
    self.inner.lock().map(|g| g.idle.iter().filter(|c| !c.is_closed()).count()).unwrap_or(0)
  }

  /// Checks out an idle connection for `database` (discarding closed ones), or establishes a new connection.
  pub async fn checkout(self: &Arc<Self>, database: &str) -> Result<PooledClient, Failure> {
    let permit = self.permits.clone().acquire_owned().await.map_err(internal)?;
    let reused = {
      let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
      if inner.database != database {
        inner.idle.clear();
        inner.database = database.to_string();
        None
      } else {
        let mut found = None;
        while let Some(c) = inner.idle.pop() {
          if !c.is_closed() { found = Some(c); break; }
        }
        found
      }
    };
    let (client, from_idle) = match reused {
      Some(c) => (c, true),
      None => (connect_raw(database).await.map_err(internal)?, false),
    };
    Ok(PooledClient { pool: self.clone(), database: database.to_string(), client: Some(client), from_idle, clean: false, _permit: permit })
  }

  /// Runs a read-only, idempotent PostgreSQL operation using a pooled connection.
  /// If a reused idle connection fails with a PostgreSQL error (e.g. after server restart or idle disconnect),
  /// it discards the dead connection and transparently retries once on a fresh connection.
  pub async fn run<T, F>(self: &Arc<Self>, database: &str, mut op: F) -> Result<T, Failure>
  where
    F: for<'a> FnMut(&'a mut Client) -> BoxFuture<'a, Result<T, PgOpError>>,
  {
    let mut conn = self.checkout(database).await?;
    match op(conn.client_mut()).await {
      Ok(value) => {
        conn.mark_clean();
        Ok(value)
      }
      Err(PgOpError::App(failure)) => {
        // Application-level errors occur after tx commit or clean query; still do not return potentially mid-tx client.
        conn.discard();
        Err(failure)
      }
      Err(PgOpError::Pg(error)) => {
        let retry = conn.from_idle();
        conn.discard();
        if !retry {
          return Err(internal(error));
        }
        // Purge any other closed connections from the idle list and reconnect while keeping our permit.
        if let Ok(mut inner) = self.inner.lock() {
          inner.idle.retain(|c| !c.is_closed());
        }
        let fresh = connect_raw(database).await.map_err(internal)?;
        conn.client = Some(fresh);
        conn.from_idle = false;
        conn.clean = false;
        match op(conn.client_mut()).await {
          Ok(value) => {
            conn.mark_clean();
            Ok(value)
          }
          Err(PgOpError::App(failure)) => {
            conn.discard();
            Err(failure)
          }
          Err(PgOpError::Pg(err)) => {
            conn.discard();
            Err(internal(err))
          }
        }
      }
    }
  }
}
