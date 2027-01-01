//! Native `rustls` TLS configuration and endpoint validators for PostgreSQL, MySQL, and HTTP.
//! Trusts Mozilla WebPKI roots, opportunistic OS CA bundles, and optional custom CA PEM files.
//! TLS is required by default off loopback, with explicit plaintext opt-in (`allow_insecure: true`,
//! `sslmode=disable` on PostgreSQL, or `ssl-mode=DISABLED` / `ssl_mode=DISABLED` on MySQL).

use crate::{Error, Result};
use rustls::ClientConfig;
use rustls_pki_types::{CertificateDer, ServerName, pem::PemObject};
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_postgres::tls::{
    ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream as PgTlsStreamTrait,
};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream as RustlsStream;
use url::{Host, Url};

const SYSTEM_CA_PATHS: &[&str] = &[
    "/etc/ssl/cert.pem",
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
];

static SHARED_TLS_CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();

/// Opportunistically load readable OS CA certificates from standard POSIX bundle paths.
pub fn load_system_ca_certs() -> Vec<CertificateDer<'static>> {
    let mut certs = Vec::new();
    for path in SYSTEM_CA_PATHS {
        let Ok(iter) = CertificateDer::pem_file_iter(path) else {
            continue;
        };
        for cert in iter.flatten() {
            certs.push(cert);
        }
    }
    certs
}

/// Load a custom CA PEM bundle fail-closed: missing/unreadable files, parse errors,
/// or bundles with zero valid certificates return `Error::Config`.
pub fn load_ca_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let iter = CertificateDer::pem_file_iter(path).map_err(|e| {
        Error::Config(format!(
            "failed to read CA certificate file {:?}: {e}",
            path.display()
        ))
    })?;
    let mut certs = Vec::new();
    for item in iter {
        let cert = item.map_err(|e| {
            Error::Config(format!(
                "invalid PEM certificate in {:?}: {e}",
                path.display()
            ))
        })?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(Error::Config(format!(
            "CA certificate file {:?} contains zero certificates",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_base_roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let sys_certs = load_system_ca_certs();
    if !sys_certs.is_empty() {
        let _ = roots.add_parsable_certificates(sys_certs);
    }
    roots
}

fn build_client_config(roots: rustls::RootCertStore) -> Result<ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Config("failed to initialize rustls TLS protocol versions".into()))?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

/// Shared `rustls` client configuration backed by `aws-lc-rs`, WebPKI roots, and OS CA bundles.
pub fn shared_client_config() -> Result<Arc<ClientConfig>> {
    if let Some(cfg) = SHARED_TLS_CONFIG.get() {
        return Ok(cfg.clone());
    }
    let arc = Arc::new(build_client_config(load_base_roots())?);
    Ok(SHARED_TLS_CONFIG.get_or_init(|| arc).clone())
}

/// Build a `rustls` client configuration trusting WebPKI roots, OS CA bundles, and an optional
/// custom CA PEM bundle (fail-closed if unreadable or containing zero valid X.509 certificates).
pub fn client_config_with_ca(ca_cert: Option<&Path>) -> Result<Arc<ClientConfig>> {
    let Some(path) = ca_cert else {
        return shared_client_config();
    };
    let mut roots = load_base_roots();
    let custom = load_ca_certs(path)?;
    let (added, _) = roots.add_parsable_certificates(custom);
    if added == 0 {
        return Err(Error::Config(format!(
            "CA certificate file {:?} contains zero valid X.509 certificates",
            path.display()
        )));
    }
    Ok(Arc::new(build_client_config(roots)?))
}

pub fn is_loopback_host(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if bare.eq_ignore_ascii_case("localhost") {
        return true;
    }
    bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// TLS mode for PostgreSQL connections. Both `Require` and `VerifyFull` verify
/// server certificates and hostnames via `rustls` (fail-closed, no unverified TLS).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgTlsMode {
    Disable,
    Require,
    VerifyFull,
}

/// Validate a PostgreSQL URL, derive its TLS mode, and extract optional `sslrootcert`.
/// TLS is required by default off loopback; explicit plaintext opt-in is allowed via
/// `allow_insecure: true` or explicit `sslmode=disable` in the URL.
pub fn validate_pg_url(
    raw: &str,
    allow_insecure: bool,
) -> Result<(Url, PgTlsMode, Option<PathBuf>)> {
    let url = Url::parse(raw).map_err(|_| Error::Config("invalid PostgreSQL URL".into()))?;
    if !matches!(url.scheme(), "postgres" | "postgresql") {
        return Err(Error::Config(
            "PostgreSQL URL must use postgres:// or postgresql://".into(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| Error::Config("PostgreSQL URL is missing a host".into()))?;
    let loopback = is_loopback_host(host);
    let mut mode = if loopback || allow_insecure {
        PgTlsMode::Disable
    } else {
        PgTlsMode::VerifyFull
    };
    let mut seen_sslmode = false;
    let mut sslrootcert: Option<PathBuf> = None;
    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "sslmode" => {
                if seen_sslmode {
                    return Err(Error::Config(
                        "PostgreSQL URL must not specify sslmode more than once".into(),
                    ));
                }
                seen_sslmode = true;
                mode = match v.as_ref() {
                    "disable" => PgTlsMode::Disable,
                    "require" => PgTlsMode::Require,
                    "verify-full" => PgTlsMode::VerifyFull,
                    other => {
                        return Err(Error::Config(format!(
                            "unsupported PostgreSQL sslmode {other:?}"
                        )));
                    }
                };
            }
            "sslrootcert" => {
                if sslrootcert.is_some() {
                    return Err(Error::Config(
                        "PostgreSQL URL must not specify sslrootcert more than once".into(),
                    ));
                }
                if v.is_empty() {
                    return Err(Error::Config(
                        "PostgreSQL URL sslrootcert must not be empty".into(),
                    ));
                }
                sslrootcert = Some(PathBuf::from(v.into_owned()));
            }
            "hostaddr" | "options" | "host" => {
                return Err(Error::Config(format!(
                    "PostgreSQL URL must not override {k:?}"
                )));
            }
            _ => {}
        }
    }
    Ok((url, mode, sslrootcert))
}

/// Normalize a validated PostgreSQL URL for `tokio_postgres::Config` parsing.
/// `tokio-postgres` only recognizes `disable`, `prefer`, and `require`, and does not parse
/// `sslrootcert`. Strip `sslmode` and `sslrootcert`, mapping `Require`/`VerifyFull` explicitly
/// to `sslmode=require` while preserving `rustls` verification in `PgTlsConnector`.
pub fn normalize_pg_url(url: &Url, mode: PgTlsMode) -> Url {
    let mut normalized = url.clone();
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k.as_ref() != "sslmode" && k.as_ref() != "sslrootcert")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let sslmode_value = match mode {
        PgTlsMode::Disable => "disable",
        PgTlsMode::Require | PgTlsMode::VerifyFull => "require",
    };
    {
        let mut pairs = normalized.query_pairs_mut();
        pairs.clear();
        for (k, v) in kept {
            pairs.append_pair(&k, &v);
        }
        pairs.append_pair("sslmode", sslmode_value);
    }
    normalized
}

/// Validate an HTTP(S) URL: allows base path prefixes, rejects query strings and fragments,
/// allows `https://` anywhere, and allows `http://` on loopback or when `allow_insecure` is true.
pub fn validate_http_url(raw: &str, allow_insecure: bool) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| Error::Config("invalid HTTP URL".into()))?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err(Error::Config(
            "HTTP URL must not include a query or fragment".into(),
        ));
    }
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => return Err(Error::Config("HTTP URL is missing a host".into())),
    };
    match url.scheme() {
        "https" => Ok(url),
        "http" if loopback || allow_insecure => Ok(url),
        "http" => Err(Error::Config(
            "plaintext http:// off loopback requires allow_insecure: true; use https:// remotely"
                .into(),
        )),
        other => Err(Error::Config(format!("unsupported URL scheme {other:?}"))),
    }
}

/// `tokio-postgres` TLS connector backed by `tokio-rustls`.
#[derive(Clone)]
pub struct PgTlsConnector {
    connector: TlsConnector,
}

impl PgTlsConnector {
    pub fn new() -> Result<Self> {
        Self::new_with_ca(None)
    }

    pub fn new_with_ca(ca_cert: Option<&Path>) -> Result<Self> {
        Ok(Self {
            connector: TlsConnector::from(client_config_with_ca(ca_cert)?),
        })
    }
}

pub struct PgTlsStream(RustlsStream<TcpStream>);

impl AsyncRead for PgTlsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for PgTlsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl PgTlsStreamTrait for PgTlsStream {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

pub struct PgTlsConnectFuture {
    inner: Pin<Box<dyn Future<Output = io::Result<PgTlsStream>> + Send>>,
}

impl Future for PgTlsConnectFuture {
    type Output = io::Result<PgTlsStream>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}

pub struct PgTlsConnect {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl TlsConnect<TcpStream> for PgTlsConnect {
    type Stream = PgTlsStream;
    type Error = io::Error;
    type Future = PgTlsConnectFuture;

    fn connect(self, stream: TcpStream) -> Self::Future {
        let fut = async move {
            let tls_stream = self.connector.connect(self.server_name, stream).await?;
            Ok(PgTlsStream(tls_stream))
        };
        PgTlsConnectFuture {
            inner: Box::pin(fut),
        }
    }
}

impl MakeTlsConnect<TcpStream> for PgTlsConnector {
    type Stream = PgTlsStream;
    type TlsConnect = PgTlsConnect;
    type Error = io::Error;

    fn make_tls_connect(
        &mut self,
        domain: &str,
    ) -> std::result::Result<Self::TlsConnect, Self::Error> {
        let server_name = ServerName::try_from(domain.to_owned())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
        Ok(PgTlsConnect {
            connector: self.connector.clone(),
            server_name,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_and_pg_tls_policies_support_opt_in_plaintext_paths_and_ca_fail_closed() -> Result<()> {
        assert!(validate_http_url("https://db.example.com:9200", false).is_ok());
        assert!(validate_http_url("https://db.example.com/sub/v1/", false).is_ok());
        assert!(validate_http_url("https://db.example.com/sub?a=1", false).is_err());
        assert!(validate_http_url("https://db.example.com/sub#frag", false).is_err());
        assert!(validate_http_url("http://127.0.0.1:9200", false).is_ok());
        assert!(validate_http_url("http://localhost:8123", false).is_ok());
        assert!(validate_http_url("http://[::1]:9200", false).is_ok());
        assert!(validate_http_url("http://db.example.com:9200", false).is_err());
        assert!(validate_http_url("http://db.example.com:9200/v1", true).is_ok());
        assert!(validate_http_url("ftp://127.0.0.1", false).is_err());

        assert_eq!(
            validate_pg_url("postgresql://u:p@127.0.0.1:5432/db", false)?.1,
            PgTlsMode::Disable
        );
        assert_eq!(
            validate_pg_url(
                "postgresql://u:p@localhost:5432/db?sslmode=verify-full",
                false
            )?
            .1,
            PgTlsMode::VerifyFull
        );
        assert_eq!(
            validate_pg_url("postgresql://db.example.com:5432/db", false)?.1,
            PgTlsMode::VerifyFull
        );
        assert_eq!(
            validate_pg_url("postgresql://db.example.com:5432/db?sslmode=require", false)?.1,
            PgTlsMode::Require
        );
        assert_eq!(
            validate_pg_url("postgresql://db.example.com:5432/db?sslmode=disable", false)?.1,
            PgTlsMode::Disable
        );
        assert_eq!(
            validate_pg_url("postgresql://db.example.com:5432/db", true)?.1,
            PgTlsMode::Disable
        );
        assert_eq!(
            validate_pg_url("postgresql://db.example.com:5432/db?sslmode=require", true)?.1,
            PgTlsMode::Require
        );
        assert!(
            validate_pg_url(
                "postgresql://u:p@127.0.0.1:5432/db?hostaddr=10.0.0.1",
                false
            )
            .is_err()
        );
        assert!(
            validate_pg_url("postgresql://u:p@127.0.0.1:5432/db?sslmode=allow", false).is_err()
        );
        assert!(
            validate_pg_url(
                "postgresql://db.example.com:5432/db?sslmode=verify-full&sslmode=require",
                false
            )
            .is_err()
        );

        let (remote_ca, remote_ca_mode, extracted_ca) = validate_pg_url(
            "postgresql://db.example.com:5432/db?sslmode=verify-full&sslrootcert=/tmp/ca.pem",
            false,
        )?;
        assert_eq!(remote_ca_mode, PgTlsMode::VerifyFull);
        assert_eq!(extracted_ca, Some(PathBuf::from("/tmp/ca.pem")));
        let norm_ca = normalize_pg_url(&remote_ca, remote_ca_mode);
        assert!(
            !norm_ca
                .query_pairs()
                .any(|(k, _)| k.as_ref() == "sslrootcert")
        );
        assert_eq!(
            norm_ca
                .query_pairs()
                .find(|(k, _)| k == "sslmode")
                .map(|(_, v)| v.into_owned()),
            Some("require".into())
        );

        assert!(
            validate_pg_url(
                "postgresql://db.example.com:5432/db?sslrootcert=/a.pem&sslrootcert=/b.pem",
                false
            )
            .is_err()
        );

        let (remote_default, remote_default_mode, _) = validate_pg_url(
            "postgresql://db.example.com:5432/db?application_name=z",
            false,
        )?;
        assert_eq!(remote_default_mode, PgTlsMode::VerifyFull);
        let norm_default = normalize_pg_url(&remote_default, remote_default_mode);
        assert_eq!(
            norm_default
                .query_pairs()
                .find(|(k, _)| k == "sslmode")
                .map(|(_, v)| v.into_owned()),
            Some("require".into())
        );

        // Missing or empty custom CA file fails closed.
        let tmp = tempfile::tempdir()?;
        assert!(client_config_with_ca(Some(&tmp.path().join("missing.pem"))).is_err());
        let empty = tmp.path().join("empty.pem");
        std::fs::write(&empty, b"")?;
        assert!(client_config_with_ca(Some(&empty)).is_err());
        let garbage = tmp.path().join("garbage.pem");
        std::fs::write(&garbage, b"not a pem cert")?;
        assert!(client_config_with_ca(Some(&garbage)).is_err());

        let mut connector = PgTlsConnector::new()?;
        assert!(connector.make_tls_connect("db.example.com").is_ok());
        let cfg = shared_client_config()?;
        assert!(Arc::strong_count(&cfg) >= 2);
        Ok(())
    }
}
