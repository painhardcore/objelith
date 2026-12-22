//! TLS: serving HTTPS from a PEM certificate chain and key, picked up again when the files
//! change, or from an ACME CA, and connecting to https:// servers (webhooks, import sources).

use std::{
    fs,
    io::{self, ErrorKind},
    path::PathBuf,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant, SystemTime},
};

use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs::{default_provider, sign::any_supported_type},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// How often a handshake may look at the certificate files for changes.
const RELOAD_CHECK: Duration = Duration::from_secs(10);

pub fn acceptor(acme: bool) -> Result<Option<TlsAcceptor>, String> {
    let resolver: Arc<dyn ResolvesServerCert> = match (std::env::var_os("OBJELITH_TLS_CERT"), std::env::var_os("OBJELITH_TLS_KEY")) {
        _ if acme => Arc::new(crate::acme::Resolver),
        (Some(c), Some(k)) => {
            let files = Files { cert: PathBuf::from(c), key: PathBuf::from(k) };
            let (stamp, key) = files.load()?;
            Arc::new(Reloading { files, current: Mutex::new(Current { checked: Instant::now(), stamp, key }) })
        }
        (None, None) => return Ok(None),
        _ => return Err("OBJELITH_TLS_CERT and OBJELITH_TLS_KEY must be set together".into()),
    };
    let mut config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_cert_resolver(resolver);
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    if acme {
        config.alpn_protocols.push(crate::acme::ALPN.to_vec());
    }
    Ok(Some(TlsAcceptor::from(Arc::new(config))))
}

#[derive(Debug)]
pub struct Files {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// When the files were last modified.
type Stamp = (SystemTime, SystemTime);

impl Files {
    fn stamp(&self) -> io::Result<Stamp> {
        Ok((fs::metadata(&self.cert)?.modified()?, fs::metadata(&self.key)?.modified()?))
    }

    pub fn load(&self) -> Result<(Stamp, Arc<CertifiedKey>), String> {
        let stamp = self.stamp().map_err(|e| format!("TLS certificate or key: {e}"))?;
        let chain = CertificateDer::pem_file_iter(&self.cert).and_then(|c| c.collect::<Result<Vec<_>, _>>()).map_err(|e| format!("{}: {e}", self.cert.display()))?;
        if chain.is_empty() {
            return Err(format!("{}: no certificate", self.cert.display()));
        }
        let key = PrivateKeyDer::from_pem_file(&self.key).map_err(|e| format!("{}: {e}", self.key.display()))?;
        let key = any_supported_type(&key).map_err(|e| format!("{}: {e}", self.key.display()))?;
        let pair = CertifiedKey::new(chain, key);
        // A certificate and key swapped in one at a time are, for a moment, of different pairs.
        pair.keys_match().map_err(|e| format!("{} and {}: the key is not the certificate's ({e})", self.cert.display(), self.key.display()))?;
        Ok((stamp, Arc::new(pair)))
    }
}

#[derive(Debug)]
struct Current {
    checked: Instant,
    stamp: Stamp,
    key: Arc<CertifiedKey>,
}

/// Serves the loaded certificate, reloading it when the files change. A broken new pair is
/// reported and the old one kept.
#[derive(Debug)]
struct Reloading {
    files: Files,
    current: Mutex<Current>,
}

impl ResolvesServerCert for Reloading {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let mut cur = self.current.lock().expect("certificate lock poisoned");
        if cur.checked.elapsed() >= RELOAD_CHECK {
            cur.checked = Instant::now();
            if self.files.stamp().is_ok_and(|s| s != cur.stamp) {
                match self.files.load() {
                    Ok((stamp, key)) => {
                        info!("loaded the new TLS certificate");
                        (cur.stamp, cur.key) = (stamp, key);
                    }
                    Err(e) => warn!("keeping the old TLS certificate: {e}"),
                }
            }
        }
        Some(cur.key.clone())
    }
}

pub trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

pub async fn connect(host: &str, port: u16, tls: bool) -> io::Result<Box<dyn Io>> {
    let host = host.trim_matches(['[', ']']); // an IPv6 address, as in a URL
    let tcp = TcpStream::connect((host, port)).await?;
    tcp.set_nodelay(true)?;
    if !tls {
        return Ok(Box::new(tcp));
    }
    upgrade(host, tcp).await
}

pub async fn upgrade(host: &str, tcp: TcpStream) -> io::Result<Box<dyn Io>> {
    let name = ServerName::try_from(host.to_owned()).map_err(|e| io::Error::new(ErrorKind::InvalidInput, format!("{host}: {e}")))?;
    let config = client_config().map_err(io::Error::other)?;
    Ok(Box::new(TlsConnector::from(config).connect(name, tcp).await?))
}

/// Trusts the system's CA bundle, or `SSL_CERT_FILE`, plus `OBJELITH_TLS_CA` if set.
pub fn client_config() -> Result<Arc<ClientConfig>, String> {
    static CONFIG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            const BUNDLES: &[&str] = &["/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/cert.pem"];
            let bundle = std::env::var("SSL_CERT_FILE").ok().or_else(|| BUNDLES.iter().find(|p| fs::metadata(p).is_ok()).map(|p| p.to_string()));
            let mut roots = RootCertStore::empty();
            for path in bundle.iter().chain(std::env::var("OBJELITH_TLS_CA").ok().as_ref()) {
                let certs = CertificateDer::pem_file_iter(path).and_then(|c| c.collect::<Result<Vec<_>, _>>()).map_err(|e| format!("{path}: {e}"))?;
                roots.add_parsable_certificates(certs);
            }
            if roots.is_empty() {
                return Err("no trusted CA certificates: set SSL_CERT_FILE or OBJELITH_TLS_CA".into());
            }
            let config = ClientConfig::builder_with_provider(Arc::new(default_provider())).with_safe_default_protocol_versions().map_err(|e| e.to_string())?.with_root_certificates(roots).with_no_client_auth();
            Ok(Arc::new(config))
        })
        .clone()
}
