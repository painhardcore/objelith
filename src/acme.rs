//! TLS certificates from an ACME CA such as Let's Encrypt (RFC 8555), proved with the TLS-ALPN-01
//! challenge (RFC 8737) on the server's own TLS port. The account key, certificate and key are
//! kept in `acme/` on the first local disk, and the certificate is renewed when a third of its
//! lifetime is left or the domains change.

use std::{
    collections::HashMap,
    fs,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, OnceLock, RwLock},
    time::Duration,
};

use aws_lc_rs::{
    digest,
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, EcdsaSigningAlgorithm, KeyPair},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD as B64},
};
use hyper::Method;
use rustls::{
    crypto::aws_lc_rs::sign::any_supported_type,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use serde_json::{Value, json};

use crate::{http, s3::unix_ms, tls::Files};

/// The protocol an ACME server asks for when it checks a TLS-ALPN-01 challenge.
pub const ALPN: &[u8] = b"acme-tls/1";
const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";
const CHECK_EVERY: Duration = Duration::from_secs(12 * 3600);
/// Let's Encrypt allows 5 failed validations a hostname an hour.
const RETRY_AFTER: Duration = Duration::from_secs(15 * 60);

struct Config {
    domains: Vec<String>,
    email: Option<String>,
    directory: String,
    dir: PathBuf,
}

impl Config {
    fn files(&self) -> Files {
        Files { cert: self.dir.join("cert.pem"), key: self.dir.join("key.pem") }
    }
}

static CONFIG: OnceLock<Config> = OnceLock::new();
static SERVING: RwLock<Option<Arc<CertifiedKey>>> = RwLock::new(None);
/// Challenge certificates by domain, while an order is being validated.
static CHALLENGES: LazyLock<Mutex<HashMap<String, Arc<CertifiedKey>>>> = LazyLock::new(Default::default);
static LAST: Mutex<(Option<i64>, Option<String>)> = Mutex::new((None, None));
static ORDERING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Reads OBJELITH_TLS_ACME_*, and the certificate an earlier run got. Returns whether ACME is on.
pub fn init(disk: Option<&Path>) -> Result<bool, String> {
    let Ok(domains) = std::env::var("OBJELITH_TLS_ACME_DOMAINS") else { return Ok(false) };
    let domains: Vec<String> = domains.split(',').map(|d| d.trim().trim_end_matches('.').to_ascii_lowercase()).filter(|d| !d.is_empty()).collect();
    if domains.is_empty() {
        return Err("OBJELITH_TLS_ACME_DOMAINS names no domain".into());
    }
    if let Some(d) = domains.iter().find(|d| d.contains('*')) {
        return Err(format!("OBJELITH_TLS_ACME_DOMAINS: {d}: a wildcard needs the DNS-01 challenge, which objelith does not answer"));
    }
    if std::env::var_os("OBJELITH_TLS_CERT").is_some() {
        return Err("set OBJELITH_TLS_ACME_DOMAINS or OBJELITH_TLS_CERT, not both".into());
    }
    let dir = disk.ok_or("OBJELITH_TLS_ACME_DOMAINS: the certificate is kept on a local disk, and this server has none")?.join("acme");
    fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let cfg = Config {
        domains,
        email: std::env::var("OBJELITH_TLS_ACME_EMAIL").ok().filter(|e| !e.is_empty()),
        directory: std::env::var("OBJELITH_TLS_ACME_DIRECTORY").unwrap_or_else(|_| LETS_ENCRYPT.into()),
        dir,
    };
    let files = cfg.files();
    if files.cert.exists() {
        match files.load() {
            Ok((_, key)) => *SERVING.write().expect("certificate lock") = Some(key),
            Err(e) => warn!("ordering a new TLS certificate: {e}"),
        }
    }
    _ = CONFIG.set(cfg);
    Ok(true)
}

/// Serves the ACME certificate, or a challenge's to an ACME server checking it.
#[derive(Debug)]
pub struct Resolver;

impl ResolvesServerCert for Resolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        if hello.alpn().is_some_and(|mut a| a.any(|p| p == ALPN)) {
            return CHALLENGES.lock().expect("challenge lock").get(hello.server_name()?).cloned();
        }
        SERVING.read().expect("certificate lock").clone()
    }
}

/// Renews the certificate when due, checking twice a day, and every 15 minutes after a failure.
pub async fn run() {
    if CONFIG.get().is_none() {
        return;
    }
    loop {
        let wait = if renew(false).await.is_ok() { CHECK_EVERY } else { RETRY_AFTER };
        tokio::time::sleep(wait).await;
    }
}

/// Orders a certificate if `force` or one is due.
pub async fn renew(force: bool) -> Result<(), String> {
    let cfg = CONFIG.get().ok_or("TLS certificates come from files or nowhere: set OBJELITH_TLS_ACME_DOMAINS to get them from an ACME CA")?;
    let _one = ORDERING.lock().await;
    if !force && !due(cfg) {
        return Ok(());
    }
    let result = order(cfg).await;
    CHALLENGES.lock().expect("challenge lock").clear();
    match &result {
        Ok(()) => info!("new TLS certificate for {} from {}", cfg.domains.join(", "), cfg.directory),
        Err(e) => warn!("ordering a TLS certificate for {}: {e}", cfg.domains.join(", ")),
    }
    *LAST.lock().expect("status lock") = (Some(unix_ms()), result.as_ref().err().cloned());
    result
}

fn due(cfg: &Config) -> bool {
    let serving = SERVING.read().expect("certificate lock").clone();
    serving.and_then(|k| info(k.cert.first()?)).is_none_or(|i| cfg.domains.iter().any(|d| !i.names.contains(d)) || unix_ms() >= i.renews())
}

/// Where the certificate served comes from, what it is, and how its last renewal went.
pub fn status() -> Value {
    let Some(cfg) = CONFIG.get() else {
        let cert = std::env::var("OBJELITH_TLS_CERT").ok();
        let info = cert.as_deref().and_then(|p| CertificateDer::pem_file_iter(p).ok()?.next()?.ok()).and_then(|c| info(&c));
        return json!({"source": if cert.is_some() { "files" } else { "none" }, "certificate": info.map(|i| i.json())});
    };
    let info = SERVING.read().expect("certificate lock").as_ref().and_then(|k| info(k.cert.first()?));
    let (checked, error) = LAST.lock().expect("status lock").clone();
    json!({
        "source": "acme",
        "domains": cfg.domains,
        "directory": cfg.directory,
        "certificate": info.as_ref().map(Info::json),
        "renews": info.map(|i| i.renews()),
        "checked": checked,
        "error": error,
    })
}

async fn order(cfg: &Config) -> Result<(), String> {
    let dir = http::request(Method::GET, &cfg.directory, &[], None).await?;
    if !dir.status.is_success() {
        return Err(format!("{}: {} {}", cfg.directory, dir.status, dir.text()));
    }
    let dir = dir.json()?;
    let url = |k: &str| dir[k].as_str().map(str::to_owned).ok_or_else(|| format!("{}: no {k}", cfg.directory));
    let mut acct = Account::open(&cfg.dir.join("account.key"), url("newNonce")?)?;
    let mut new = json!({"termsOfServiceAgreed": true});
    if let Some(e) = &cfg.email {
        new["contact"] = json!([format!("mailto:{e}")]);
    }
    let r = acct.post(&url("newAccount")?, Some(&new)).await?;
    acct.kid = Some(location(&r)?);
    let ids: Vec<Value> = cfg.domains.iter().map(|d| json!({"type": "dns", "value": d})).collect();
    let r = acct.post(&url("newOrder")?, Some(&json!({"identifiers": ids}))).await?;
    let order_url = location(&r)?;
    let order = r.json()?;
    for a in order["authorizations"].as_array().ok_or("the order has no authorizations")? {
        authorize(&mut acct, a.as_str().ok_or("an authorization is not a URL")?).await?;
    }
    let pkcs8 = generate(&ECDSA_P256_SHA256_ASN1_SIGNING)?;
    let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &pkcs8).map_err(|e| e.to_string())?;
    acct.post(order["finalize"].as_str().ok_or("the order has no finalize URL")?, Some(&json!({"csr": B64.encode(csr(&cfg.domains, &key)?)}))).await?;
    let done = poll(&mut acct, &order_url).await?;
    let cert = match done["status"].as_str() {
        Some("valid") => done["certificate"].as_str().ok_or("the order has no certificate URL")?,
        _ => return Err(format!("the order ended {}: {}", done["status"], done["error"])),
    };
    let chain = acct.post(cert, None).await?;
    let files = cfg.files();
    let pem = STANDARD.encode(&pkcs8).as_bytes().chunks(64).map(String::from_utf8_lossy).collect::<Vec<_>>().join("\n");
    write(&files.key, format!("-----BEGIN PRIVATE KEY-----\n{pem}\n-----END PRIVATE KEY-----\n").as_bytes())?;
    write(&files.cert, &chain.body)?;
    *SERVING.write().expect("certificate lock") = Some(files.load()?.1);
    Ok(())
}

async fn authorize(acct: &mut Account, url: &str) -> Result<(), String> {
    let authz = acct.post(url, None).await?.json()?;
    if authz["status"] == "valid" {
        return Ok(());
    }
    let domain = authz["identifier"]["value"].as_str().ok_or("an authorization names no domain")?;
    let challenge = authz["challenges"].as_array().and_then(|c| c.iter().find(|c| c["type"] == "tls-alpn-01")).ok_or_else(|| format!("{domain}: the CA offers no tls-alpn-01 challenge"))?;
    let token = challenge["token"].as_str().ok_or("a challenge has no token")?;
    let cert = challenge_cert(domain, &format!("{token}.{}", acct.thumbprint))?;
    CHALLENGES.lock().expect("challenge lock").insert(domain.to_owned(), cert);
    acct.post(challenge["url"].as_str().ok_or("a challenge has no URL")?, Some(&json!({}))).await?;
    let authz = poll(acct, url).await?;
    if authz["status"] != "valid" {
        let why = authz["challenges"].as_array().into_iter().flatten().find_map(|c| c["error"]["detail"].as_str()).unwrap_or("no reason given");
        return Err(format!("{domain}: the CA could not validate the challenge: {why}"));
    }
    Ok(())
}

/// Asks for `url` until it is no longer pending or processing.
async fn poll(acct: &mut Account, url: &str) -> Result<Value, String> {
    for _ in 0..90 {
        let v = acct.post(url, None).await?.json()?;
        if !matches!(v["status"].as_str(), Some("pending" | "processing")) {
            return Ok(v);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err(format!("{url}: still pending after 90 s"))
}

fn location(r: &http::Reply) -> Result<String, String> {
    r.headers.get("location").and_then(|l| l.to_str().ok()).map(str::to_owned).ok_or_else(|| "no Location in the CA's answer".into())
}

struct Account {
    key: EcdsaKeyPair,
    jwk: Value,
    thumbprint: String,
    kid: Option<String>,
    nonce: Option<String>,
    new_nonce: String,
}

impl Account {
    fn open(path: &Path, new_nonce: String) -> Result<Account, String> {
        let pkcs8 = match fs::read(path) {
            Ok(k) => k,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let k = generate(&ECDSA_P256_SHA256_FIXED_SIGNING)?;
                write(path, &k)?;
                k
            }
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &pkcs8).map_err(|e| format!("{}: {e}", path.display()))?;
        let point = key.public_key().as_ref();
        let (x, y) = (B64.encode(&point[1..33]), B64.encode(&point[33..]));
        // RFC 7638: the required members, in this order, without spaces.
        let thumbprint = B64.encode(digest::digest(&digest::SHA256, format!(r#"{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}"#).as_bytes()));
        Ok(Account { key, jwk: json!({"crv": "P-256", "kty": "EC", "x": x, "y": y}), thumbprint, kid: None, nonce: None, new_nonce })
    }

    /// Posts `payload` signed as JWS, or an empty one to read `url`, trying again on a stale nonce.
    async fn post(&mut self, url: &str, payload: Option<&Value>) -> Result<http::Reply, String> {
        for attempt in 0.. {
            let nonce = match self.nonce.take() {
                Some(n) => n,
                None => replay_nonce(&http::request(Method::HEAD, &self.new_nonce, &[], None).await?).ok_or("no Replay-Nonce from the CA")?,
            };
            let mut protected = json!({"alg": "ES256", "nonce": nonce, "url": url});
            match &self.kid {
                Some(kid) => protected["kid"] = json!(kid),
                None => protected["jwk"] = self.jwk.clone(),
            }
            let (protected, payload) = (B64.encode(protected.to_string()), payload.map_or(String::new(), |p| B64.encode(p.to_string())));
            let signature = self.key.sign(&SystemRandom::new(), format!("{protected}.{payload}").as_bytes()).map_err(|e| e.to_string())?;
            let body = json!({"protected": protected, "payload": payload, "signature": B64.encode(signature)});
            let r = http::request(Method::POST, url, &[("accept", "application/json, application/pem-certificate-chain")], Some(("application/jose+json", body.to_string().into_bytes()))).await?;
            self.nonce = replay_nonce(&r);
            if r.status.is_success() {
                return Ok(r);
            }
            let problem = r.json().unwrap_or_default();
            if problem["type"] == "urn:ietf:params:acme:error:badNonce" && attempt < 3 {
                continue;
            }
            return Err(format!("{url}: {} {}", r.status, problem["detail"].as_str().map_or_else(|| r.text(), str::to_owned)));
        }
        unreachable!()
    }
}

fn replay_nonce(r: &http::Reply) -> Option<String> {
    r.headers.get("replay-nonce")?.to_str().ok().map(str::to_owned)
}

fn generate(alg: &'static EcdsaSigningAlgorithm) -> Result<Vec<u8>, String> {
    EcdsaKeyPair::generate_pkcs8(alg, &SystemRandom::new()).map(|d| d.as_ref().to_vec()).map_err(|e| format!("generating a key: {e}"))
}

/// Writes `data` to `path` readable by the owner only, replacing it whole.
fn write(path: &Path, data: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp).and_then(|mut f| f.write_all(data).and_then(|_| f.sync_all())).and_then(|_| fs::rename(&tmp, path)).map_err(|e| format!("{}: {e}", path.display()))
}

// DER, for the certificate request and the challenge certificate.
const SEQ: u8 = 0x30;
const SET: u8 = 0x31;
const OCTETS: u8 = 0x04;
const EC_KEY: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01];
const P256: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07];
const ECDSA_SHA256: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x02];
const COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03];
const SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1D, 0x11];
const EXTENSION_REQUEST: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x09, 0x0E];
const ACME_IDENTIFIER: &[u8] = &[0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x01, 0x1F];

fn der(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let len: usize = parts.iter().map(|p| p.len()).sum();
    let mut out = vec![tag];
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let bytes = len.to_be_bytes();
        let bytes = &bytes[bytes.iter().position(|&b| b != 0).unwrap_or(0)..];
        out.push(0x80 | bytes.len() as u8);
        out.extend_from_slice(bytes);
    }
    parts.iter().for_each(|p| out.extend_from_slice(p));
    out
}

fn oid(id: &[u8]) -> Vec<u8> {
    der(0x06, &[id])
}

fn name(common: &str) -> Vec<u8> {
    der(SEQ, &[&der(SET, &[&der(SEQ, &[&oid(COMMON_NAME), &der(0x0C, &[common.as_bytes()])])])])
}

fn extension(id: &[u8], critical: bool, value: &[u8]) -> Vec<u8> {
    der(SEQ, &[&oid(id), if critical { &[0x01, 0x01, 0xFF] } else { &[] }, &der(OCTETS, &[value])])
}

fn alt_names(domains: &[String]) -> Vec<u8> {
    let names: Vec<u8> = domains.iter().flat_map(|d| der(0x82, &[d.as_bytes()])).collect();
    extension(SUBJECT_ALT_NAME, false, &der(SEQ, &[&names]))
}

/// `info`, then its signature by `key`, as a certificate or a certificate request is.
fn signed(info: &[u8], key: &EcdsaKeyPair) -> Result<Vec<u8>, String> {
    let sig = key.sign(&SystemRandom::new(), info).map_err(|e| e.to_string())?;
    Ok(der(SEQ, &[info, &der(SEQ, &[&oid(ECDSA_SHA256)]), &der(0x03, &[&[0], sig.as_ref()])]))
}

fn public_key(key: &EcdsaKeyPair) -> Vec<u8> {
    der(SEQ, &[&der(SEQ, &[&oid(EC_KEY), &oid(P256)]), &der(0x03, &[&[0], key.public_key().as_ref()])])
}

/// A PKCS #10 request for a certificate naming `domains`.
fn csr(domains: &[String], key: &EcdsaKeyPair) -> Result<Vec<u8>, String> {
    let attributes = der(0xA0, &[&der(SEQ, &[&oid(EXTENSION_REQUEST), &der(SET, &[&der(SEQ, &[&alt_names(domains)])])])]);
    signed(&der(SEQ, &[&[0x02, 0x01, 0x00], &name(&domains[0]), &public_key(key), &attributes]), key)
}

/// The self-signed certificate that answers a TLS-ALPN-01 challenge for `domain` (RFC 8737 §3).
fn challenge_cert(domain: &str, key_authorization: &str) -> Result<Arc<CertifiedKey>, String> {
    let pkcs8 = generate(&ECDSA_P256_SHA256_ASN1_SIGNING)?;
    let key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &pkcs8).map_err(|e| e.to_string())?;
    let digest = digest::digest(&digest::SHA256, key_authorization.as_bytes());
    let extensions = der(0xA3, &[&der(SEQ, &[&alt_names(&[domain.to_owned()]), &extension(ACME_IDENTIFIER, true, &der(OCTETS, &[digest.as_ref()]))])]);
    let validity = der(SEQ, &[&der(0x17, &[b"200101000000Z"]), &der(0x17, &[b"491231235959Z"])]);
    let tbs = der(SEQ, &[&der(0xA0, &[&[0x02, 0x01, 0x02]]), &[0x02, 0x01, 0x01], &der(SEQ, &[&oid(ECDSA_SHA256)]), &name(domain), &validity, &name(domain), &public_key(&key), &extensions]);
    let cert = signed(&tbs, &key)?;
    let signer = any_supported_type(&PrivateKeyDer::Pkcs8(pkcs8.into())).map_err(|e| e.to_string())?;
    Ok(Arc::new(CertifiedKey::new(vec![CertificateDer::from(cert)], signer)))
}

/// What a certificate says about itself.
struct Info {
    names: Vec<String>,
    issuer: String,
    not_before: i64,
    not_after: i64,
}

impl Info {
    /// When a third of its lifetime is left.
    fn renews(&self) -> i64 {
        self.not_after - (self.not_after - self.not_before) / 3
    }

    fn json(&self) -> Value {
        json!({"names": self.names, "issuer": self.issuer, "not_before": self.not_before, "not_after": self.not_after})
    }
}

/// The DER elements in a run of them, as tags and contents.
struct Der<'a>(&'a [u8]);

impl<'a> Iterator for Der<'a> {
    type Item = (u8, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (&tag, b) = self.0.split_first()?;
        let (&first, mut b) = b.split_first()?;
        let len = if first < 0x80 {
            first as usize
        } else {
            let n = (first & 0x7F) as usize;
            if n > 4 || b.len() < n {
                return None;
            }
            let len = b[..n].iter().fold(0, |a, &x| a << 8 | x as usize);
            b = &b[n..];
            len
        };
        let (contents, rest) = b.split_at_checked(len)?;
        self.0 = rest;
        Some((tag, contents))
    }
}

fn info(cert: &[u8]) -> Option<Info> {
    let (_, cert) = Der(cert).next()?;
    let (_, tbs) = Der(cert).next()?;
    let mut fields = Der(tbs).skip_while(|(tag, _)| *tag == 0xA0).skip(2);
    let (_, issuer) = fields.next()?;
    let (_, validity) = fields.next()?;
    let mut validity = Der(validity).filter_map(|(tag, t)| time(tag, t));
    let (not_before, not_after) = (validity.next()?, validity.next()?);
    let issuer = Der(issuer).filter_map(|(_, set)| Der(set).next()).find_map(|(_, pair)| {
        let mut pair = Der(pair);
        (pair.next()?.1 == COMMON_NAME).then_some(())?;
        Some(String::from_utf8_lossy(pair.next()?.1).into_owned())
    });
    let names = fields
        .find(|(tag, _)| *tag == 0xA3)
        .and_then(|(_, ext)| Der(ext).next())
        .into_iter()
        .flat_map(|(_, list)| Der(list))
        .filter_map(|(_, ext)| {
            let mut ext = Der(ext);
            (ext.next()?.1 == SUBJECT_ALT_NAME).then_some(())?;
            Der(ext.find(|(tag, _)| *tag == OCTETS)?.1).next()
        })
        .flat_map(|(_, names)| Der(names).filter(|(tag, _)| *tag == 0x82).map(|(_, n)| String::from_utf8_lossy(n).into_owned()))
        .collect();
    Some(Info { names, issuer: issuer.unwrap_or_default(), not_before, not_after })
}

/// A UTCTime or GeneralizedTime, in ms since the epoch.
fn time(tag: u8, t: &[u8]) -> Option<i64> {
    let t = std::str::from_utf8(t).ok()?;
    let t = match tag {
        0x17 => format!("{}{t}", if t < "50" { "20" } else { "19" }),
        0x18 => t.to_owned(),
        _ => return None,
    };
    let n = |at: usize, len: usize| t.get(at..at + len)?.parse::<i64>().ok();
    let days = crate::s3::days_from_civil(n(0, 4)?, n(4, 2)?, n(6, 2)?);
    Some((((days * 24 + n(8, 2)?) * 60 + n(10, 2)?) * 60 + n(12, 2)?) * 1000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_challenge_certificate_reads_back() {
        let cert = challenge_cert("example.org", "token.thumb").unwrap();
        let info = info(cert.cert[0].as_ref()).unwrap();
        assert_eq!(info.names, ["example.org"]);
        assert_eq!(info.issuer, "example.org");
        assert_eq!(info.not_before, crate::s3::days_from_civil(2020, 1, 1) * 86_400_000);
        assert_eq!(info.not_after, (crate::s3::days_from_civil(2050, 1, 1) * 86_400 - 1) * 1000);
    }

    #[test]
    fn long_lengths_encode_and_parse() {
        let big = vec![7u8; 300];
        let encoded = der(OCTETS, &[&big]);
        assert_eq!(&encoded[..4], [OCTETS, 0x82, 0x01, 0x2C]);
        assert_eq!(Der(&encoded).next(), Some((OCTETS, &big[..])));
        assert_eq!(time(0x18, b"20991231235959Z"), Some((crate::s3::days_from_civil(2100, 1, 1) * 86_400 - 1) * 1000));
    }
}
