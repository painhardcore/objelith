//! Single sign-on through OpenID Connect. With `OBJELITH_OIDC_ISSUER` set, STS
//! AssumeRoleWithWebIdentity (`POST /` on the S3 port, as AWS SDKs send it) trades an ID token
//! from that issuer for temporary keys, and the console offers "Sign in with SSO" through the
//! authorization code flow with PKCE, on its own port.
//!
//! A session's IAM policies are the values of the token's `OBJELITH_OIDC_CLAIM` claim (`policy`
//! by default; a string, comma-separated, or an array) that name policies, or else those of
//! `OBJELITH_OIDC_POLICY`. A token naming none gets no keys.
//!
//! Temporary keys are stored nowhere. The session token carries the access key, the subject,
//! the policy names and the expiry under a MAC keyed from the root secret, and the secret key is
//! a MAC of the access key: every node with the same root secret honors them, and changing the
//! root secret revokes them all. Only policy names are carried, so policy changes apply at once.

use std::{
    sync::{Arc, OnceLock, RwLock},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use hmac::{Hmac, KeyInit, Mac};
use hyper::{HeaderMap, Method, Response, StatusCode, Uri, header};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    auth::{self, Credentials, User},
    s3::{Body, S3Error, empty, esc, full, iso8601, unix_ms},
};

/// Session users' ids start with this, so that none is taken for a configured user.
pub const ID_PREFIX: &str = "oidc:";
const TOKEN_HEADER: &str = "x-amz-security-token";
const TOKEN_QUERY: &str = "X-Amz-Security-Token";
/// What AWS allows for AssumeRoleWithWebIdentity.
const MIN_SECS: i64 = 900;
const MAX_SECS: i64 = 12 * 3600;
const DEFAULT_SECS: i64 = 3600;
/// A console session lasts a working day.
const CONSOLE_SECS: i64 = 12 * 3600;
/// Tolerated clock difference with the issuer, for exp and nbf.
const LEEWAY_SECS: i64 = 60;
/// JWKS is fetched again for an unknown key id at most this often.
const REFETCH: Duration = Duration::from_secs(60);
const META_AGE: Duration = Duration::from_secs(3600);
const COOKIE: &str = "objelith_oidc";
const CALLBACK: &str = "/_console/oidc/callback";

type HmacSha256 = Hmac<Sha256>;

#[derive(PartialEq)]
struct Config {
    issuer: String,
    client_id: String,
    client_secret: Option<String>,
    claim: String,
    policies: Vec<String>,
    scopes: String,
    redirect: Option<String>,
}

/// What the issuer publishes: its discovery document and keys, fetched when first needed.
#[derive(Default)]
struct Cache {
    /// With when to read it again.
    meta: Option<(Meta, Instant)>,
    keys: Vec<Value>,
    fetched: Option<Instant>,
}

#[derive(Clone)]
struct Meta {
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

struct Provider {
    cfg: Config,
    cache: tokio::sync::Mutex<Cache>,
}

/// The key that session tokens and secrets are derived with.
static KEY: OnceLock<[u8; 32]> = OnceLock::new();
static PROVIDER: RwLock<Option<Arc<Provider>>> = RwLock::new(None);

/// The `OBJELITH_OIDC_*` settings, as `var` gives them; None while single sign-on is off.
fn config(var: impl Fn(&str) -> Option<String>) -> Result<Option<Config>, String> {
    let var = |n: &str| var(n).filter(|v| !v.is_empty());
    Ok(match var("OBJELITH_OIDC_ISSUER") {
        None => None,
        Some(issuer) => {
            let client_id = var("OBJELITH_OIDC_CLIENT_ID").ok_or("OBJELITH_OIDC_ISSUER needs OBJELITH_OIDC_CLIENT_ID, the audience its ID tokens name")?;
            let uri: Uri = issuer.parse().map_err(|e| format!("OBJELITH_OIDC_ISSUER: {e}"))?;
            if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
                return Err("OBJELITH_OIDC_ISSUER must be an https:// URL".into());
            }
            let list = |v: Option<String>| v.map(|v| v.split(',').map(|p| p.trim().to_owned()).filter(|p| !p.is_empty()).collect()).unwrap_or_default();
            Some(Config {
                issuer,
                client_id,
                client_secret: var("OBJELITH_OIDC_CLIENT_SECRET"),
                claim: var("OBJELITH_OIDC_CLAIM").unwrap_or_else(|| "policy".into()),
                policies: list(var("OBJELITH_OIDC_POLICY")),
                scopes: var("OBJELITH_OIDC_SCOPES").unwrap_or_else(|| "openid profile email".into()),
                redirect: var("OBJELITH_OIDC_REDIRECT_URI"),
            })
        }
    })
}

/// Why these settings would not make a provider, if they would not.
pub fn check(vars: &crate::settings::Vars) -> Result<(), String> {
    config(|n| vars.get(n).cloned()).map(drop)
}

/// Reads the `OBJELITH_OIDC_*` settings; call once at startup.
pub fn init(root_secret: &str) -> Result<(), String> {
    KEY.set(mac(root_secret.as_bytes(), &[b"objelith sts v1"])).map_err(|_| "oidc::init called twice")?;
    config(crate::settings::var)?;
    reload();
    Ok(())
}

/// Makes the provider the current settings name the one sign-ins use. One with the same
/// settings is kept, with the keys it fetched from the issuer.
pub fn reload() {
    let cfg = match config(crate::settings::var) {
        Ok(cfg) => cfg,
        // Settings are checked before they are stored, so only a bad environment gets here, and
        // startup refuses that.
        Err(e) => return warn!("single sign-on settings: {e}"),
    };
    let mut current = PROVIDER.write().expect("provider lock poisoned");
    if current.as_ref().map(|p| &p.cfg) == cfg.as_ref() {
        return;
    }
    match &cfg {
        Some(c) => info!("single sign-on with ID tokens from {} for client {}", c.issuer, c.client_id),
        None if current.is_some() => info!("single sign-on is off"),
        None => {}
    }
    *current = cfg.map(|cfg| Arc::new(Provider { cfg, cache: Default::default() }));
}

fn provider() -> Option<Arc<Provider>> {
    PROVIDER.read().expect("provider lock poisoned").clone()
}

fn mac(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut m = HmacSha256::new_from_slice(key).expect("HMAC takes any key length");
    for p in parts {
        m.update(p);
    }
    m.finalize().into_bytes().into()
}

fn key() -> &'static [u8; 32] {
    KEY.get().expect("oidc::init runs at startup")
}

fn secret_for(access_key: &str) -> String {
    B64.encode(&mac(key(), &[b"secret\0", access_key.as_bytes()])[..30])
}

#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
struct Claims {
    #[serde(rename = "k")]
    access_key: String,
    #[serde(rename = "s")]
    sub: String,
    #[serde(rename = "p")]
    policies: Vec<String>,
    #[serde(rename = "x")]
    expires: i64,
}

/// `payload.mac`, each base64url: the claims as JSON, and their MAC.
fn seal(c: &Claims) -> String {
    let payload = serde_json::to_vec(c).expect("claims serialize");
    format!("{}.{}", B64.encode(&payload), B64.encode(mac(key(), &[b"token\0", &payload])))
}

fn open(token: &str) -> Option<Claims> {
    let (payload, tag) = token.split_once('.')?;
    let payload = B64.decode(payload).ok()?;
    let want = HmacSha256::new_from_slice(key()).expect("any key length").chain_update(b"token\0").chain_update(&payload);
    want.verify_slice(&B64.decode(tag).ok()?).ok()?;
    serde_json::from_slice(&payload).ok()
}

/// A bearer token for an access key until `expires`, as the Iceberg catalog's OAuth2 token
/// endpoint hands out: `key.expires.mac`, the key base64url. It ends early if the key goes or its
/// secret changes.
pub fn bearer(creds: &auth::Credentials, expires: i64) -> String {
    let body = format!("{}.{expires}", B64.encode(&creds.access_key));
    format!("{body}.{}", B64.encode(mac(&bearer_key(creds), &[body.as_bytes()])))
}

fn bearer_key(creds: &auth::Credentials) -> [u8; 32] {
    mac(key(), &[b"bearer\0", creds.secret_key.as_bytes()])
}

/// The user whose access key a bearer token names, if it is ours and not expired at `now`.
pub fn bearer_user<'a>(token: &str, users: &'a auth::Users, now: i64) -> Option<&'a auth::User> {
    let (body, tag) = token.rsplit_once('.')?;
    let (name, expires) = body.split_once('.')?;
    let user = users.get(std::str::from_utf8(&B64.decode(name).ok()?).ok()?)?;
    HmacSha256::new_from_slice(&bearer_key(&user.creds)).ok()?.chain_update(body.as_bytes()).verify_slice(&B64.decode(tag).ok()?).ok()?;
    (expires.parse::<i64>().ok()? > now).then_some(user)
}

pub struct Session {
    pub access_key: String,
    pub secret_key: String,
    pub token: String,
    pub expires: i64,
}

fn mint(sub: &str, policies: Vec<String>, secs: i64, now: i64) -> Session {
    let access_key = format!("OT{}", &uuid::Uuid::new_v4().simple().to_string().to_ascii_uppercase()[..18]);
    let claims = Claims { access_key: access_key.clone(), sub: sub.to_owned(), policies, expires: now + secs };
    Session { secret_key: secret_for(&access_key), token: seal(&claims), access_key, expires: claims.expires }
}

/// The holder of the temporary keys whose session token the request carries, if it carries one.
/// The token must then be signed, as the signature check requires of every x-amz-* header and
/// query parameter.
pub fn session_user(headers: &HeaderMap, raw_query: &str, now: i64) -> Result<Option<User>, S3Error> {
    let from_query;
    let token = match headers.get(TOKEN_HEADER) {
        Some(v) => v.to_str().unwrap_or_default(),
        // As SigV4 presigned URLs name it, or SigV2 ones.
        None if raw_query.contains(TOKEN_QUERY) || raw_query.contains(TOKEN_HEADER) => {
            from_query = auth::decode_query(raw_query).into_iter().find(|(k, _)| k == TOKEN_QUERY || k == TOKEN_HEADER).map(|(_, v)| v).unwrap_or_default();
            &from_query
        }
        None => return Ok(None),
    };
    if token.is_empty() {
        return Ok(None);
    }
    let c = open(token).ok_or_else(|| S3Error::new(StatusCode::BAD_REQUEST, "InvalidToken", "The provided token is malformed or otherwise invalid."))?;
    if now >= c.expires {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "ExpiredToken", "The provided token has expired."));
    }
    Ok(Some(User {
        id: format!("{ID_PREFIX}{}", c.sub),
        email: None,
        creds: Credentials { secret_key: secret_for(&c.access_key), access_key: c.access_key },
        policies: c.policies,
        stored: false,
        disabled: false,
        expires: None,
        limit: None,
        rate: None,
        limits: Default::default(),
    }))
}

fn invalid(msg: impl Into<String>) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidIdentityToken", msg)
}

fn idp_error(msg: impl Into<String>) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "IDPCommunicationError", msg)
}

/// A GET, or a POST of `form`, to the issuer: its JSON answer.
async fn fetch(url: &str, form: Option<String>) -> Result<Value, String> {
    let r = match form {
        Some(f) => crate::http::request(Method::POST, url, &[], Some(("application/x-www-form-urlencoded", f.into_bytes()))).await?,
        None => crate::http::request(Method::GET, url, &[], None).await?,
    };
    if !r.status.is_success() {
        return Err(format!("{url} answered {}: {}", r.status, r.text()));
    }
    r.json().map_err(|e| format!("{url}: {e}"))
}

impl Provider {
    async fn meta(&self) -> Result<Meta, S3Error> {
        let mut cache = self.cache.lock().await;
        let old = match &cache.meta {
            Some((m, until)) if Instant::now() < *until => return Ok(m.clone()),
            old => old.as_ref().map(|(m, _)| m.clone()),
        };
        let (m, good_for) = match (self.discover().await, old) {
            (Ok(m), _) => (m, META_AGE),
            (Err(e), Some(m)) => {
                warn!("cannot read the identity provider's configuration again, so the last one stays: {e}");
                (m, REFETCH)
            }
            (Err(e), None) => return Err(e),
        };
        cache.meta = Some((m.clone(), Instant::now() + good_for));
        Ok(m)
    }

    async fn discover(&self) -> Result<Meta, S3Error> {
        let url = format!("{}/.well-known/openid-configuration", self.cfg.issuer.trim_end_matches('/'));
        let doc = fetch(&url, None).await.map_err(idp_error)?;
        let s = |k: &str| doc[k].as_str().map(str::to_owned).ok_or_else(|| idp_error(format!("{url} has no {k}")));
        // OpenID Connect Discovery 1.0, section 4.3.
        if s("issuer")? != self.cfg.issuer {
            return Err(idp_error(format!("{url} names issuer {}, not OBJELITH_OIDC_ISSUER {}", s("issuer")?, self.cfg.issuer)));
        }
        Ok(Meta { authorization_endpoint: s("authorization_endpoint")?, token_endpoint: s("token_endpoint")?, jwks_uri: s("jwks_uri")? })
    }

    /// The issuer's keys that may have signed with `alg` under `kid`; fetched again, at most once
    /// a minute, when none fits, as after the issuer rotated its keys.
    async fn keys(&self, kid: Option<&str>, alg: &str) -> Result<Vec<Value>, S3Error> {
        let meta = self.meta().await?;
        let fits = |k: &&Value| kid.is_none_or(|kid| k["kid"].as_str() == Some(kid)) && k["alg"].as_str().is_none_or(|a| a == alg) && k["use"].as_str().is_none_or(|u| u == "sig");
        let mut cache = self.cache.lock().await;
        if !cache.keys.iter().any(|k| fits(&k)) && cache.fetched.is_none_or(|t| t.elapsed() >= REFETCH) {
            let set = fetch(&meta.jwks_uri, None).await.map_err(idp_error)?;
            cache.keys = set["keys"].as_array().cloned().unwrap_or_default();
            cache.fetched = Some(Instant::now());
        }
        Ok(cache.keys.iter().filter(fits).cloned().collect())
    }

    /// The claims of an ID token this issuer signed for this client, still valid at `now`.
    async fn verify(&self, token: &str, nonce: Option<&str>, now: i64) -> Result<Value, S3Error> {
        let parts: Vec<&str> = token.trim().split('.').collect();
        let [h, p, s] = parts[..] else { return Err(invalid("The token is not a signed JWT")) };
        let decode = |part: &str| B64.decode(part.trim_end_matches('=')).map_err(|_| invalid("The token is not base64url"));
        let header: Value = serde_json::from_slice(&decode(h)?).map_err(|_| invalid("The token's header is not JSON"))?;
        let alg = header["alg"].as_str().unwrap_or_default();
        let (sig, msg) = (decode(s)?, format!("{h}.{p}"));
        let keys = self.keys(header["kid"].as_str(), alg).await?;
        if !keys.iter().any(|k| signed_by(k, alg, msg.as_bytes(), &sig)) {
            return Err(invalid(format!("The token's signature ({alg}) does not match a key of {}", self.cfg.issuer)));
        }
        let c: Value = serde_json::from_slice(&decode(p)?).map_err(|_| invalid("The token's claims are not JSON"))?;
        check_claims(&c, &self.cfg.issuer, &self.cfg.client_id, nonce, now)?;
        Ok(c)
    }

    /// The policies the claims give, among those `users` knows.
    fn policies(&self, claims: &Value, users: &auth::Users) -> Result<Vec<String>, S3Error> {
        let named: Vec<String> = match &claims[self.cfg.claim.as_str()] {
            Value::String(s) => s.split(',').map(|p| p.trim().to_owned()).collect(),
            Value::Array(a) => a.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect(),
            _ => Vec::new(),
        };
        let known = |names: &[String]| -> Vec<String> { names.iter().filter(|n| users.policies().contains_key(n.as_str())).cloned().collect() };
        let mut got = known(&named);
        if got.is_empty() {
            got = known(&self.cfg.policies);
        }
        if got.is_empty() {
            return Err(S3Error::new(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                format!("The token's {} claim names no IAM policy of this server, and OBJELITH_OIDC_POLICY gives none", self.cfg.claim),
            ));
        }
        Ok(got)
    }
}

fn check_claims(c: &Value, issuer: &str, audience: &str, nonce: Option<&str>, now: i64) -> Result<(), S3Error> {
    if c["iss"].as_str() != Some(issuer) {
        return Err(invalid(format!("The token's issuer is not {issuer}")));
    }
    let aud = match &c["aud"] {
        Value::String(a) => a == audience,
        Value::Array(a) => a.iter().any(|v| v.as_str() == Some(audience)),
        _ => false,
    };
    if !aud {
        return Err(invalid(format!("The token is not for audience {audience}")));
    }
    let exp = c["exp"].as_i64().ok_or_else(|| invalid("The token has no exp"))?;
    if now >= exp + LEEWAY_SECS {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "ExpiredTokenException", "The token has expired"));
    }
    if c["nbf"].as_i64().is_some_and(|nbf| nbf > now + LEEWAY_SECS) {
        return Err(invalid("The token is not valid yet"));
    }
    if c["sub"].as_str().is_none_or(str::is_empty) {
        return Err(invalid("The token has no subject"));
    }
    if nonce.is_some() && c["nonce"].as_str() != nonce {
        return Err(invalid("The token's nonce is not this sign-in's"));
    }
    Ok(())
}

/// Whether the JWK `jwk` verifies `sig` over `msg` with JWS algorithm `alg`. Symmetric and
/// unsigned algorithms are refused: the issuer's public keys are no secret.
fn signed_by(jwk: &Value, alg: &str, msg: &[u8], sig: &[u8]) -> bool {
    use aws_lc_rs::signature::{self as s, RsaPublicKeyComponents, UnparsedPublicKey};
    let b = |k: &str| jwk[k].as_str().and_then(|v| B64.decode(v.trim_end_matches('=')).ok());
    let rsa: Option<&s::RsaParameters> = match alg {
        "RS256" => Some(&s::RSA_PKCS1_2048_8192_SHA256),
        "RS384" => Some(&s::RSA_PKCS1_2048_8192_SHA384),
        "RS512" => Some(&s::RSA_PKCS1_2048_8192_SHA512),
        "PS256" => Some(&s::RSA_PSS_2048_8192_SHA256),
        "PS384" => Some(&s::RSA_PSS_2048_8192_SHA384),
        "PS512" => Some(&s::RSA_PSS_2048_8192_SHA512),
        _ => None,
    };
    if let Some(params) = rsa {
        let (Some(n), Some(e), Some("RSA")) = (b("n"), b("e"), jwk["kty"].as_str()) else { return false };
        return RsaPublicKeyComponents { n: &n[..], e: &e[..] }.verify(params, msg, sig).is_ok();
    }
    let (ec, crv): (&s::EcdsaVerificationAlgorithm, _) = match alg {
        "ES256" => (&s::ECDSA_P256_SHA256_FIXED, "P-256"),
        "ES384" => (&s::ECDSA_P384_SHA384_FIXED, "P-384"),
        _ => return false,
    };
    let (Some(x), Some(y), Some("EC")) = (b("x"), b("y"), jwk["kty"].as_str()) else { return false };
    jwk["crv"].as_str() == Some(crv) && UnparsedPublicKey::new(ec, [&[4u8][..], &x, &y].concat()).verify(msg, sig).is_ok()
}

/// Whether a request is an STS call: an unsigned form POST to `/`, as SDKs send them.
pub fn is_sts(method: &Method, path: &str, headers: &HeaderMap) -> bool {
    method == Method::POST
        && path == "/"
        && !headers.contains_key(header::AUTHORIZATION)
        && headers.get(header::CONTENT_TYPE).is_some_and(|v| v.as_bytes().starts_with(b"application/x-www-form-urlencoded"))
}

/// Answers an STS request: only AssumeRoleWithWebIdentity, which needs no signature.
pub async fn sts(form: &[u8], users: &auth::Users, request_id: &str) -> Result<Response<Body>, S3Error> {
    let params = auth::decode_query(&String::from_utf8_lossy(form).replace('+', "%20"));
    let get = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    match get("Action") {
        Some("AssumeRoleWithWebIdentity") => {}
        Some(a) => return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidAction", format!("objelith's STS offers only AssumeRoleWithWebIdentity, not {a}"))),
        None => return Err(S3Error::new(StatusCode::BAD_REQUEST, "MissingAction", "The form names no Action")),
    }
    let p = provider().ok_or_else(|| S3Error::new(StatusCode::BAD_REQUEST, "InvalidParameterValue", "Single sign-on is off: set OBJELITH_OIDC_ISSUER"))?;
    let token = get("WebIdentityToken").ok_or_else(|| S3Error::new(StatusCode::BAD_REQUEST, "MissingParameter", "WebIdentityToken is required"))?;
    let secs = match get("DurationSeconds") {
        None => DEFAULT_SECS,
        Some(d) => d.parse().ok().filter(|d| (MIN_SECS..=MAX_SECS).contains(d)).ok_or_else(|| {
            S3Error::new(StatusCode::BAD_REQUEST, "ValidationError", format!("DurationSeconds must be {MIN_SECS} to {MAX_SECS}"))
        })?,
    };
    let now = unix_ms() / 1000;
    let claims = p.verify(token, None, now).await?;
    let sub = claims["sub"].as_str().expect("checked by verify");
    let s = mint(sub, p.policies(&claims, users)?, secs, now);
    let user = format!("{ID_PREFIX}{sub}");
    Ok(Response::builder().header(header::CONTENT_TYPE, "text/xml").body(full(format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><SubjectFromWebIdentityToken>{}</SubjectFromWebIdentityToken><Audience>{}</Audience><AssumedRoleUser><Arn>arn:aws:sts:::assumed-role/{}</Arn><AssumedRoleId>{}</AssumedRoleId></AssumedRoleUser><Credentials><AccessKeyId>{}</AccessKeyId><SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken><Expiration>{}</Expiration></Credentials><Provider>{}</Provider></AssumeRoleWithWebIdentityResult><ResponseMetadata><RequestId>{}</RequestId></ResponseMetadata></AssumeRoleWithWebIdentityResponse>"#,
        esc(sub),
        esc(&p.cfg.client_id),
        esc(&user),
        esc(&s.access_key),
        s.access_key,
        s.secret_key,
        s.token,
        iso8601(s.expires * 1000).replacen(".000", "", 1),
        esc(&p.cfg.issuer),
        esc(request_id),
    )))?)
}

/// The console's sign-in pages under `/_console/oidc`: `.json` says whether SSO is on, `/login`
/// sends the browser to the issuer, and the callback trades the code for an ID token and hands
/// the page temporary keys in the URL fragment, which never reaches a server.
pub async fn console(path: &str, query: &str, headers: &HeaderMap, users: &auth::Users) -> Option<Response<Body>> {
    let p = provider();
    let res = match path {
        "/_console/oidc.json" => Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(json!({"enabled": p.is_some()}).to_string())),
        "/_console/oidc/login" | CALLBACK => match p {
            None => Response::builder().status(StatusCode::NOT_FOUND).body(full("Single sign-on is off")),
            Some(p) if path == CALLBACK => {
                let to = match p.callback(query, headers, users).await {
                    Ok((s, sub)) => format!("sso={}", B64.encode(json!({"accessKey": s.access_key, "secretKey": s.secret_key, "sessionToken": s.token, "expires": s.expires, "user": sub}).to_string())),
                    Err(e) => format!("sso-error={}", utf8_percent_encode(&e.message, NON_ALPHANUMERIC)),
                };
                // The cookie has done its job.
                let clear = format!("{COOKIE}=; Path=/_console/oidc; Max-Age=0; HttpOnly; SameSite=Lax");
                Response::builder().status(StatusCode::SEE_OTHER).header(header::LOCATION, format!("/_console/#{to}")).header(header::SET_COOKIE, clear).body(empty())
            }
            Some(p) => match p.login(headers).await {
                Ok((to, cookie)) => Response::builder().status(StatusCode::SEE_OTHER).header(header::LOCATION, to).header(header::SET_COOKIE, cookie).body(empty()),
                Err(e) => Response::builder().status(StatusCode::SEE_OTHER).header(header::LOCATION, format!("/_console/#sso-error={}", utf8_percent_encode(&e.message, NON_ALPHANUMERIC))).body(empty()),
            },
        },
        _ => return None,
    };
    let mut res = res.expect("valid response parts");
    res.headers_mut().insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    res.headers_mut().insert(header::REFERRER_POLICY, header::HeaderValue::from_static("no-referrer"));
    Some(res)
}

/// One sign-in's secrets, kept in a cookie under a MAC between the redirect and the callback.
#[derive(serde::Serialize, serde::Deserialize)]
struct Pending {
    state: String,
    nonce: String,
    verifier: String,
    redirect: String,
    until: i64,
}

fn random() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

impl Provider {
    fn redirect(&self, headers: &HeaderMap) -> Result<String, S3Error> {
        if let Some(r) = &self.cfg.redirect {
            return Ok(r.clone());
        }
        let host = headers.get(header::HOST).and_then(|h| h.to_str().ok()).ok_or_else(|| S3Error::invalid_argument("No Host header"))?;
        let scheme = if crate::policy::SECURE_TRANSPORT.load(std::sync::atomic::Ordering::Relaxed) { "https" } else { "http" };
        Ok(format!("{scheme}://{host}{CALLBACK}"))
    }

    async fn login(&self, headers: &HeaderMap) -> Result<(String, String), S3Error> {
        let meta = self.meta().await?;
        let pending = Pending { state: random(), nonce: random(), verifier: format!("{}{}", random(), random()), redirect: self.redirect(headers)?, until: unix_ms() / 1000 + 600 };
        let challenge = B64.encode(Sha256::digest(pending.verifier.as_bytes()));
        let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
        let to = format!(
            "{}{}response_type=code&client_id={}&redirect_uri={}&scope={}&state={}&nonce={}&code_challenge={challenge}&code_challenge_method=S256",
            meta.authorization_endpoint,
            if meta.authorization_endpoint.contains('?') { '&' } else { '?' },
            enc(&self.cfg.client_id),
            enc(&pending.redirect),
            enc(&self.cfg.scopes),
            pending.state,
            pending.nonce,
        );
        let payload = serde_json::to_vec(&pending).expect("serializes");
        let value = format!("{}.{}", B64.encode(&payload), B64.encode(mac(key(), &[b"pending\0", &payload])));
        let secure = if pending.redirect.starts_with("https://") { "; Secure" } else { "" };
        Ok((to, format!("{COOKIE}={value}; Path=/_console/oidc; Max-Age=600; HttpOnly; SameSite=Lax{secure}")))
    }

    /// The session, and whom the token named.
    async fn callback(&self, query: &str, headers: &HeaderMap, users: &auth::Users) -> Result<(Session, String), S3Error> {
        let q = auth::decode_query(query);
        let get = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        if let Some(e) = get("error") {
            return Err(invalid(format!("The identity provider refused: {e} {}", get("error_description").unwrap_or_default())));
        }
        let cookie = headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(';'))
            .find_map(|c| c.trim().strip_prefix(COOKIE).and_then(|c| c.strip_prefix('=')))
            .ok_or_else(|| invalid("This sign-in did not start here, or took over 10 minutes: try again"))?;
        let now = unix_ms() / 1000;
        let pending: Pending = cookie
            .split_once('.')
            .and_then(|(p, t)| {
                let p = B64.decode(p).ok()?;
                HmacSha256::new_from_slice(key()).ok()?.chain_update(b"pending\0").chain_update(&p).verify_slice(&B64.decode(t).ok()?).ok()?;
                serde_json::from_slice(&p).ok()
            })
            .filter(|p: &Pending| p.until > now && get("state") == Some(p.state.as_str()))
            .ok_or_else(|| invalid("This sign-in's state does not match: try again"))?;
        let code = get("code").ok_or_else(|| invalid("The identity provider sent no code"))?;
        let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
        let mut form = format!(
            "grant_type=authorization_code&code={}&redirect_uri={}&client_id={}&code_verifier={}",
            enc(code),
            enc(&pending.redirect),
            enc(&self.cfg.client_id),
            pending.verifier
        );
        if let Some(secret) = &self.cfg.client_secret {
            form += &format!("&client_secret={}", enc(secret));
        }
        let answer = fetch(&self.meta().await?.token_endpoint, Some(form)).await.map_err(idp_error)?;
        let id_token = answer["id_token"].as_str().ok_or_else(|| idp_error("The token endpoint sent no id_token"))?;
        let claims = self.verify(id_token, Some(&pending.nonce), now).await?;
        let sub = claims["sub"].as_str().expect("checked by verify");
        Ok((mint(sub, self.policies(&claims, users)?, CONSOLE_SECS, now), sub.to_owned()))
    }
}

/// Tests share one process, where the key can be set only once.
#[cfg(test)]
pub(crate) fn init_key() {
    let _ = KEY.set([7; 32]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::{rand::SystemRandom, rsa::KeySize, signature::{self as s, KeyPair}};

    #[test]
    fn sessions_round_trip_and_refuse_tampering() {
        init_key();
        let s = mint("alice", vec!["readonly".into()], 900, 1000);
        let mut h = HeaderMap::new();
        h.insert(TOKEN_HEADER, s.token.parse().unwrap());
        let u = session_user(&h, "", 1000).unwrap().unwrap();
        assert_eq!((u.id.as_str(), u.creds.access_key.as_str(), u.creds.secret_key.as_str(), u.policies.as_slice()), ("oidc:alice", s.access_key.as_str(), s.secret_key.as_str(), &["readonly".to_owned()][..]));
        assert_eq!(session_user(&h, "", 1900).err().unwrap().code, "ExpiredToken");
        // A token whose claims changed, such as to more policies, no longer matches its MAC.
        let (_, tag) = s.token.split_once('.').unwrap();
        let forged = Claims { access_key: s.access_key.clone(), sub: "alice".into(), policies: vec!["readwrite".into()], expires: 1900 };
        h.insert(TOKEN_HEADER, format!("{}.{tag}", B64.encode(serde_json::to_vec(&forged).unwrap())).parse().unwrap());
        assert_eq!(session_user(&h, "", 1000).err().unwrap().code, "InvalidToken");
        // From a presigned URL's query, and none without a token.
        let q = format!("X-Amz-Credential=x&{TOKEN_QUERY}={}", utf8_percent_encode(&s.token, NON_ALPHANUMERIC));
        assert!(session_user(&HeaderMap::new(), &q, 1000).unwrap().is_some());
        assert!(session_user(&HeaderMap::new(), "a=b", 1000).unwrap().is_none());
    }

    #[tokio::test]
    async fn an_unreachable_provider_does_not_end_what_is_known_of_it() {
        let text = |s: &str| s.to_owned();
        let cfg = Config { issuer: text("http://127.0.0.1:1"), client_id: text("c"), client_secret: None, claim: text("g"), policies: vec![], scopes: text("openid"), redirect: None };
        let p = Provider { cfg, cache: Default::default() };
        assert!(p.meta().await.is_err());
        let known = Meta { authorization_endpoint: text("a"), token_endpoint: text("t"), jwks_uri: text("j") };
        p.cache.lock().await.meta = Some((known, Instant::now()));
        assert_eq!(p.meta().await.unwrap().jwks_uri, "j");
    }

    #[test]
    fn bearer_tokens_name_their_user_until_they_expire() {
        init_key();
        let creds = |secret: &str| auth::Credentials { access_key: "alice.x".into(), secret_key: secret.into() };
        let users = |secret| auth::Users::load(creds(secret), None).unwrap();
        let (now, later) = (users("secret"), users("changed"));
        let t = bearer(&creds("secret"), 2000);
        assert_eq!(bearer_user(&t, &now, 1999).unwrap().creds.access_key, "alice.x");
        assert!(bearer_user(&t, &now, 2000).is_none());
        assert!(bearer_user(&t, &later, 1999).is_none(), "the secret changed");
        let (body, tag) = t.rsplit_once('.').unwrap();
        assert!(bearer_user(&format!("{}.{tag}", body.replace("2000", "9000")), &now, 1000).is_none(), "a longer life is not ours");
    }

    #[test]
    fn signatures_verify_against_jwks() {
        let rng = SystemRandom::new();
        let msg = b"header.payload";
        let ec = s::EcdsaKeyPair::generate(&s::ECDSA_P256_SHA256_FIXED_SIGNING).unwrap();
        let point = ec.public_key().as_ref();
        let ec_jwk = json!({"kty": "EC", "crv": "P-256", "x": B64.encode(&point[1..33]), "y": B64.encode(&point[33..])});
        let sig = ec.sign(&rng, msg).unwrap();
        assert!(signed_by(&ec_jwk, "ES256", msg, sig.as_ref()));
        assert!(!signed_by(&ec_jwk, "ES256", b"header.other", sig.as_ref()));
        assert!(!signed_by(&ec_jwk, "ES384", msg, sig.as_ref()));

        let rsa = s::RsaKeyPair::generate(KeySize::Rsa2048).unwrap();
        let public = rsa.public_key();
        let n = public.modulus().big_endian_without_leading_zero().to_vec();
        let rsa_jwk = json!({"kty": "RSA", "n": B64.encode(n), "e": B64.encode(public.exponent().big_endian_without_leading_zero())});
        let mut sig = vec![0; rsa.public_modulus_len()];
        rsa.sign(&s::RSA_PKCS1_SHA256, &rng, msg, &mut sig).unwrap();
        assert!(signed_by(&rsa_jwk, "RS256", msg, &sig));
        assert!(!signed_by(&rsa_jwk, "RS512", msg, &sig));
        assert!(!signed_by(&ec_jwk, "RS256", msg, &sig), "an EC key is no RSA key");
        // Never a MAC keyed with a public key.
        assert!(!signed_by(&json!({"kty": "oct", "k": "a2V5"}), "HS256", msg, &sig));
        assert!(!signed_by(&rsa_jwk, "none", msg, b""));
    }

    #[test]
    fn claims_must_name_issuer_audience_and_be_current() {
        let ok = json!({"iss": "https://idp", "aud": ["x", "client"], "exp": 2000, "sub": "alice", "nonce": "n"});
        assert!(check_claims(&ok, "https://idp", "client", Some("n"), 1000).is_ok());
        assert!(check_claims(&ok, "https://idp", "client", None, 2059).is_ok(), "leeway for clock difference");
        assert_eq!(check_claims(&ok, "https://idp", "client", None, 2060).unwrap_err().code, "ExpiredTokenException");
        assert!(check_claims(&ok, "https://other", "client", None, 1000).is_err());
        assert!(check_claims(&ok, "https://idp", "other", None, 1000).is_err());
        assert!(check_claims(&ok, "https://idp", "client", Some("m"), 1000).is_err());
        let mut late = ok.clone();
        late["nbf"] = json!(1100);
        assert!(check_claims(&late, "https://idp", "client", None, 1000).is_err());
        let mut nobody = ok.clone();
        nobody["sub"] = json!("");
        assert!(check_claims(&nobody, "https://idp", "client", None, 1000).is_err());
    }

    #[test]
    fn sts_requests_are_unsigned_form_posts_to_the_root() {
        let mut h = HeaderMap::new();
        h.insert(header::CONTENT_TYPE, "application/x-www-form-urlencoded; charset=utf-8".parse().unwrap());
        assert!(is_sts(&Method::POST, "/", &h));
        assert!(!is_sts(&Method::POST, "/bucket", &h) && !is_sts(&Method::GET, "/", &h));
        h.insert(header::AUTHORIZATION, "AWS4-HMAC-SHA256 ...".parse().unwrap());
        assert!(!is_sts(&Method::POST, "/", &h));
    }
}
