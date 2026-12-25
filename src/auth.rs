//! AWS Signature Version 4: request authentication and aws-chunked payload decoding.

use base64::Engine;
use bytes::{Buf, Bytes, BytesMut};
use hmac::{Hmac, KeyInit, Mac};
use http_body_util::{BodyExt, combinators::UnsyncBoxBody};
use hyper::{HeaderMap, StatusCode, header::{self, AsHeaderName, HeaderName, HeaderValue}};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, percent_encode};
use sha2::{Digest, Sha256};

use std::{collections::{BTreeMap, HashMap}, sync::Arc};

use crate::{
    checksum::{Algo, Checksum, Hasher},
    policy::{self, Policy},
    s3::{S3Error, days_from_civil},
    store::{Iam, IamGroup},
};

type HmacSha256 = Hmac<Sha256>;

/// RFC 3986 unreserved characters stay as-is; everything else is %XX.
pub const STRICT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');
pub const PATH: &AsciiSet = &STRICT.remove(b'/');

const H_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
const H_AMZ_CONTENT_SHA256: HeaderName = HeaderName::from_static("x-amz-content-sha256");
const H_AMZ_DECODED_CONTENT_LENGTH: HeaderName = HeaderName::from_static("x-amz-decoded-content-length");
const H_AMZ_TRAILER: HeaderName = HeaderName::from_static("x-amz-trailer");
const H_AMZ_SDK_CHECKSUM_ALGO: HeaderName = HeaderName::from_static("x-amz-sdk-checksum-algorithm");

const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const MAX_SKEW_SECS: i64 = 15 * 60;
const MAX_PRESIGN_SECS: i64 = 7 * 24 * 3600;
/// A signed chunk is held whole until its signature is checked.
const MAX_CHUNK: usize = 16 << 20;
/// The most bytes of trailers after the final chunk: a checksum and a signature need ~200.
const MAX_TRAILERS: usize = 16 << 10;

#[derive(serde::Deserialize, Clone)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
}

/// The id of the root user, whose keys are `OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY`.
/// Root may do anything to any bucket.
pub const ROOT: &str = "objelith";

#[derive(serde::Deserialize, Clone)]
pub struct User {
    /// Shown as the canonical user id and display name, and named in ACL grants and policies.
    pub id: String,
    /// Lets ACLs grant to the user by email address.
    #[serde(default)]
    pub email: Option<String>,
    #[serde(flatten)]
    pub creds: Credentials,
    /// Names of the IAM policies attached. With any, they decide what the user may do.
    #[serde(default)]
    pub policies: Vec<String>,
    /// Added through the admin API, rather than at startup.
    #[serde(skip)]
    pub stored: bool,
    /// Turned off through the admin API: its keys don't work.
    #[serde(skip)]
    pub disabled: bool,
    /// When these keys stop working, in Unix milliseconds.
    #[serde(skip)]
    pub expires: Option<i64>,
    /// For a key limited to some of its user's policies, those policies.
    #[serde(skip)]
    pub limit: Option<Vec<String>>,
    /// Requests per second this key may make to the cluster.
    #[serde(default)]
    pub rate: Option<u32>,
    #[serde(default)]
    pub limits: crate::rate::Limits,
}

impl User {
    pub fn is_root(&self) -> bool {
        self.id == ROOT
    }
}

#[derive(Clone)]
pub struct Users {
    users: Arc<Vec<User>>,
    /// Users' extra access keys, each as a copy of its user with that key's credentials.
    keys: Arc<Vec<User>>,
    /// Index from access_key -> (is_extra_key, index) for O(1) lookup.
    by_access_key: Arc<HashMap<String, (bool, usize)>>,
    /// Index from user id -> index in `users` for O(1) lookup.
    by_user_id: Arc<HashMap<String, usize>>,
    groups: Arc<Vec<IamGroup>>,
    policies: Arc<BTreeMap<String, Policy>>,
    /// The holder of temporary keys making this request, known to this copy only.
    session: Option<User>,
}

impl Users {
    /// The root user, then those of the users file, a JSON array of
    /// `{"id": .., "access_key": .., "secret_key": .., "email": .., "policies": [..], "rate": ..}`
    /// objects (email, policies and rate optional), if `file` is given.
    pub fn load(root: Credentials, file: Option<&str>) -> Result<Users, String> {
        let mut users = vec![User { id: ROOT.into(), email: None, creds: root, policies: Vec::new(), stored: false, disabled: false, expires: None, limit: None, rate: None, limits: Default::default() }];
        if let Some(path) = file {
            let text = std::fs::read_to_string(path).map_err(|e| format!("reading {path}: {e}"))?;
            let more: Vec<User> = serde_json::from_str(&text).map_err(|e| format!("parsing {path}: {e}"))?;
            users.extend(more);
        }
        Users::new(users, Iam::default())
    }

    pub fn with_stored(&self, stored: Iam) -> Result<Users, String> {
        let mut all: Vec<User> = self.users.iter().filter(|u| !u.stored).cloned().collect();
        all.extend(stored.users.iter().map(|u| User { id: u.id.clone(), email: u.email.clone(), creds: Credentials { access_key: u.access_key.clone(), secret_key: u.secret_key.clone() }, policies: u.policies.clone(), stored: true, disabled: u.disabled, expires: None, limit: None, rate: u.rate, limits: u.limits }));
        Users::new(all, stored)
    }

    fn new(users: Vec<User>, stored: Iam) -> Result<Users, String> {
        let mut policies = BTreeMap::new();
        for (name, raw) in policy::BUILTIN.iter().map(|(n, r)| (n.to_string(), r.to_string())).chain(stored.policies) {
            let parsed = policy::parse_stored_identity(&raw).map_err(|e| format!("policy {name}: {}", e.message))?;
            policies.insert(name, parsed);
        }
        for (i, u) in users.iter().enumerate() {
            if u.id.is_empty() || u.creds.access_key.is_empty() || u.creds.secret_key.is_empty() {
                return Err(format!("user {} needs an id, an access key and a secret key", i));
            }
            if users[..i].iter().any(|o| o.id == u.id || o.creds.access_key == u.creds.access_key) {
                return Err(format!("user {} repeats an id or access key", u.id));
            }
            if u.id.starts_with(crate::oidc::ID_PREFIX) {
                return Err(format!("user {}: ids starting with {} name single sign-on sessions", u.id, crate::oidc::ID_PREFIX));
            }
            if u.is_root() && !u.policies.is_empty() {
                return Err(format!("user {ROOT} is root and takes no policies"));
            }
            if let Some(p) = u.policies.iter().find(|p| !policies.contains_key(*p)) {
                return Err(format!("user {} has an unknown policy {p}", u.id));
            }
        }
        let mut keys = Vec::new();
        for u in &stored.users {
            for k in &u.keys {
                if users.iter().chain(&keys).any(|o: &User| o.creds.access_key == k.access_key) {
                    return Err(format!("user {} repeats access key {}", u.id, k.access_key));
                }
                let mut user = users.iter().find(|o| o.id == u.id).expect("every stored user is in users").clone();
                user.creds = Credentials { access_key: k.access_key.clone(), secret_key: k.secret_key.clone() };
                user.expires = k.expires;
                user.limit = k.policies.clone();
                user.rate = k.rate;
                user.limits = k.limits;
                keys.push(user);
            }
        }
        // A group may name a user since removed from the users file: it then gives that id nothing.
        for g in &stored.groups {
            if let Some(p) = g.policies.iter().find(|p| !policies.contains_key(*p)) {
                return Err(format!("group {} has an unknown policy {p}", g.name));
            }
        }
        let mut by_access_key = HashMap::with_capacity(users.len() + keys.len());
        let mut by_user_id = HashMap::with_capacity(users.len());
        for (i, u) in users.iter().enumerate() {
            by_access_key.insert(u.creds.access_key.clone(), (false, i));
            by_user_id.insert(u.id.clone(), i);
        }
        for (i, u) in keys.iter().enumerate() {
            by_access_key.insert(u.creds.access_key.clone(), (true, i));
        }
        Ok(Users {
            users: Arc::new(users),
            keys: Arc::new(keys),
            by_access_key: Arc::new(by_access_key),
            by_user_id: Arc::new(by_user_id),
            groups: Arc::new(stored.groups),
            policies: Arc::new(policies),
            session: None,
        })
    }

    /// The names of the policies that decide what user `id` may do: its own and its groups'.
    pub fn policy_names<'a>(&'a self, u: &'a User) -> impl Iterator<Item = &'a String> {
        let groups = self.groups.iter().filter(|g| g.members.contains(&u.id) && !u.is_root());
        u.policies.iter().chain(groups.flat_map(|g| &g.policies))
    }

    pub fn groups(&self) -> &[IamGroup] {
        &self.groups
    }

    /// These users and `session`, a holder of temporary keys, for one request.
    pub fn with_session(&self, session: User) -> Users {
        Users { session: Some(session), ..self.clone() }
    }

    /// For a request signed with a key limited to some of its user's policies: these users with
    /// that key standing in for its user, so the limit applies wherever the user is looked up.
    pub fn signed_with(&self, user: &User) -> Option<Users> {
        user.limit.is_some().then(|| self.with_session(user.clone()))
    }

    pub fn all(&self) -> &[User] {
        &self.users
    }

    pub fn policies(&self) -> &BTreeMap<String, Policy> {
        &self.policies
    }

    /// The policies that decide what `id` may do; None for a user without any, who owns its
    /// buckets. A limited key with none of its policies left gets an empty list, which allows
    /// nothing, rather than None.
    pub fn identity(&self, id: &str) -> Option<Vec<&Policy>> {
        let u = self.by_id(id)?;
        let kept = |p: &&String| u.limit.as_ref().is_none_or(|l| l.contains(p));
        let found: Vec<&Policy> = self.policy_names(u).filter(kept).filter_map(|p| self.policies.get(p)).collect();
        (!found.is_empty() || u.limit.is_some()).then_some(found)
    }

    pub fn account<'a>(&self, id: &'a str) -> &'a str {
        // Single sign-on sessions always have policies, also on requests other than their own.
        if id == ROOT || id.starts_with(crate::oidc::ID_PREFIX) || self.by_id(id).is_some_and(|u| self.policy_names(u).next().is_some()) { ROOT } else { id }
    }

    /// The user whose keys these are, unless turned off or expired.
    pub fn get(&self, access_key: &str) -> Option<&User> {
        let user = if let Some(s) = &self.session
            && s.creds.access_key == access_key
        {
            s
        } else {
            let &(extra, idx) = self.by_access_key.get(access_key)?;
            if extra { &self.keys[idx] } else { &self.users[idx] }
        };
        (!user.disabled && user.expires.is_none_or(|t| t > crate::s3::unix_ms())).then_some(user)
    }

    pub fn by_id(&self, id: &str) -> Option<&User> {
        if let Some(s) = &self.session
            && s.id == id
        {
            return Some(s);
        }
        self.by_user_id.get(id).map(|&i| &self.users[i])
    }

    pub fn by_email(&self, email: &str) -> Option<&User> {
        self.users.iter().find(|u| u.email.as_deref().is_some_and(|e| e.eq_ignore_ascii_case(email)))
    }
}

/// How the request body is protected, as declared by `x-amz-content-sha256`.
pub enum Mode {
    Unsigned,
    Sha256([u8; 32]),
    Chunked(Box<ChunkSigner>),
    UnsignedTrailer,
}

pub struct ChunkSigner {
    key: [u8; 32],
    /// Pre-initialized HMAC-SHA256 state for `key` (ipad+opad already compressed), cloned per chunk.
    base_mac: HmacSha256,
    amz_date: String,
    scope: String,
    prev: String,
    trailer: bool,
}

impl ChunkSigner {
    fn verify(&mut self, sig: Option<&str>, data: &[u8]) -> Result<(), S3Error> {
        let sig = sig.ok_or_else(mismatch)?;
        let mut sig_bytes = [0u8; 32];
        if !crate::hex::decode_to_slice(sig, &mut sig_bytes) {
            return Err(mismatch());
        }
        let mut data_hex = [0u8; 64];
        let mut mac = self.base_mac.clone();
        mac.update(b"AWS4-HMAC-SHA256-PAYLOAD\n");
        mac.update(self.amz_date.as_bytes());
        mac.update(b"\n");
        mac.update(self.scope.as_bytes());
        mac.update(b"\n");
        mac.update(self.prev.as_bytes());
        mac.update(b"\n");
        mac.update(EMPTY_SHA256.as_bytes());
        mac.update(b"\n");
        mac.update(sha256_hex(data, &mut data_hex).as_bytes());
        mac.verify_slice(&sig_bytes).map_err(|_| mismatch())?;
        self.prev.clear();
        self.prev.push_str(sig);
        Ok(())
    }

    /// Checks the `x-amz-trailer-signature` line of `trailers` against the other lines, chained
    /// to the final chunk's signature.
    fn verify_trailer(&self, trailers: &str) -> Result<(), S3Error> {
        let (mut canonical, mut sig) = (String::new(), None);
        for (name, value) in trailers.lines().filter(|l| !l.trim().is_empty()).map(|l| l.split_once(':').ok_or_else(malformed_trailer)).collect::<Result<Vec<_>, _>>()? {
            let name = name.trim().to_ascii_lowercase();
            match name.as_str() {
                "x-amz-trailer-signature" => sig = Some(value.trim()),
                _ => canonical += &format!("{name}:{}\n", value.trim()),
            }
        }
        let sts = format!("AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{}\n{}", self.amz_date, self.scope, self.prev, crate::hex::encode(Sha256::digest(canonical)));
        check_mac(&self.key, &sts, sig.ok_or_else(mismatch)?)
    }
}

fn malformed_trailer() -> S3Error {
    S3Error::new(
        StatusCode::BAD_REQUEST,
        "MalformedTrailerError",
        "The request contained trailing data that was not well-formed or did not conform to our published schema.",
    )
}

pub(crate) fn mismatch() -> S3Error {
    S3Error::new(
        StatusCode::FORBIDDEN,
        "SignatureDoesNotMatch",
        "The request signature we calculated does not match the signature you provided.",
    )
}

fn denied(msg: &str) -> S3Error {
    S3Error::new(StatusCode::FORBIDDEN, "AccessDenied", msg)
}

fn malformed_auth(msg: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "AuthorizationHeaderMalformed", msg)
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) fn hmac(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(msg);
    mac.finalize().into_bytes().into()
}

/// Constant-time comparison of a hex signature against HMAC(key, msg).
pub(crate) fn check_mac(key: &[u8], msg: &str, sig_hex: &str) -> Result<(), S3Error> {
    let mut sig = [0; 32];
    if !crate::hex::decode_to_slice(sig_hex, &mut sig) {
        return Err(mismatch());
    }
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(msg.as_bytes());
    mac.verify_slice(&sig).map_err(|_| mismatch())
}

/// For signature version 2. Compares in constant time.
pub(crate) fn check_mac_sha1(secret: &str, msg: &str, sig: &[u8]) -> Result<(), S3Error> {
    let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, secret.as_bytes());
    aws_lc_rs::hmac::verify(&key, msg.as_bytes(), sig).map_err(|_| mismatch())
}

fn sha256_hex(data: impl AsRef<[u8]>, out: &mut [u8; 64]) -> &str {
    crate::hex::encode_to_slice(&Sha256::digest(data), out);
    std::str::from_utf8(out).expect("hex digits are ASCII")
}

struct CachedSigningKey {
    secret: String,
    date: String,
    region: String,
    key: [u8; 32],
    mac: HmacSha256,
}

/// Returns the daily SigV4 signing key and its pre-initialized `HmacSha256` state (ipad+opad
/// already compressed), cached per thread to eliminate 2 SHA-256 compressions per request.
fn signing_key_mac(secret: &str, date: &str, region: &str) -> ([u8; 32], HmacSha256) {
    thread_local! {
        static LAST: std::cell::RefCell<Option<CachedSigningKey>> = const { std::cell::RefCell::new(None) };
    }
    LAST.with_borrow_mut(|slot| {
        if let Some(c) = slot
            && c.secret == secret
            && c.date == date
            && c.region == region
        {
            return (c.key, c.mac.clone());
        }
        let mut k0 = [0u8; 132];
        let k = if secret.len() <= 128 {
            k0[..4].copy_from_slice(b"AWS4");
            k0[4..4 + secret.len()].copy_from_slice(secret.as_bytes());
            hmac(&k0[..4 + secret.len()], date.as_bytes())
        } else {
            hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes())
        };
        let k = hmac(&k, region.as_bytes());
        let k = hmac(&k, b"s3");
        let key = hmac(&k, b"aws4_request");
        let mac = HmacSha256::new_from_slice(&key).expect("HMAC accepts keys of any length");
        *slot = Some(CachedSigningKey { secret: secret.to_owned(), date: date.to_owned(), region: region.to_owned(), key, mac: mac.clone() });
        (key, mac)
    })
}

pub(crate) fn signing_key(secret: &str, date: &str, region: &str) -> [u8; 32] {
    signing_key_mac(secret, date, region).0
}

#[inline]
fn parse_digits2(b: &[u8], i: usize) -> Option<i64> {
    let d0 = b[i].wrapping_sub(b'0');
    let d1 = b[i + 1].wrapping_sub(b'0');
    if d0 <= 9 && d1 <= 9 { Some(i64::from(d0) * 10 + i64::from(d1)) } else { None }
}

#[inline]
fn parse_digits4(b: &[u8], i: usize) -> Option<i64> {
    Some(parse_digits2(b, i)? * 100 + parse_digits2(b, i + 2)?)
}

fn parse_amz_date(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let hh = parse_digits2(b, 9)?;
    let mm = parse_digits2(b, 11)?;
    let ss = parse_digits2(b, 13)?;
    thread_local! {
        static DAY_CACHE: std::cell::Cell<([u8; 8], i64)> = const { std::cell::Cell::new(([0; 8], 0)) };
    }
    let day_bytes: [u8; 8] = b[..8].try_into().ok()?;
    let (cached_day, cached_epoch) = DAY_CACHE.get();
    let day_secs = if day_bytes == cached_day && cached_day[0] != 0 {
        cached_epoch
    } else {
        let y = parse_digits4(b, 0)?;
        let m = parse_digits2(b, 4)?;
        let d = parse_digits2(b, 6)?;
        let secs = days_from_civil(y, m, d) * 86_400;
        DAY_CACHE.set((day_bytes, secs));
        secs
    };
    Some(day_secs + hh * 3600 + mm * 60 + ss)
}

pub fn decode_query(raw: &str) -> Vec<(String, String)> {
    let dec = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
    raw.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (dec(k), dec(v))
        })
        .collect()
}

/// Fast path for canonical URI: true when `path` has no `%` escapes and every byte is already
/// unreserved in [`PATH`] (`A-Z`, `a-z`, `0-9`, `-`, `.`, `_`, `~`, `/`).
#[inline]
fn is_canonical_path(path: &str) -> bool {
    path.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'.' | b'_' | b'~'))
}

/// Fast path for canonical header value: printable ASCII with no whitespace at all.
#[inline]
fn is_plain_header_value(v: &[u8]) -> bool {
    v.iter().all(|&b| b > b' ' && b < 0x7f)
}

/// Authenticates a request (header or presigned-URL form) and returns how its body must be read.
/// `None` for an anonymous request, one that carries no signature at all.
pub fn verify<'a>(
    users: &'a Users,
    method: &str,
    path: &str,
    query: &str,
    headers: &HeaderMap,
    now: i64,
) -> Result<Option<(Mode, &'a User)>, S3Error> {
    let pairs = if query.is_empty() { Vec::new() } else { decode_query(query) };
    let q = |k: &str| pairs.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let h_name = |k: &HeaderName| headers.get(k).and_then(|v| v.to_str().ok());

    let (credential, signed_headers, signature, amz_date, payload_hash);
    if let Some(auth) = h_name(&header::AUTHORIZATION) {
        if let Some(rest) = auth.strip_prefix("AWS4-HMAC-SHA256 ") {
            let (mut c, mut s, mut g) = (None, None, None);
            for part in rest.as_bytes().split(|&b| b == b',') {
                let mut p = part;
                while let Some(&b) = p.first() {
                    if b.is_ascii_whitespace() { p = &p[1..]; } else { break; }
                }
                while let Some(&b) = p.last() {
                    if b.is_ascii_whitespace() { p = &p[..p.len() - 1]; } else { break; }
                }
                if let Some(eq) = p.iter().position(|&b| b == b'=') {
                    let k = &p[..eq];
                    // SAFETY: `p` is a subslice of valid UTF-8 `rest` split on ASCII bytes.
                    let v = std::str::from_utf8(&p[eq + 1..]).expect("ASCII split preserves UTF-8");
                    match k {
                        b"Credential" => c = Some(v),
                        b"SignedHeaders" => s = Some(v),
                        b"Signature" => g = Some(v),
                        _ => {}
                    }
                }
            }
            let missing = || malformed_auth("Authorization header is missing a field");
            (credential, signed_headers, signature) = (c.ok_or_else(missing)?, s.ok_or_else(missing)?, g.ok_or_else(missing)?);
            amz_date = h_name(&H_AMZ_DATE).ok_or_else(|| denied("Missing x-amz-date header"))?;
            payload_hash = h_name(&H_AMZ_CONTENT_SHA256).ok_or_else(|| {
                S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", "Missing x-amz-content-sha256 header")
            })?;
            let t = parse_amz_date(amz_date).ok_or_else(|| denied("Invalid x-amz-date"))?;
            if (now - t).abs() > MAX_SKEW_SECS {
                return Err(S3Error::new(
                    StatusCode::FORBIDDEN,
                    "RequestTimeTooSkewed",
                    "The difference between the request time and the server's time is too large.",
                ));
            }
        } else if let Some(v2) = auth.strip_prefix("AWS ") {
            let (key, sig) = v2.split_once(':').ok_or_else(|| malformed_auth("Authorization must be AWS <key>:<signature>"))?;
            // RFC 1123 dates; some clients write the zone as +0000.
            let parse = |d: &str| httpdate::parse_http_date(&d.replace("+0000", "GMT")).ok();
            let date = h_name(&H_AMZ_DATE).or(h_name(&header::DATE)).and_then(parse).ok_or_else(|| denied("Missing or invalid Date header"))?;
            let t = date.duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs() as i64);
            if (now - t).abs() > MAX_SKEW_SECS {
                return Err(S3Error::new(StatusCode::FORBIDDEN, "RequestTimeTooSkewed", "The difference between the request time and the server's time is too large."));
            }
            // With x-amz-date, the Date line is empty: x-amz-date is signed among the x-amz-* headers.
            let date_line = if h_name(&H_AMZ_DATE).is_some() { "" } else { h_name(&header::DATE).unwrap_or_default() };
            return verify_v2(users, method, path, &pairs, headers, key, sig, date_line).map(Some);
        } else {
            return Err(denied("Only AWS4-HMAC-SHA256 authorization is supported"));
        }
    } else if !pairs.is_empty() {
        if let (Some(key), Some(sig), Some(expires)) = (q("AWSAccessKeyId"), q("Signature"), q("Expires")) {
            let at: i64 = expires.parse().map_err(|_| denied("Invalid Expires"))?;
            if now > at {
                return Err(denied("Request has expired"));
            }
            return verify_v2(users, method, path, &pairs, headers, key, sig, expires).map(Some);
        } else if let Some(sig) = q("X-Amz-Signature") {
            if q("X-Amz-Algorithm") != Some("AWS4-HMAC-SHA256") {
                return Err(denied("Only AWS4-HMAC-SHA256 presigned URLs are supported"));
            }
            let missing = || denied("Presigned URL is missing a parameter");
            credential = q("X-Amz-Credential").ok_or_else(missing)?;
            signed_headers = q("X-Amz-SignedHeaders").ok_or_else(missing)?;
            amz_date = q("X-Amz-Date").ok_or_else(missing)?;
            signature = sig;
            payload_hash = "UNSIGNED-PAYLOAD";
            let t = parse_amz_date(amz_date).ok_or_else(|| denied("Invalid X-Amz-Date"))?;
            let expires: i64 = q("X-Amz-Expires").and_then(|e| e.parse().ok()).ok_or_else(missing)?;
            if !(0..=MAX_PRESIGN_SECS).contains(&expires) {
                return Err(denied("X-Amz-Expires must be between 0 and 604800 seconds"));
            }
            if now >= t + expires || t > now + MAX_SKEW_SECS {
                return Err(denied("Request has expired"));
            }
        } else if q("Signature").is_some() || q("AWSAccessKeyId").is_some() {
            return Err(denied("Presigned URL is missing a parameter"));
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    }

    let mut cred = credential.as_bytes().split(|&b| b == b'/');
    fn next_str<'a>(it: &mut std::slice::Split<'a, u8, impl FnMut(&u8) -> bool>) -> Option<&'a str> {
        it.next().map(|b| std::str::from_utf8(b).expect("ASCII split preserves UTF-8"))
    }
    let (Some(access_key), Some(date), Some(region), Some(service), Some(term), None) =
        (next_str(&mut cred), next_str(&mut cred), next_str(&mut cred), next_str(&mut cred), next_str(&mut cred), cred.next())
    else {
        return Err(malformed_auth("Credential must be <key>/<date>/<region>/s3/aws4_request"));
    };
    let user = users.get(access_key).ok_or_else(|| {
        S3Error::new(StatusCode::FORBIDDEN, "InvalidAccessKeyId", "The AWS access key Id you provided does not exist in our records.")
    })?;
    let creds = &user.creds;
    if service != "s3" || term != "aws4_request" || !amz_date.starts_with(date) || date.len() != 8 {
        return Err(malformed_auth("Credential scope does not match the request"));
    }
    let mut signed_stack = [""; 16];
    let mut signed_len = 0usize;
    let mut signed_heap: Vec<&str> = Vec::new();
    let mut has_host = false;
    for raw_name in signed_headers.as_bytes().split(|&b| b == b';') {
        let name = std::str::from_utf8(raw_name).expect("ASCII split preserves UTF-8");
        if name == "host" {
            has_host = true;
        }
        if signed_heap.is_empty() && signed_len < signed_stack.len() {
            signed_stack[signed_len] = name;
            signed_len += 1;
        } else {
            if signed_heap.is_empty() {
                signed_heap.extend_from_slice(&signed_stack[..signed_len]);
            }
            signed_heap.push(name);
        }
    }
    let signed: &[&str] = if signed_heap.is_empty() { &signed_stack[..signed_len] } else { &signed_heap };
    if !has_host {
        return Err(denied("The host header must be signed"));
    }
    // As on AWS: whoever holds a presigned URL could otherwise add side effects under its
    // signature, such as x-amz-copy-source or x-amz-acl.
    if let Some(name) = headers.keys().map(|k| k.as_str()).find(|k| k.starts_with("x-amz-") && !signed.contains(k)) {
        return Err(denied(&format!("There were headers present in the request which were not signed: {name}")));
    }

    // Stream canonical request directly into SHA-256 without allocating a full canonical string.
    let mut sha = Sha256::new();
    sha.update(method.as_bytes());
    sha.update(b"\n");
    if is_canonical_path(path) {
        sha.update(path.as_bytes());
    } else {
        let raw_path: Vec<u8> = percent_decode_str(path).collect();
        for piece in percent_encode(&raw_path, PATH) {
            sha.update(piece.as_bytes());
        }
    }
    sha.update(b"\n");
    if !pairs.is_empty() {
        let mut query_pairs: Vec<(String, String)> = pairs
            .iter()
            .filter(|(k, _)| k != "X-Amz-Signature")
            .map(|(k, v)| (percent_encode(k.as_bytes(), STRICT).to_string(), percent_encode(v.as_bytes(), STRICT).to_string()))
            .collect();
        query_pairs.sort();
        for (i, (k, v)) in query_pairs.iter().enumerate() {
            if i > 0 {
                sha.update(b"&");
            }
            sha.update(k.as_bytes());
            sha.update(b"=");
            sha.update(v.as_bytes());
        }
    }
    sha.update(b"\n");
    // `name:values`, values joined by commas, runs of whitespace in each as one space.
    for &name in signed {
        sha.update(name.as_bytes());
        sha.update(b":");
        let vals = match name {
            "host" => headers.get_all(&header::HOST),
            "x-amz-date" => headers.get_all(&H_AMZ_DATE),
            "x-amz-content-sha256" => headers.get_all(&H_AMZ_CONTENT_SHA256),
            "content-type" => headers.get_all(&header::CONTENT_TYPE),
            "content-length" => headers.get_all(&header::CONTENT_LENGTH),
            "x-amz-decoded-content-length" => headers.get_all(&H_AMZ_DECODED_CONTENT_LENGTH),
            other => headers.get_all(other),
        };
        for (i, v) in vals.iter().enumerate() {
            if i > 0 {
                sha.update(b",");
            }
            let raw = v.as_bytes();
            if is_plain_header_value(raw) {
                sha.update(raw);
            } else {
                for (j, word) in String::from_utf8_lossy(raw).split_whitespace().enumerate() {
                    if j > 0 {
                        sha.update(b" ");
                    }
                    sha.update(word.as_bytes());
                }
            }
        }
        sha.update(b"\n");
    }
    sha.update(b"\n");
    sha.update(signed_headers.as_bytes());
    sha.update(b"\n");
    sha.update(payload_hash.as_bytes());

    let mut canon_hex = [0u8; 64];
    crate::hex::encode_to_slice(&sha.finalize(), &mut canon_hex);

    let (key, base_mac) = signing_key_mac(&creds.secret_key, date, region);
    let mut sig_bytes = [0u8; 32];
    if !crate::hex::decode_to_slice(signature, &mut sig_bytes) {
        return Err(mismatch());
    }
    let mut mac = base_mac.clone();
    mac.update(b"AWS4-HMAC-SHA256\n");
    mac.update(amz_date.as_bytes());
    mac.update(b"\n");
    mac.update(date.as_bytes());
    mac.update(b"/");
    mac.update(region.as_bytes());
    mac.update(b"/s3/aws4_request\n");
    mac.update(&canon_hex);
    mac.verify_slice(&sig_bytes).map_err(|_| mismatch())?;

    let mode = match payload_hash {
        "UNSIGNED-PAYLOAD" => Mode::Unsigned,
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => Mode::Chunked(Box::new(ChunkSigner {
            key,
            base_mac,
            amz_date: amz_date.to_owned(),
            scope: format!("{date}/{region}/s3/aws4_request"),
            prev: signature.to_ascii_lowercase(),
            trailer: payload_hash.ends_with("-TRAILER"),
        })),
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => Mode::UnsignedTrailer,
        h => {
            let mut sha_want = [0u8; 32];
            if !crate::hex::decode_to_slice(h, &mut sha_want) {
                return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidArgument", "Invalid x-amz-content-sha256"));
            }
            Mode::Sha256(sha_want)
        }
    };
    Ok(Some((mode, user)))
}

/// Query parameters that signature version 2 signs as part of the resource.
const V2_SUBRESOURCES: &[&str] = &[
    "accelerate", "acl", "analytics", "cors", "delete", "encryption", "inventory", "legal-hold", "lifecycle", "location", "logging", "metrics",
    "notification", "object-lock", "partNumber", "policy", "publicAccessBlock", "replication", "requestPayment", "response-cache-control",
    "response-content-disposition", "response-content-encoding", "response-content-language", "response-content-type", "response-expires", "restore",
    "retention", "select", "select-type", "tagging", "torrent", "uploadId", "uploads", "versionId", "versioning", "versions", "website",
];

/// Checks a signature version 2 (HMAC-SHA1) signature, from the Authorization header or a
/// presigned URL; `date` is the Date line of the string to sign. The body is not signed.
#[allow(clippy::too_many_arguments)]
fn verify_v2<'a>(users: &'a Users, method: &str, path: &str, pairs: &[(String, String)], headers: &HeaderMap, key: &str, sig: &str, date: &str) -> Result<(Mode, &'a User), S3Error> {
    let user = users.get(key).ok_or_else(|| S3Error::new(StatusCode::FORBIDDEN, "InvalidAccessKeyId", "The AWS access key Id you provided does not exist in our records."))?;
    let h = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let mut sts = format!("{method}\n{}\n{}\n{date}\n", h("content-md5"), h("content-type"));
    let mut amz: Vec<(String, String)> = headers
        .keys()
        .map(|n| n.as_str())
        .filter(|n| n.starts_with("x-amz-"))
        .map(|n| {
            let values: Vec<String> = headers.get_all(n).iter().map(|v| String::from_utf8_lossy(v.as_bytes()).split_whitespace().collect::<Vec<_>>().join(" ")).collect();
            (n.to_owned(), values.join(","))
        })
        .collect();
    // A presigned URL carries its x-amz-* headers, such as a session token, in the query.
    if !headers.contains_key("authorization") {
        amz.extend(pairs.iter().filter(|(k, _)| k.to_ascii_lowercase().starts_with("x-amz-")).map(|(k, v)| (k.to_ascii_lowercase(), v.clone())));
    }
    amz.sort();
    for (n, v) in amz {
        sts += &format!("{n}:{v}\n");
    }
    sts += path;
    // The resource of a bucket is /bucket/, whether or not the request path ends in a slash.
    if !path.trim_start_matches('/').is_empty() && !path.trim_start_matches('/').contains('/') {
        sts += "/";
    }
    let mut sub: Vec<&(String, String)> = pairs.iter().filter(|(k, _)| V2_SUBRESOURCES.contains(&k.as_str())).collect();
    sub.sort();
    for (i, (k, v)) in sub.into_iter().enumerate() {
        sts += if i == 0 { "?" } else { "&" };
        sts += k;
        if !v.is_empty() {
            sts += &format!("={v}");
        }
    }
    let want = base64::engine::general_purpose::STANDARD.decode(sig).map_err(|_| mismatch())?;
    check_mac_sha1(&user.creds.secret_key, &sts, &want)?;
    Ok((Mode::Unsigned, user))
}

pub type BodyError = Box<dyn std::error::Error + Send + Sync>;

pub struct Payload {
    body: UnsyncBoxBody<Bytes, BodyError>,
    mode: Mode,
    sha: Option<Sha256>,
    buf: BytesMut,
    chunk_left: Option<usize>,
    decoded: u64,
    decoded_len: Option<u64>,
    done: bool,
    /// The additional checksum being computed, and the base64 value to expect: from a header,
    /// from the trailer (None until it arrives), or none at all.
    sum: Option<(Algo, Hasher)>,
    want: Option<String>,
    /// Whether x-amz-trailer declared the checksum, which must then arrive in the trailers.
    trailer: bool,
    computed: Option<Checksum>,
}

const BODY_IDLE: std::time::Duration = std::time::Duration::from_secs(60);

fn incomplete() -> S3Error {
    S3Error::new(
        StatusCode::BAD_REQUEST,
        "IncompleteBody",
        "You did not provide the number of bytes specified by the Content-Length HTTP header.",
    )
}

fn bad_digest(algo: Algo) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "BadDigest", format!("The {} you specified did not match the calculated checksum.", algo.header()))
}

fn bad_chunk() -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", "Malformed aws-chunked payload")
}

/// A header that may be sent once only: of two, one would go unchecked.
pub fn one_header(headers: &HeaderMap, name: impl AsHeaderName) -> Result<Option<&HeaderValue>, S3Error> {
    let mut all = headers.get_all(name).iter();
    match (all.next(), all.next()) {
        (_, Some(_)) => Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", "A checksum header was sent more than once")),
        (v, None) => Ok(v),
    }
}

impl Payload {
    /// Fast path when the caller already verified no `x-amz-decoded-content-length`,
    /// `x-amz-checksum-*`, `x-amz-trailer`, or `x-amz-sdk-checksum-algorithm` headers are present.
    pub fn new_plain(body: UnsyncBoxBody<Bytes, BodyError>, mode: Mode) -> Self {
        Payload {
            body,
            sha: matches!(mode, Mode::Sha256(_)).then(Sha256::new),
            mode,
            buf: BytesMut::new(),
            chunk_left: None,
            decoded: 0,
            decoded_len: None,
            done: false,
            sum: None,
            want: None,
            trailer: false,
            computed: None,
        }
    }

    pub fn new(body: UnsyncBoxBody<Bytes, BodyError>, mode: Mode, headers: &HeaderMap) -> Result<Self, S3Error> {
        let decoded_len = headers
            .get(&H_AMZ_DECODED_CONTENT_LENGTH)
            .map(|v| v.to_str().ok().and_then(|s| s.parse().ok()).ok_or_else(bad_chunk))
            .transpose()?;
        let invalid = |m: &str| S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", m.to_owned());
        // One that can't be read is refused: ignored, the body would go unchecked.
        let read = |v: &HeaderValue| v.to_str().map(|v| v.trim().to_owned()).map_err(|_| invalid("Invalid checksum header"));
        let header = |name: &HeaderName| one_header(headers, name)?.map(read).transpose();
        let mut value = None;
        for a in Algo::ALL {
            if let Some(v) = header(a.header_name())?
                && value.replace((a, v)).is_some()
            {
                return Err(invalid("Expecting a single x-amz-checksum- header"));
            }
        }
        let trailer_hdr = header(&H_AMZ_TRAILER)?;
        let (algo, want) = match (value, &trailer_hdr) {
            (Some(_), Some(_)) => return Err(invalid("Expecting a checksum in a header or a trailer, not both")),
            (Some((a, v)), None) => (Some(a), Some(v)),
            (None, Some(t)) => (Some(Algo::ALL.into_iter().find(|a| a.header() == *t).ok_or_else(|| invalid("Unsupported x-amz-trailer"))?), None),
            (None, None) => (header(&H_AMZ_SDK_CHECKSUM_ALGO)?.map(|a| Algo::parse(&a).ok_or_else(|| invalid("Unsupported checksum algorithm"))).transpose()?, None),
        };
        let trailer = trailer_hdr.is_some();
        if trailer && !matches!(mode, Mode::Chunked(_) | Mode::UnsignedTrailer) {
            return Err(invalid("x-amz-trailer needs an aws-chunked body"));
        }
        Ok(Payload {
            body,
            sha: matches!(mode, Mode::Sha256(_)).then(Sha256::new),
            mode,
            buf: BytesMut::new(),
            chunk_left: None,
            decoded: 0,
            decoded_len,
            done: false,
            sum: algo.map(|a| (a, a.hasher())),
            want,
            trailer,
            computed: None,
        })
    }

    /// Computes `algo` over the body even if the client sent no checksum of it; fails if the
    /// client sent a different one.
    pub fn require(&mut self, algo: Algo) -> Result<(), S3Error> {
        match &self.sum {
            None => self.sum = Some((algo, algo.hasher())),
            Some((a, _)) if *a != algo => {
                return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", format!("Checksum algorithm must be {}", algo.name())));
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// For requests whose x-amz-checksum-* header describes something other than the body:
    /// CompleteMultipartUpload names the whole object's checksum.
    pub fn ignore_checksum(&mut self) {
        (self.sum, self.want, self.trailer) = (None, None, false);
    }

    /// The verified additional checksum, once the body has been read to the end.
    pub fn checksum(&self) -> Option<&Checksum> {
        self.computed.as_ref()
    }

    pub async fn next(&mut self) -> Result<Option<Bytes>, S3Error> {
        let chunk = self.next_raw().await?;
        match (&chunk, self.sum.as_mut()) {
            (Some(data), Some((_, h))) => h.update(data),
            (None, Some(_)) if self.computed.is_none() => {
                let (algo, h) = self.sum.take().expect("checked above");
                let sum = Checksum { algo, value: h.finalize(), parts: None };
                if self.want.as_deref().is_some_and(|w| w != sum.encoded()) {
                    return Err(bad_digest(algo));
                }
                self.computed = Some(sum);
            }
            _ => {}
        }
        Ok(chunk)
    }

    /// The body's next frame; S3's RequestTimeout once the client has sent nothing for
    /// `BODY_IDLE`, so a stalled upload does not hold its request slot.
    async fn frame(&mut self) -> Result<Option<Result<hyper::body::Frame<Bytes>, BodyError>>, S3Error> {
        tokio::time::timeout(BODY_IDLE, self.body.frame()).await.map_err(|_| {
            S3Error::new(StatusCode::BAD_REQUEST, "RequestTimeout", "Your socket connection to the server was not read from or written to within the timeout period.")
        })
    }

    /// Integrity errors surface before the final `None`, so callers must not commit anything
    /// until they have seen `Ok(None)`.
    async fn next_raw(&mut self) -> Result<Option<Bytes>, S3Error> {
        if self.done {
            return Ok(None);
        }
        if !matches!(self.mode, Mode::Chunked(_) | Mode::UnsignedTrailer) {
            while let Some(frame) = self.frame().await? {
                let Ok(data) = frame.map_err(|_| incomplete())?.into_data() else { continue };
                if let Some(sha) = &mut self.sha {
                    sha.update(&data);
                }
                if !data.is_empty() {
                    return Ok(Some(data));
                }
            }
            self.done = true;
            if let (Mode::Sha256(want), Some(sha)) = (&self.mode, self.sha.take())
                && sha.finalize().as_slice() != want
            {
                return Err(S3Error::new(
                    StatusCode::BAD_REQUEST,
                    "XAmzContentSHA256Mismatch",
                    "The provided 'x-amz-content-sha256' header does not match what was computed.",
                ));
            }
            return Ok(None);
        }
        loop {
            if let Some(chunk) = self.decode_chunk()? {
                if !chunk.is_empty() {
                    return Ok(Some(chunk));
                }
                self.done = true;
                // Whatever follows the final chunk is trailers: `name:value` lines.
                while self.buf.len() <= MAX_TRAILERS
                    && let Some(frame) = self.frame().await?
                {
                    if let Ok(data) = frame.map_err(|_| incomplete())?.into_data() {
                        self.buf.extend_from_slice(&data);
                    }
                }
                if self.buf.len() > MAX_TRAILERS {
                    return Err(malformed_trailer());
                }
                let trailers = std::str::from_utf8(&self.buf).map_err(|_| malformed_trailer())?;
                if let Mode::Chunked(signer) = &self.mode
                    && signer.trailer
                {
                    signer.verify_trailer(trailers)?;
                }
                if self.trailer
                    && let Some((algo, _)) = &self.sum
                {
                    let value = trailers.lines().find_map(|l| l.split_once(':').filter(|(k, _)| k.trim().eq_ignore_ascii_case(algo.header())).map(|(_, v)| v.trim().to_owned()));
                    self.want = Some(value.ok_or_else(malformed_trailer)?);
                }
                if self.decoded_len.is_some_and(|n| n != self.decoded) {
                    return Err(incomplete());
                }
                return Ok(None);
            }
            match self.frame().await? {
                None => return Err(incomplete()),
                Some(frame) => {
                    if let Ok(data) = frame.map_err(|_| incomplete())?.into_data() {
                        self.buf.extend_from_slice(&data);
                    }
                }
            }
        }
    }

    /// Takes the next complete chunk, or what came of an unsigned one, out of `buf` (empty =
    /// final chunk), or `None` if more bytes are needed.
    fn decode_chunk(&mut self) -> Result<Option<Bytes>, S3Error> {
        if let Some(left) = self.chunk_left {
            if left > 0 {
                let data = self.buf.split_to(left.min(self.buf.len())).freeze();
                self.chunk_left = Some(left - data.len());
                self.decoded += data.len() as u64;
                return Ok((!data.is_empty()).then_some(data));
            }
            if self.buf.len() < 2 {
                return Ok(None);
            }
            if &self.buf[..2] != b"\r\n" {
                return Err(bad_chunk());
            }
            self.buf.advance(2);
            self.chunk_left = None;
        }
        let Some(eol) = self.buf.windows(2).position(|w| w == b"\r\n") else {
            return if self.buf.len() > 1024 { Err(bad_chunk()) } else { Ok(None) };
        };
        let line = std::str::from_utf8(&self.buf[..eol]).map_err(|_| bad_chunk())?;
        let (size, sig) = match line.split_once(';') {
            Some((size, ext)) => (size, ext.strip_prefix("chunk-signature=").map(str::to_owned)),
            None => (line, None),
        };
        let size = usize::from_str_radix(size, 16).map_err(|_| bad_chunk())?;
        // SDKs send a whole upload as one unsigned chunk, so it is passed on as it comes.
        if size > 0 && matches!(self.mode, Mode::UnsignedTrailer) {
            self.buf.advance(eol + 2);
            self.chunk_left = Some(size);
            return self.decode_chunk();
        }
        if size > MAX_CHUNK {
            return Err(bad_chunk());
        }
        let trailer = if size > 0 { 2 } else { 0 };
        if self.buf.len() < eol + 2 + size + trailer {
            return Ok(None);
        }
        self.buf.advance(eol + 2);
        let data = self.buf.split_to(size).freeze();
        if size > 0 {
            if &self.buf[..2] != b"\r\n" {
                return Err(bad_chunk());
            }
            self.buf.advance(2);
        }
        if let Mode::Chunked(signer) = &mut self.mode {
            signer.verify(sig.as_deref(), &data)?;
        }
        self.decoded += size as u64;
        Ok(Some(data))
    }

    pub async fn read_all(&mut self, limit: usize) -> Result<Vec<u8>, S3Error> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next().await? {
            out.extend_from_slice(&chunk);
            if out.len() > limit {
                return Err(S3Error::new(StatusCode::BAD_REQUEST, "MaxMessageLengthExceeded", "Request body is too large"));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::Full;

    // Test vectors from the AWS SigV4 documentation.
    fn creds() -> Users {
        Users::load(Credentials { access_key: "AKIAIOSFODNN7EXAMPLE".into(), secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into() }, None).unwrap()
    }
    const T: i64 = 1369353600;

    #[test]
    fn refuses_checksum_headers_it_cannot_use() {
        let refused = |headers: &[(&'static str, &[u8])]| {
            let h = headers.iter().map(|(k, v)| (HeaderName::from_static(k), HeaderValue::from_bytes(v).unwrap())).collect::<HeaderMap>();
            let body = Full::new(Bytes::new()).map_err(|never| match never {}).boxed_unsync();
            Payload::new(body, Mode::UnsignedTrailer, &h).err().map(|e| e.code)
        };
        assert_eq!(refused(&[("x-amz-checksum-crc32c", b"AAAAAA==")]), None);
        assert_eq!(refused(&[("x-amz-checksum-crc32c", b"\xff\xff")]).unwrap(), "InvalidRequest");
        assert_eq!(refused(&[("x-amz-checksum-crc32c", b"AAAAAA=="), ("x-amz-checksum-crc32c", b"AAAAAQ==")]).unwrap(), "InvalidRequest");
        assert_eq!(refused(&[("x-amz-checksum-crc32c", b"AAAAAA=="), ("x-amz-checksum-crc32", b"AAAAAA==")]).unwrap(), "InvalidRequest");
        assert_eq!(refused(&[("x-amz-sdk-checksum-algorithm", b"\xff")]).unwrap(), "InvalidRequest");
        assert_eq!(refused(&[("x-amz-sdk-checksum-algorithm", b"CRC32"), ("x-amz-sdk-checksum-algorithm", b"SHA256")]).unwrap(), "InvalidRequest");
        // The trailer's checksum would take the place of the header's.
        assert_eq!(refused(&[("x-amz-trailer", b"x-amz-checksum-crc32c")]), None);
        assert_eq!(refused(&[("x-amz-checksum-crc32c", b"AAAAAQ=="), ("x-amz-trailer", b"x-amz-checksum-crc32c")]).unwrap(), "InvalidRequest");
    }

    #[test]
    fn version_2_signature_of_the_documentation() {
        let sts = "GET\n\n\nTue, 27 Mar 2007 19:36:42 +0000\n/awsexamplebucket1/photos/puppy.jpg";
        let sig = base64::engine::general_purpose::STANDARD.decode("qgk2+6Sv9/oM7G3qLEjTH1a1l1g=").unwrap();
        let check = |secret, msg, sig: &[u8]| check_mac_sha1(secret, msg, sig).is_ok();
        assert!(check("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", sts, &sig));
        assert!(!check("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEX", sts, &sig));
        assert!(!check("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", &sts[1..], &sig));
        assert!(!check("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", sts, &sig[..19]));
    }

    #[test]
    fn disabled_users_and_expired_keys_do_not_sign_in() {
        let key = |access_key: &str, expires| crate::store::AccessKey { access_key: access_key.into(), secret_key: "secret123".into(), name: String::new(), created: 0, expires, policies: None, rate: None, limits: Default::default() };
        let now = crate::s3::unix_ms();
        let user = |id: &str, access_key: &str, disabled| crate::store::IamUser {
            id: id.into(),
            email: None,
            access_key: access_key.into(),
            secret_key: "secret123".into(),
            policies: Vec::new(),
            keys: vec![key(&format!("{access_key}-old"), Some(now - 1)), key(&format!("{access_key}-new"), Some(now + 60_000))],
            disabled,
            rate: None,
            limits: Default::default(),
        };
        let users = creds().with_stored(Iam { users: vec![user("on", "on", false), user("off", "off", true)], ..Iam::default() }).unwrap();
        assert!(users.get("on").is_some() && users.get("on-new").is_some());
        assert!(users.get("on-old").is_none(), "an expired key");
        assert!(users.get("off").is_none() && users.get("off-new").is_none(), "a disabled user's keys");
        assert!(users.by_id("off").is_some_and(|u| u.disabled), "a disabled user is still listed");
    }

    #[test]
    fn a_limited_key_gets_only_its_policies_and_never_its_users_buckets() {
        let key = |access_key: &str, policies: Option<&[&str]>| crate::store::AccessKey {
            access_key: access_key.into(),
            secret_key: "secret123".into(),
            name: String::new(),
            created: 0,
            expires: None,
            policies: policies.map(|p| p.iter().map(|s| s.to_string()).collect()),
            rate: None,
            limits: Default::default(),
        };
        let user = crate::store::IamUser {
            id: "u".into(),
            email: None,
            access_key: "main".into(),
            secret_key: "secret123".into(),
            policies: vec!["readonly".into(), "writeonly".into()],
            keys: vec![key("all", None), key("read", Some(&["readonly"])), key("gone", Some(&["deleted-since"]))],
            disabled: false,
            rate: None,
            limits: Default::default(),
        };
        let users = creds().with_stored(Iam { users: vec![user], ..Iam::default() }).unwrap();
        let count = |access_key: &str| {
            let signed = users.get(access_key).unwrap();
            let users = users.signed_with(signed).unwrap_or_else(|| users.clone());
            users.identity("u").map(|p| p.len())
        };
        assert_eq!(count("main"), Some(2));
        assert_eq!(count("all"), Some(2), "a key without a limit");
        assert_eq!(count("read"), Some(1));
        assert_eq!(count("gone"), Some(0), "no policies left allows nothing, not the user's own buckets");
        assert_eq!(users.account("u"), ROOT, "the limit doesn't change whose buckets the user's are");
    }

    #[test]
    fn users_file() {
        let root = || Credentials { access_key: "rk".into(), secret_key: "rs".into() };
        let path = std::env::temp_dir().join(format!("objelith-users-{}.json", std::process::id()));
        let load = |json: &str| {
            std::fs::write(&path, json).unwrap();
            Users::load(root(), path.to_str())
        };
        let users = load(r#"[{"id": "alt", "access_key": "ak", "secret_key": "as"}]"#).unwrap();
        assert_eq!(users.get("ak").map(|u| u.id.as_str()), Some("alt"));
        assert!(users.get("rk").is_some_and(User::is_root) && users.get("nope").is_none());
        assert!(load(r#"[{"id": "alt", "access_key": "rk", "secret_key": "as"}]"#).is_err(), "repeated access key");
        assert!(load(r#"[{"id": "objelith", "access_key": "ak", "secret_key": "as"}]"#).is_err(), "repeated id");
        assert!(load(r#"[{"id": "alt", "access_key": "ak"}]"#).is_err(), "missing secret");
        std::fs::remove_file(&path).unwrap();
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        pairs.iter().map(|(k, v)| (k.parse().unwrap(), v.parse().unwrap())).collect()
    }

    #[test]
    fn a_node_key_opens_no_s3_request() {
        let h = headers(&[("host", "examplebucket.s3.amazonaws.com"), ("x-amz-date", "20130524T000000Z"), ("authorization", "Node 0123456789abcdef")]);
        assert!(verify(&creds(), "GET", "/test.txt", "", &h, T).is_err());
    }

    #[test]
    fn amz_date() {
        assert_eq!(parse_amz_date("20130524T000000Z"), Some(T));
    }

    #[test]
    fn get_object_header_auth() {
        let h = headers(&[
            ("host", "examplebucket.s3.amazonaws.com"),
            ("range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", "20130524T000000Z"),
            ("authorization", "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"),
        ]);
        assert!(matches!(verify(&creds(), "GET", "/test.txt", "", &h, T), Ok(Some((Mode::Sha256(_), _)))));
        assert!(verify(&creds(), "GET", "/test2.txt", "", &h, T).is_err());
        assert!(verify(&creds(), "GET", "/test.txt", "", &h, T + 3600).is_err());
    }

    #[test]
    fn presigned_url() {
        let h = headers(&[("host", "examplebucket.s3.amazonaws.com")]);
        let q = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
        assert!(matches!(verify(&creds(), "GET", "/test.txt", q, &h, T + 10), Ok(Some((Mode::Unsigned, _)))));
        assert!(matches!(verify(&creds(), "GET", "/test.txt", "", &HeaderMap::new(), T), Ok(None)), "no signature: anonymous");
        assert!(verify(&creds(), "GET", "/test.txt", "AWSAccessKeyId=a&Signature=b&Expires=1", &HeaderMap::new(), T).is_err(), "expired SigV2, not anonymous");
        assert!(verify(&creds(), "GET", "/test.txt", q, &h, T + 86401).is_err());
        let added = headers(&[("host", "examplebucket.s3.amazonaws.com"), ("x-amz-copy-source", "/private/secret")]);
        assert!(verify(&creds(), "GET", "/test.txt", q, &added, T + 10).is_err_and(|e| e.code == "AccessDenied"));
    }

    /// The examples of https://docs.aws.amazon.com/AmazonS3/latest/userguide/RESTAuthentication.html
    #[test]
    fn signature_v2() {
        const T: i64 = 1175024202;
        let h = headers(&[("date", "Tue, 27 Mar 2007 19:36:42 +0000"), ("authorization", "AWS AKIAIOSFODNN7EXAMPLE:bWq2s1WEIj+Ydj0vQ697zp+IXMU=")]);
        assert!(matches!(verify(&creds(), "GET", "/johnsmith/photos/puppy.jpg", "", &h, T), Ok(Some((Mode::Unsigned, _)))));
        assert!(verify(&creds(), "GET", "/johnsmith/photos/kitten.jpg", "", &h, T).is_err());
        assert!(verify(&creds(), "GET", "/johnsmith/photos/puppy.jpg", "acl", &h, T).is_err(), "subresources are signed");
        assert!(verify(&creds(), "GET", "/johnsmith/photos/puppy.jpg", "", &h, T + 3600).is_err(), "skewed");
        let q = "AWSAccessKeyId=AKIAIOSFODNN7EXAMPLE&Expires=1175139620&Signature=NpgCjnDzrM%2BWFzoENXmpNDUsSn8%3D";
        assert!(matches!(verify(&creds(), "GET", "/johnsmith/photos/puppy.jpg", q, &HeaderMap::new(), T), Ok(Some(_))));
        assert!(verify(&creds(), "GET", "/johnsmith/photos/puppy.jpg", q, &HeaderMap::new(), 1175139621).is_err(), "expired");

        // As botocore signs it.
        let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, creds().all()[0].creds.secret_key.as_bytes());
        let sig = base64::engine::general_purpose::STANDARD.encode(aws_lc_rs::hmac::sign(&key, b"GET\n\n\n1175139620\n/johnsmith/?replication"));
        let q = format!("replication&AWSAccessKeyId=AKIAIOSFODNN7EXAMPLE&Expires=1175139620&Signature={}", percent_encode(sig.as_bytes(), STRICT));
        assert!(matches!(verify(&creds(), "GET", "/johnsmith", &q, &HeaderMap::new(), T), Ok(Some(_))));
    }

    #[tokio::test]
    async fn streaming_put() {
        let h = headers(&[
            ("host", "s3.amazonaws.com"),
            ("x-amz-date", "20130524T000000Z"),
            ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
            ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", "66560"),
            ("content-length", "66824"),
            ("authorization", "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=content-encoding;content-length;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-storage-class,Signature=4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"),
        ]);
        let mode = verify(&creds(), "PUT", "/examplebucket/chunkObject.txt", "", &h, T).unwrap().unwrap().0;
        let mut body = Vec::new();
        for (len, sig) in [
            (65536, "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"),
            (1024, "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"),
            (0, "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"),
        ] {
            body.extend(format!("{len:x};chunk-signature={sig}\r\n").bytes());
            body.extend(std::iter::repeat_n(b'a', len));
            body.extend(b"\r\n");
        }
        assert_eq!(body.len(), 66824);

        let h = &h;
        let read = |body: Vec<u8>, mode| async move {
            let body = Full::new(Bytes::from(body)).map_err(|e| match e {}).boxed_unsync();
            Payload::new(body, mode, h).unwrap().read_all(1 << 20).await
        };
        assert_eq!(read(body.clone(), mode).await.unwrap(), vec![b'a'; 66560]);

        let mut tampered = body;
        tampered[200] = b'b';
        let mode = verify(&creds(), "PUT", "/examplebucket/chunkObject.txt", "", h, T).unwrap().unwrap().0;
        assert!(read(tampered, mode).await.is_err());
    }

    #[tokio::test]
    async fn an_unsigned_chunk_may_be_as_large_as_the_upload() {
        let data = vec![b'a'; MAX_CHUNK + 1];
        let body = [format!("{:x}\r\n", data.len()).as_bytes(), &data, b"\r\n0\r\n\r\n"].concat();
        let len = data.len().to_string();
        let read = async |body: &[u8], frame: usize| {
            let (tx, rx) = tokio::sync::mpsc::channel(body.len().div_ceil(frame));
            body.chunks(frame).for_each(|c| tx.try_send(Bytes::copy_from_slice(c)).unwrap());
            drop(tx);
            let body = crate::audit::lines(rx).map_err(BodyError::from).boxed_unsync();
            Payload::new(body, Mode::UnsignedTrailer, &headers(&[("x-amz-decoded-content-length", &len)])).unwrap().read_all(data.len()).await
        };
        for frame in [body.len(), 65_537] {
            assert!(read(&body, frame).await.unwrap() == data, "frames of {frame} bytes");
        }
        assert_eq!(read(&body[..body.len() - 100], 65_537).await.unwrap_err().code, "IncompleteBody");
        let mut long = body.clone();
        long.insert(body.len() - 7, b'a');
        assert_eq!(read(&long, 65_537).await.unwrap_err().code, "InvalidRequest", "a chunk longer than it says");
    }

    /// Bodies laid out as minio-go's StreamingReader writes them, with signed trailers.
    #[tokio::test]
    async fn streaming_put_with_trailers() {
        let key = signing_key("secret", "20130524", "us-east-1");
        let (amz_date, scope, seed) = ("20130524T000000Z", "20130524/us-east-1/s3/aws4_request", "aa".repeat(32));
        let base_mac = HmacSha256::new_from_slice(&key).expect("HMAC takes any key length");
        let signer = || Box::new(ChunkSigner { key, base_mac: base_mac.clone(), amz_date: amz_date.into(), scope: scope.into(), prev: seed.clone(), trailer: true });
        let data = b"hello trailers";
        let mut h = Algo::Crc32c.hasher();
        h.update(data);
        let crc = Checksum { algo: Algo::Crc32c, value: h.finalize(), parts: None }.encoded();
        let body = |trailers: &str, signed: &str| {
            let mut prev = seed.clone();
            let mut out = Vec::new();
            for chunk in [&data[..], b""] {
                let sts = format!("AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{prev}\n{EMPTY_SHA256}\n{}", crate::hex::encode(Sha256::digest(chunk)));
                prev = crate::hex::encode(hmac(&key, sts.as_bytes()));
                out.extend(format!("{:x};chunk-signature={prev}\r\n", chunk.len()).bytes());
                out.extend(chunk);
                if !chunk.is_empty() {
                    out.extend(b"\r\n");
                }
            }
            let sts = format!("AWS4-HMAC-SHA256-TRAILER\n{amz_date}\n{scope}\n{prev}\n{}", crate::hex::encode(Sha256::digest(signed)));
            out.extend(format!("{trailers}\r\nx-amz-trailer-signature:{}\r\n\r\n", crate::hex::encode(hmac(&key, sts.as_bytes()))).bytes());
            out
        };
        let read = |body: Vec<u8>, mode: Mode, trailer: Option<&'static str>| async move {
            let mut pairs = vec![("x-amz-decoded-content-length", "14")];
            pairs.extend(trailer.map(|t| ("x-amz-trailer", t)));
            let body = Full::new(Bytes::from(body)).map_err(|e| match e {}).boxed_unsync();
            let mut p = Payload::new(body, mode, &headers(&pairs))?;
            p.read_all(1 << 20).await?;
            Ok::<_, S3Error>(p.checksum().map(Checksum::encoded))
        };
        let line = format!("x-amz-checksum-crc32c:{crc}\n");
        let good = read(body(&line, &line), Mode::Chunked(signer()), Some("x-amz-checksum-crc32c")).await;
        assert_eq!(good.unwrap(), Some(crc.clone()));

        let forged = "x-amz-checksum-crc32c:AAAAAA==\n";
        let err = read(body(forged, &line), Mode::Chunked(signer()), Some("x-amz-checksum-crc32c")).await.unwrap_err();
        assert_eq!(err.code, "SignatureDoesNotMatch", "a trailer changed after signing");
        let mut unsigned = body(&line, &line);
        unsigned.truncate(unsigned.len() - 4 - 64 - "x-amz-trailer-signature:".len());
        assert!(read(unsigned, Mode::Chunked(signer()), Some("x-amz-checksum-crc32c")).await.is_err(), "trailers without their signature");

        let missing = format!("{:x}\r\n{}\r\n0\r\n\r\n", data.len(), std::str::from_utf8(data).unwrap());
        let err = read(missing.into_bytes(), Mode::UnsignedTrailer, Some("x-amz-checksum-crc32c")).await.unwrap_err();
        assert_eq!(err.code, "MalformedTrailerError", "a declared trailer that never came");
        let huge = format!("{:x}\r\n{}\r\n0\r\n{}", data.len(), std::str::from_utf8(data).unwrap(), "x".repeat(MAX_TRAILERS + 1));
        assert_eq!(read(huge.into_bytes(), Mode::UnsignedTrailer, None).await.unwrap_err().code, "MalformedTrailerError");
    }
}
