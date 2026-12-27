//! S3 REST API: routing, request handlers and XML responses (path-style addressing).

use std::{
    collections::BTreeMap,
    convert::Infallible,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::Frame,
    header::{self, HeaderName, HeaderValue},
};
use crate::md5::Md5;
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use tokio::{
    sync::mpsc,
};

use crate::{
    settings,
    compress::{self, Compressor, FRAME, Frames},
    erasure::{self, ShardReader, ShardWriter},
    metrics,
    notify::{self, Origin},
    parquet, replicate, select, tier,
    access::{self, Perm},
    admin,
    policy::{self, Effect, Policy},
    auth::{self, PATH, Payload},
    cors, iceberg, lifecycle, oidc, post, rate, website,
    checksum::{Algo, Checksum},
    sse::{self, DataKey, Sse},
    store::{
        self, Blob, BucketChange, BucketMeta, DefaultRetention, Exclusions, Expect, INLINE_MAX, LockMode, ObjectMeta, Part, Period, Retention, Store, Tags, VersionChange, VersionEntry,
        VersionRef, Versioning,
    },
};

pub struct Body {
    inner: BodyInner,
    report: Option<BodyReport>,
}

enum BodyInner {
    Empty,
    Full(Option<Bytes>),
    Channel { first: Option<Bytes>, rx: mpsc::Receiver<io::Result<Bytes>> },
    Boxed(UnsyncBoxBody<Bytes, io::Error>),
}

struct BodyReport {
    sent: u64,
    received: u64,
    api: &'static str,
    method: &'static str,
    status: u16,
    /// Asked for a setting that was never made.
    unset: bool,
    to_head: Duration,
    began: Instant,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    extra: Option<Box<BodyReportExtra>>,
}

struct AuditContext {
    bucket: String,
    key: String,
    ip: Option<String>,
    access_key: Option<String>,
    user_agent: Option<String>,
    request_id: String,
}

struct BodyReportExtra {
    access_log: Option<(store::Logging, crate::logging::Record)>,
    audit: Option<AuditContext>,
    principal: Option<String>,
    head: bool,
    declared: Option<u64>,
}

impl Drop for BodyReport {
    fn drop(&mut self) {
        let _ = self.permit.take();
        let m = &metrics::METRICS;
        m.received_bytes.fetch_add(self.received, Ordering::Relaxed);
        m.sent_bytes.fetch_add(self.sent, Ordering::Relaxed);
        m.request(self.api, self.method, self.status, self.unset, self.to_head);
        if let Some(mut extra) = self.extra.take() {
            if let Some((config, mut r)) = extra.access_log.take() {
                (r.sent, r.total_ms) = (self.sent, self.began.elapsed().as_millis());
                crate::logging::record(config, &r);
            }
            if let Some(AuditContext { bucket, key, ip, access_key, user_agent, request_id }) = extra.audit.take() {
                crate::audit::record(serde_json::json!({
                    "time": iso8601(unix_ms()),
                    "requestID": request_id,
                    "api": self.api,
                    "method": self.method,
                    "bucket": bucket,
                    "object": key,
                    "status": self.status,
                    // As the request names it; `principal` is the user its signature proved, if any.
                    "accessKey": access_key,
                    "principal": extra.principal,
                    "remoteIP": ip,
                    "userAgent": user_agent,
                    // By Content-Length: 0 for a body streamed without one.
                    "requestBytes": self.received,
                    "responseBytes": self.sent,
                    // Whether the whole body went out: false when the client left or the read failed.
                    "complete": extra.head || extra.declared.is_none_or(|n| n == self.sent),
                    "timeToResponseMs": self.to_head.as_secs_f64() * 1000.0,
                    "timeToLastByteMs": self.began.elapsed().as_secs_f64() * 1000.0,
                }));
            }
        }
    }
}

impl Body {
    pub(crate) fn boxed(b: UnsyncBoxBody<Bytes, io::Error>) -> Self {
        Body { inner: BodyInner::Boxed(b), report: None }
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        let res = match &mut this.inner {
            BodyInner::Empty => Poll::Ready(None),
            BodyInner::Full(b) => Poll::Ready(b.take().map(|b| Ok(Frame::data(b)))),
            BodyInner::Channel { first, rx } => {
                if let Some(chunk) = first.take() {
                    Poll::Ready(Some(Ok(Frame::data(chunk))))
                } else {
                    rx.poll_recv(cx).map(|o| o.map(|r| r.map(Frame::data)))
                }
            }
            BodyInner::Boxed(b) => Pin::new(b).poll_frame(cx),
        };
        if let (Poll::Ready(Some(Ok(frame))), Some(rep)) = (&res, &mut this.report)
            && let Some(d) = frame.data_ref()
        {
            rep.sent += d.len() as u64;
        }
        res
    }

    fn is_end_stream(&self) -> bool {
        match &self.inner {
            BodyInner::Empty => true,
            BodyInner::Full(b) => b.is_none(),
            BodyInner::Channel { .. } => false,
            BodyInner::Boxed(b) => b.is_end_stream(),
        }
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        match &self.inner {
            BodyInner::Empty => hyper::body::SizeHint::with_exact(0),
            BodyInner::Full(Some(b)) => hyper::body::SizeHint::with_exact(b.len() as u64),
            BodyInner::Full(None) => hyper::body::SizeHint::with_exact(0),
            BodyInner::Channel { .. } => hyper::body::SizeHint::default(),
            BodyInner::Boxed(b) => b.size_hint(),
        }
    }
}

const H_AMZ_REQUEST_ID: HeaderName = HeaderName::from_static("x-amz-request-id");
const H_AMZ_VERSION_ID: HeaderName = HeaderName::from_static("x-amz-version-id");
const H_AMZ_COPY_SOURCE: HeaderName = HeaderName::from_static("x-amz-copy-source");
const H_AMZ_EXPECTED_BUCKET_OWNER: HeaderName = HeaderName::from_static("x-amz-expected-bucket-owner");
const H_AMZ_DECODED_CONTENT_LENGTH: HeaderName = HeaderName::from_static("x-amz-decoded-content-length");
const H_AMZ_BYPASS_GOVERNANCE: HeaderName = HeaderName::from_static("x-amz-bypass-governance-retention");
const H_AMZ_LOCK_MODE: HeaderName = HeaderName::from_static("x-amz-object-lock-mode");
const H_AMZ_LOCK_UNTIL: HeaderName = HeaderName::from_static("x-amz-object-lock-retain-until-date");
const H_AMZ_LOCK_LEGAL_HOLD: HeaderName = HeaderName::from_static("x-amz-object-lock-legal-hold");
const H_AMZ_CHECKSUM_MODE: HeaderName = HeaderName::from_static("x-amz-checksum-mode");
const H_AMZ_CHECKSUM_TYPE: HeaderName = HeaderName::from_static("x-amz-checksum-type");
const H_AMZ_CHECKSUM_ALGO: HeaderName = HeaderName::from_static("x-amz-checksum-algorithm");
const H_AMZ_TAGGING: HeaderName = HeaderName::from_static("x-amz-tagging");
const H_AMZ_TAGGING_COUNT: HeaderName = HeaderName::from_static("x-amz-tagging-count");
const H_AMZ_EXPIRATION: HeaderName = HeaderName::from_static("x-amz-expiration");
const H_AMZ_STORAGE_CLASS: HeaderName = HeaderName::from_static("x-amz-storage-class");
const H_AMZ_MP_PARTS_COUNT: HeaderName = HeaderName::from_static("x-amz-mp-parts-count");
const H_AMZ_IF_MATCH_MTIME: HeaderName = HeaderName::from_static("x-amz-if-match-last-modified-time");
const H_AMZ_IF_MATCH_SIZE: HeaderName = HeaderName::from_static("x-amz-if-match-size");
const H_AMZ_ACL: HeaderName = HeaderName::from_static("x-amz-acl");
const H_CONTENT_MD5: HeaderName = HeaderName::from_static("content-md5");

pub struct State {
    pub store: Store,
    /// Swapped whole when the admin API changes users or policies.
    /// With the IAM generation they were loaded at.
    pub users: std::sync::RwLock<(u64, Arc<auth::Users>)>,
    pub keys: sse::Keys,
    /// Remotes, tiers, event targets and general settings, swapped whole when the admin API changes them.
    /// With the IAM generation they were loaded at.
    pub connections: std::sync::RwLock<(u64, Arc<settings::Connections>)>,
    /// Fast-path atomic mirror of `connections.0`, so `refresh_connections` takes no lock on hits.
    pub connections_gen: AtomicU64,
    pub pools_whose_removal_changes_voters: Vec<u16>,
}

impl State {
    /// Ensures stored settings changes have been applied without locking when nothing changed.
    #[inline]
    pub fn refresh_connections(&self) {
        if self.connections_gen.load(Ordering::Acquire) != self.store.iam_generation() {
            let _ = self.connections();
        }
    }

    /// The users, reloaded first if an admin change applied since, on this node or another.
    /// If they can't be reloaded, only those from startup: users stored through the admin API
    /// then get nothing rather than what an older set gave them, such as a deleted user's keys.
    pub fn users(&self) -> Arc<auth::Users> {
        let (generation, users) = self.users.read().expect("users lock poisoned").clone();
        if generation == self.store.iam_generation() {
            return users;
        }
        match self.reload_users() {
            Ok(()) => self.users.read().expect("users lock poisoned").1.clone(),
            Err(e) => {
                warn!("cannot reload users, so serving only those from startup: {}", e.message);
                Arc::new(users.with_stored(store::Iam::default()).expect("startup users name only built-in policies"))
            }
        }
    }

    /// The remotes, tiers and event targets, reloaded first if an admin change applied since. If
    /// the stored settings can't be loaded, only the environment's, until the next change.
    pub fn connections(&self) -> Arc<settings::Connections> {
        let (generation, current) = self.connections.read().expect("connections lock poisoned").clone();
        let now = self.store.iam_generation();
        if generation == now {
            self.connections_gen.store(now, Ordering::Release);
            return current;
        }
        let next = match self.store.settings().map_err(|e| e.message).and_then(settings::Connections::parse) {
            Ok(c) => Arc::new(c),
            Err(e) => {
                warn!("cannot load the remotes, tiers and event targets added through the admin API, so using only those the environment sets: {e}");
                Arc::new(settings::Connections::parse(settings::Vars::new()).expect("the environment's settings parsed at startup"))
            }
        };
        next.apply();
        *self.connections.write().expect("connections lock poisoned") = (now, next.clone());
        self.connections_gen.store(now, Ordering::Release);
        next
    }

    pub fn targets(&self) -> notify::Targets {
        self.connections().targets.clone()
    }

    pub fn remotes(&self) -> replicate::Remotes {
        self.connections().remotes.clone()
    }

    pub fn reload_users(&self) -> Result<(), S3Error> {
        let generation = self.store.iam_generation();
        let stored = self.store.iam()?;
        let current = self.users.read().expect("users lock poisoned").1.clone();
        let next = current.with_stored(stored).map_err(S3Error::internal)?;
        *self.users.write().expect("users lock poisoned") = (generation, Arc::new(next));
        Ok(())
    }
}

pub(crate) const XML_DECL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;
pub(crate) const XMLNS: &str = r#" xmlns="http://s3.amazonaws.com/doc/2006-03-01/""#;
const STORED_HEADERS: &[&str] = &["content-type", "content-encoding", "content-disposition", "content-language", "cache-control", "expires"];
fn push_owner_xml(out: &mut String, id: &str) {
    out.push_str("<Owner>");
    tag(out, "ID", id);
    tag(out, "DisplayName", id);
    out.push_str("</Owner>");
}

fn owner_xml(id: &str) -> String {
    let mut x = String::with_capacity(44 + id.len() * 2);
    push_owner_xml(&mut x, id);
    x
}

fn initiator_xml(id: &str) -> String {
    let mut x = String::from("<Initiator>");
    tag(&mut x, "ID", id);
    tag(&mut x, "DisplayName", id);
    x + "</Initiator>"
}

#[derive(Debug, Clone)]
pub struct S3Error {
    pub(crate) status: StatusCode,
    pub(crate) code: &'static str,
    pub(crate) message: String,
    headers: Vec<(&'static str, String)>,
    /// The write may still have happened: its blobs must stay.
    pub(crate) outcome_unknown: bool,
}

/// For logs.
impl std::fmt::Display for S3Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for S3Error {}

impl S3Error {
    /// Too few disks, or no leader: the same request can work later.
    pub(crate) fn is_retryable(&self) -> bool {
        self.status == StatusCode::SERVICE_UNAVAILABLE
    }

    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        S3Error { status, code, message: message.into(), headers: Vec::new(), outcome_unknown: false }
    }
    pub fn with_header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", message)
    }
    pub fn unknown_outcome(mut self) -> Self {
        self.outcome_unknown = true;
        self
    }
    pub fn is_internal(&self) -> bool {
        self.status == StatusCode::INTERNAL_SERVER_ERROR
    }
    pub fn no_such_bucket() -> Self {
        Self::new(StatusCode::NOT_FOUND, "NoSuchBucket", "The specified bucket does not exist")
    }
    pub fn no_such_key() -> Self {
        Self::new(StatusCode::NOT_FOUND, "NoSuchKey", "The specified key does not exist.")
    }
    pub fn no_such_upload() -> Self {
        Self::new(StatusCode::NOT_FOUND, "NoSuchUpload", "The specified multipart upload does not exist.")
    }
    pub fn bucket_exists() -> Self {
        Self::new(StatusCode::CONFLICT, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.")
    }
    pub fn access_denied() -> Self {
        Self::new(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied")
    }
    pub fn invalid_bucket_state(message: &str) -> Self {
        Self::new(StatusCode::CONFLICT, "InvalidBucketState", message)
    }
    pub fn invalid_request(message: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidRequest", message)
    }
    pub fn bucket_not_empty() -> Self {
        Self::new(StatusCode::CONFLICT, "BucketNotEmpty", "The bucket you tried to delete is not empty")
    }
    pub fn invalid_part() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidPart", "One or more of the specified parts could not be found or its ETag did not match.")
    }
    pub fn invalid_part_order() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidPartOrder", "The list of parts was not in ascending order.")
    }
    pub fn entity_too_small() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed object size.")
    }
    pub fn malformed_xml() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema.")
    }
    pub fn no_such_version() -> Self {
        Self::new(StatusCode::NOT_FOUND, "NoSuchVersion", "The specified version does not exist.")
    }
    pub fn precondition_failed() -> Self {
        Self::new(StatusCode::PRECONDITION_FAILED, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold")
    }
    pub fn method_not_allowed() -> Self {
        Self::new(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "The specified method is not allowed against this resource.")
    }
    pub fn invalid_argument(message: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidArgument", message)
    }
    pub fn not_implemented() -> Self {
        Self::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "A header or query you provided implies functionality that is not implemented.")
    }

    pub(crate) fn into_response(self, head: bool, target: &str, request_id: &str, html: bool) -> Response<Body> {
        let message = if self.is_internal() {
            warn!("{} {target}: {}", self.code, self.message);
            "We encountered an internal error. Please try again."
        } else {
            &self.message
        };
        let (body, kind) = if html {
            let title = format!("{} {}", self.status.as_u16(), self.status.canonical_reason().unwrap_or(""));
            let body = format!("<html><head><title>{title}</title></head><body><h1>{title}</h1><ul><li>Code: {}</li><li>Message: {}</li><li>RequestId: {request_id}</li></ul></body></html>", self.code, esc(message));
            (body, "text/html; charset=utf-8")
        } else {
            (format!("{XML_DECL}<Error><Code>{}</Code><Message>{}</Message><Resource>{}</Resource><RequestId>{request_id}</RequestId></Error>", self.code, esc(message), esc(target)), "application/xml")
        };
        let mut res = Response::new(if head || self.status == StatusCode::NOT_MODIFIED { empty() } else { full(body) });
        *res.status_mut() = self.status;
        res.headers_mut().insert(header::CONTENT_TYPE, header::HeaderValue::from_static(kind));
        for (name, value) in self.headers {
            if let Ok(v) = header::HeaderValue::from_str(&value) {
                res.headers_mut().insert(name, v);
            }
        }
        res
    }
}

impl From<io::Error> for S3Error {
    fn from(e: io::Error) -> Self {
        if e.get_ref().is_some_and(|i| i.is::<crate::erasure::NoQuorum>()) {
            return S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", e.to_string());
        }
        if crate::erasure::is_full(&e) {
            return S3Error::new(StatusCode::INSUFFICIENT_STORAGE, "InsufficientStorage", e.to_string());
        }
        S3Error::internal(e.to_string())
    }
}

macro_rules! internal_from {
    ($($t:ty),*) => {$(
        impl From<$t> for S3Error {
            fn from(e: $t) -> Self { S3Error::internal(e.to_string()) }
        }
    )*};
}
internal_from!(
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    crate::codec::Error,
    tokio::task::JoinError,
    hyper::http::Error
);

pub fn unix_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// Days since 1970-01-01 for a proleptic Gregorian date (H. Hinnant's algorithm).
pub fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468
}

pub(crate) fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

pub(crate) fn push_iso8601(out: &mut String, ms: i64) {
    let (y, m, d) = civil_from_days(ms.div_euclid(86_400_000));
    let t = ms.rem_euclid(86_400_000) as u32;
    if (0..=9999).contains(&y) {
        let (y, m, d) = (y as u32, m as u32, d as u32);
        let hh = t / 3_600_000;
        let mm = t / 60_000 % 60;
        let ss = t / 1000 % 60;
        let f = t % 1000;
        let buf = [
            b'0' + (y / 1000) as u8,
            b'0' + (y / 100 % 10) as u8,
            b'0' + (y / 10 % 10) as u8,
            b'0' + (y % 10) as u8,
            b'-',
            b'0' + (m / 10) as u8,
            b'0' + (m % 10) as u8,
            b'-',
            b'0' + (d / 10) as u8,
            b'0' + (d % 10) as u8,
            b'T',
            b'0' + (hh / 10) as u8,
            b'0' + (hh % 10) as u8,
            b':',
            b'0' + (mm / 10) as u8,
            b'0' + (mm % 10) as u8,
            b':',
            b'0' + (ss / 10) as u8,
            b'0' + (ss % 10) as u8,
            b'.',
            b'0' + (f / 100) as u8,
            b'0' + (f / 10 % 10) as u8,
            b'0' + (f % 10) as u8,
            b'Z',
        ];
        out.push_str(std::str::from_utf8(&buf).expect("ISO 8601 digits are ASCII"));
    } else {
        use std::fmt::Write as _;
        let _ = write!(out, "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", t / 3_600_000, t / 60_000 % 60, t / 1000 % 60, t % 1000);
    }
}

pub(crate) fn iso8601(ms: i64) -> String {
    let mut out = String::with_capacity(24);
    push_iso8601(&mut out, ms);
    out
}

#[inline]
fn push_u64(out: &mut String, mut n: u64) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push_str(std::str::from_utf8(&buf[i..]).expect("ASCII digits"));
}

pub(crate) fn parse_iso8601_ms(s: &str) -> Option<i64> {
    let num = |s: &str, len: usize, max: i64| (s.len() == len && s.bytes().all(|b| b.is_ascii_digit())).then(|| s.parse::<i64>().ok()).flatten().filter(|n| *n <= max);
    let (date, time) = s.trim().split_once('T')?;
    let (time, zone) = time.split_at(time.find(['Z', 'z', '+', '-']).unwrap_or(time.len()));
    let offset = match zone {
        "" | "Z" | "z" => 0,
        _ => {
            let hm = zone[1..].replacen(':', "", 1);
            let minutes = num(hm.get(..2)?, 2, 23)? * 60 + num(hm.get(2..)?, 2, 59)?;
            if zone.starts_with('-') { -minutes } else { minutes }
        }
    };
    let (hms, frac) = time.split_once('.').unwrap_or((time, "0"));
    if frac.is_empty() || frac.len() > 9 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let ms = format!("{frac:0<3}")[..3].parse::<i64>().ok()?;
    let mut d = date.splitn(3, '-');
    let (y, m, dd) = (num(d.next()?, 4, 9999)?, num(d.next()?, 2, 12)?, num(d.next()?, 2, 31)?);
    let mut t = hms.splitn(3, ':');
    let (hh, mm, ss) = (num(t.next()?, 2, 23)?, num(t.next()?, 2, 59)?, num(t.next()?, 2, 59)?);
    let days = days_from_civil(y, m, dd);
    if civil_from_days(days) != (y, m, dd) {
        return None;
    }
    Some(((days * 86_400 + hh * 3600 + mm * 60 + ss - offset * 60) * 1000) + ms)
}

fn parse_time(s: &str) -> Option<i64> {
    httpdate::parse_http_date(s).ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64).or_else(|| parse_iso8601_ms(s).map(|ms| ms.div_euclid(1000)))
}

pub(crate) fn http_date(ms: i64) -> String {
    let mut buf = [0u8; 29];
    if let Some(s) = fmt_http_date_buf(ms, &mut buf) {
        return s.to_owned();
    }
    httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64))
}

fn fmt_http_date_buf(ms: i64, out: &mut [u8; 29]) -> Option<&str> {
    const DAYS: [&[u8; 3]; 7] = [b"Sun", b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat"];
    const MONTHS: [&[u8; 3]; 12] = [b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov", b"Dec"];
    let secs = (ms.max(0) as u64) / 1000;
    let days = (secs / 86_400) as i64;
    let (y, m, d) = civil_from_days(days);
    if !(0..=9999).contains(&y) {
        return None;
    }
    let wday = (days + 4).rem_euclid(7) as usize;
    let t = (secs % 86_400) as u32;
    let (hh, mm, ss) = (t / 3600, t / 60 % 60, t % 60);
    let (y, m, d) = (y as u32, m as usize, d as u32);
    out[0..3].copy_from_slice(DAYS[wday]);
    out[3] = b',';
    out[4] = b' ';
    out[5] = b'0' + (d / 10) as u8;
    out[6] = b'0' + (d % 10) as u8;
    out[7] = b' ';
    out[8..11].copy_from_slice(MONTHS[m - 1]);
    out[11] = b' ';
    out[12] = b'0' + (y / 1000) as u8;
    out[13] = b'0' + (y / 100 % 10) as u8;
    out[14] = b'0' + (y / 10 % 10) as u8;
    out[15] = b'0' + (y % 10) as u8;
    out[16] = b' ';
    out[17] = b'0' + (hh / 10) as u8;
    out[18] = b'0' + (hh % 10) as u8;
    out[19] = b':';
    out[20] = b'0' + (mm / 10) as u8;
    out[21] = b'0' + (mm % 10) as u8;
    out[22] = b':';
    out[23] = b'0' + (ss / 10) as u8;
    out[24] = b'0' + (ss % 10) as u8;
    out[25..29].copy_from_slice(b" GMT");
    Some(std::str::from_utf8(out).expect("HTTP date is ASCII"))
}

pub(crate) fn http_date_header(ms: i64) -> HeaderValue {
    let mut buf = [0u8; 29];
    if let Some(s) = fmt_http_date_buf(ms, &mut buf) {
        return HeaderValue::from_bytes(s.as_bytes()).expect("HTTP date is valid header");
    }
    HeaderValue::from_str(&http_date(ms)).expect("HTTP date is valid header")
}

pub(crate) fn etag_header(etag: &str) -> Result<HeaderValue, header::InvalidHeaderValue> {
    if etag.len() <= 62 {
        let mut buf = [b'"'; 64];
        buf[1..1 + etag.len()].copy_from_slice(etag.as_bytes());
        buf[1 + etag.len()] = b'"';
        HeaderValue::from_bytes(&buf[..etag.len() + 2])
    } else {
        HeaderValue::from_str(&format!("\"{etag}\""))
    }
}

#[inline]
fn fmt_request_id(run: u32, seq: u64, out: &mut [u8; 24]) -> &str {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for i in 0..8 {
        out[i] = HEX[((run >> (28 - 4 * i)) & 0xf) as usize];
    }
    // 8..16 for seq <= u32::MAX, else up to 24 matching `{:08X}{:08X}`.
    if seq <= u32::MAX as u64 {
        let s = seq as u32;
        for i in 0..8 {
            out[8 + i] = HEX[((s >> (28 - 4 * i)) & 0xf) as usize];
        }
        std::str::from_utf8(&out[..16]).expect("hex is ASCII")
    } else {
        let mut w = &mut out[8..];
        std::io::Write::write_fmt(&mut w, format_args!("{seq:08X}")).expect("16 bytes hold u64 hex");
        let n = 24 - w.len();
        std::str::from_utf8(&out[..n]).expect("hex is ASCII")
    }
}

struct Iso8601Cache {
    sec: i64,
    prefix: [u8; 20],
}

impl Iso8601Cache {
    fn new() -> Self {
        Iso8601Cache { sec: i64::MIN, prefix: [0; 20] }
    }

    #[inline]
    fn push(&mut self, out: &mut String, ms: i64) {
        let sec = ms.div_euclid(1000);
        let f = ms.rem_euclid(1000) as u32;
        if sec == self.sec {
            let mut buf = [0u8; 24];
            buf[..20].copy_from_slice(&self.prefix);
            buf[20] = b'0' + (f / 100) as u8;
            buf[21] = b'0' + (f / 10 % 10) as u8;
            buf[22] = b'0' + (f % 10) as u8;
            buf[23] = b'Z';
            out.push_str(std::str::from_utf8(&buf).expect("ISO 8601 digits are ASCII"));
            return;
        }
        let (y, m, d) = civil_from_days(sec.div_euclid(86_400));
        if (0..=9999).contains(&y) {
            let t = sec.rem_euclid(86_400) as u32;
            let (y, m, d) = (y as u32, m as u32, d as u32);
            let hh = t / 3600;
            let mm = t / 60 % 60;
            let ss = t % 60;
            self.sec = sec;
            self.prefix = [
                b'0' + (y / 1000) as u8,
                b'0' + (y / 100 % 10) as u8,
                b'0' + (y / 10 % 10) as u8,
                b'0' + (y % 10) as u8,
                b'-',
                b'0' + (m / 10) as u8,
                b'0' + (m % 10) as u8,
                b'-',
                b'0' + (d / 10) as u8,
                b'0' + (d % 10) as u8,
                b'T',
                b'0' + (hh / 10) as u8,
                b'0' + (hh % 10) as u8,
                b':',
                b'0' + (mm / 10) as u8,
                b'0' + (mm % 10) as u8,
                b':',
                b'0' + (ss / 10) as u8,
                b'0' + (ss % 10) as u8,
                b'.',
            ];
            let mut buf = [0u8; 24];
            buf[..20].copy_from_slice(&self.prefix);
            buf[20] = b'0' + (f / 100) as u8;
            buf[21] = b'0' + (f / 10 % 10) as u8;
            buf[22] = b'0' + (f % 10) as u8;
            buf[23] = b'Z';
            out.push_str(std::str::from_utf8(&buf).expect("ISO 8601 digits are ASCII"));
        } else {
            push_iso8601(out, ms);
        }
    }
}

#[inline]
fn has_xml_esc_word(w: u64) -> bool {
    #[inline]
    const fn has_byte(w: u64, b: u8) -> u64 {
        let x = w ^ (b as u64 * 0x0101_0101_0101_0101);
        x.wrapping_sub(0x0101_0101_0101_0101) & !x & 0x8080_8080_8080_8080
    }
    (has_byte(w, b'&') | has_byte(w, b'<') | has_byte(w, b'>') | has_byte(w, b'"') | has_byte(w, b'\'')) != 0
}

#[inline]
fn has_xml_esc(bytes: &[u8]) -> bool {
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let w = u64::from_ne_bytes(*chunk);
        if has_xml_esc_word(w) {
            return true;
        }
    }
    rem.iter().any(|&b| matches!(b, b'&' | b'<' | b'>' | b'"' | b'\''))
}

pub(crate) fn push_esc(out: &mut String, s: &str) {
    let bytes = s.as_bytes();
    if !has_xml_esc(bytes) {
        out.push_str(s);
        return;
    }
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let rep = match b {
            b'&' => "&amp;",
            b'<' => "&lt;",
            b'>' => "&gt;",
            b'"' => "&quot;",
            b'\'' => "&apos;",
            _ => continue,
        };
        if start < i {
            out.push_str(&s[start..i]);
        }
        out.push_str(rep);
        start = i + 1;
    }
    if start < bytes.len() {
        out.push_str(&s[start..]);
    }
}

pub(crate) fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    push_esc(&mut out, s);
    out
}

pub(crate) fn tag(out: &mut String, name: &str, value: &str) {
    out.push('<');
    out.push_str(name);
    out.push('>');
    push_esc(out, value);
    out.push_str("</");
    out.push_str(name);
    out.push('>');
}

/// Inner text of every `<name>...</name>` element, in document order (no nesting of the same name).
pub(crate) fn xml_tags<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(i) = rest.find(&open) {
        rest = &rest[i + open.len()..];
        let Some(j) = rest.find(&close) else { break };
        out.push(&rest[..j]);
        rest = &rest[j + close.len()..];
    }
    out
}

pub(crate) fn xml_unescape(s: &str) -> Result<String, S3Error> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let j = rest[i..].find(';').ok_or_else(S3Error::malformed_xml)? + i;
        let c = match &rest[i + 1..j] {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            e => e
                .strip_prefix("#x")
                .map(|h| u32::from_str_radix(h, 16))
                .or_else(|| e.strip_prefix('#').map(str::parse))
                .and_then(|n| n.ok())
                .and_then(char::from_u32)
                .ok_or_else(S3Error::malformed_xml)?,
        };
        out.push(c);
        rest = &rest[j + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

pub(crate) fn full(b: impl Into<Bytes>) -> Body {
    let bytes = b.into();
    if bytes.is_empty() {
        empty()
    } else {
        Body { inner: BodyInner::Full(Some(bytes)), report: None }
    }
}

pub(crate) fn empty() -> Body {
    Body { inner: BodyInner::Empty, report: None }
}

fn xml(body: String) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/xml").body(full(body))?)
}

fn xml_bytes(body: Bytes) -> Response<Body> {
    let mut res = Response::new(full(body));
    res.headers_mut().reserve(2);
    res.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    res
}

#[inline]
fn percent_decode_fast(s: &str) -> Result<std::borrow::Cow<'_, str>, std::str::Utf8Error> {
    if !s.as_bytes().contains(&b'%') {
        return Ok(std::borrow::Cow::Borrowed(s));
    }
    percent_decode_str(s).decode_utf8()
}

fn status(s: StatusCode) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().status(s).body(empty())?)
}

async fn db<T: Send + 'static>(st: &State, f: impl FnOnce(&Store) -> Result<T, S3Error> + Send + 'static) -> Result<T, S3Error> {
    let store = st.store.clone();
    tokio::task::spawn_blocking(move || f(&store)).await?
}

const POOL_AFTER_DISK: Duration = Duration::from_secs(1);
static LOOKUP_CLOCK: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
static POOLED_UNTIL_MS: AtomicU64 = AtomicU64::new(0);

async fn lookup_inline_unless_cold<T: Send + 'static>(st: &State, f: impl FnOnce(&Store) -> Result<T, S3Error> + Send + 'static) -> Result<T, S3Error> {
    let start = LOOKUP_CLOCK.elapsed();
    let before = disk_blocks_read();
    if before.is_none() || pooled_at(start) {
        return db(st, f).await;
    }
    run_inline_checked(start, before, || f(&st.store))
}

fn run_inline_checked<T>(start: Duration, before: Option<i64>, f: impl FnOnce() -> T) -> T {
    let out = f();
    if disk_blocks_read() != before {
        POOLED_UNTIL_MS.store((start + POOL_AFTER_DISK).as_millis() as u64, Ordering::Relaxed);
    }
    out
}

fn pooled_at(t: Duration) -> bool {
    (t.as_millis() as u64) < POOLED_UNTIL_MS.load(Ordering::Relaxed)
}

fn disk_blocks_read() -> Option<i64> {
    let mut ru = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: getrusage writes the calling thread's usage into `ru`, which has room for it.
    let ok = unsafe { libc::getrusage(libc::RUSAGE_THREAD, ru.as_mut_ptr()) } == 0;
    // SAFETY: zeroed is a valid rusage, and on success getrusage filled it in.
    ok.then(|| unsafe { ru.assume_init() }.ru_inblock)
}

fn discard_failed(st: &State, blobs: Vec<Blob>, e: &S3Error) {
    if !e.outcome_unknown {
        discard(st, blobs);
    }
}

fn discard(st: &State, blobs: Vec<Blob>) {
    if !blobs.is_empty() {
        let store = st.store.clone();
        tokio::task::spawn_blocking(move || store.remove_blobs(&blobs));
    }
}

fn expect(h: &HeaderMap) -> Result<Expect, S3Error> {
    let get = |name: &HeaderName| h.get(name).and_then(|v| v.to_str().ok());
    let bad = |name: &str| S3Error::invalid_argument(&format!("Invalid {name} header"));
    Ok(Expect {
        if_match: get(&header::IF_MATCH).map(str::to_owned),
        if_none_match: get(&header::IF_NONE_MATCH).map(str::to_owned),
        mtime: get(&H_AMZ_IF_MATCH_MTIME).map(|t| parse_time(t).ok_or_else(|| bad("x-amz-if-match-last-modified-time"))).transpose()?,
        size: get(&H_AMZ_IF_MATCH_SIZE).map(|n| n.parse().map_err(|_| bad("x-amz-if-match-size"))).transpose()?,
    })
}

fn part_number(q: &Query) -> Result<u32, S3Error> {
    q.get("partNumber")
        .and_then(|n| n.parse().ok())
        .filter(|n| (1..=10_000).contains(n))
        .ok_or_else(|| S3Error::invalid_argument("Part number must be an integer between 1 and 10000, inclusive"))
}

fn version_param(q: &Query) -> Result<Option<VersionRef>, S3Error> {
    q.get("versionId")
        .map(|v| VersionRef::parse(v).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified")))
        .transpose()
}

fn version_ref_id(v: VersionRef) -> String {
    match v {
        VersionRef::Null => "null".into(),
        VersionRef::Seq(seq) => format!("{seq:016x}"),
    }
}

fn is_amz(name: &str) -> bool {
    name.get(..6).is_some_and(|p| p.eq_ignore_ascii_case("x-amz-"))
}

/// Adds to `h` the x-amz-* headers a presigned URL has in its query, where SDKs move them. Not
/// checksums: an SDK signs that of an empty body, as it has no other yet.
fn query_headers(h: &mut HeaderMap, raw_query: &str) -> Result<(), S3Error> {
    for (k, v) in auth::decode_query(raw_query).into_iter().filter(|(k, _)| is_amz(k)) {
        let bad = || S3Error::invalid_argument(&format!("Invalid query parameter {k}"));
        let name = header::HeaderName::from_bytes(k.as_bytes()).map_err(|_| bad())?;
        if !Algo::ALL.iter().any(|a| name == a.header()) {
            h.entry(name).or_insert(header::HeaderValue::from_bytes(v.as_bytes()).map_err(|_| bad())?);
        }
    }
    Ok(())
}

struct Query(Vec<(String, String)>);

impl Query {
    fn parse(raw: &str) -> Self {
        if raw.is_empty() {
            return Query(Vec::new());
        }
        // x-id is a hint some SDKs append (`?x-id=PutObject`); it carries no meaning for the server.
        const IGNORED: &[&str] = &["x-id", "AWSAccessKeyId", "Signature", "Expires"];
        Query(auth::decode_query(raw).into_iter().filter(|(k, _)| !IGNORED.contains(&k.as_str()) && !is_amz(k)).collect())
    }
    fn get(&self, k: &str) -> Option<&str> {
        self.0.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str())
    }
    fn has(&self, k: &str) -> bool {
        self.get(k).is_some()
    }
    fn only(&self, allowed: &[&str]) -> bool {
        self.0.iter().all(|(k, _)| allowed.contains(&k.as_str()))
    }
}

/// `OBJELITH_MAX_REQUESTS` S3 requests at a time, counted until their response bodies end. One
/// more waits up to `OBJELITH_MAX_REQUESTS_WAIT_MS` (default 10 s) for a turn, then gets 503
/// SlowDown, as does one beyond as many waiting as may run. Admin requests don't count, so the
/// server stays manageable under load.
struct Limit {
    slots: Arc<tokio::sync::Semaphore>,
    max: usize,
    waiting: std::sync::atomic::AtomicUsize,
    wait: Duration,
}

static LIMIT: std::sync::OnceLock<Option<Limit>> = std::sync::OnceLock::new();

/// A request's place among those waiting, given up when dropped: also if its client hangs up.
struct Waiting<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub static THROTTLED: AtomicU64 = AtomicU64::new(0);

pub fn limit_from_env() -> Result<(), String> {
    let num = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().map_err(|_| format!("{name} must be a number, not {v}"))).transpose();
    let limit = match num("OBJELITH_MAX_REQUESTS")? {
        Some(0) => return Err("OBJELITH_MAX_REQUESTS must be at least 1".into()),
        Some(n) => Some(Limit { slots: Arc::new(tokio::sync::Semaphore::new(n as usize)), max: n as usize, waiting: Default::default(), wait: Duration::from_millis(num("OBJELITH_MAX_REQUESTS_WAIT_MS")?.unwrap_or(10_000)) }),
        None => None,
    };
    LIMIT.set(limit).map_err(|_| "the request limit is set once".into())
}

/// Single-pass bitmask of optional request headers so hot GET/HEAD paths avoid ~15 separate
/// `HeaderMap::get` hash-table lookups on a 5-header request.
#[derive(Clone, Copy, Default)]
struct HeaderFlags(u32);

impl HeaderFlags {
    const ORIGIN: u32 = 1 << 0;
    const SECURITY_TOKEN: u32 = 1 << 1;
    const EXPECTED_OWNER: u32 = 1 << 2;
    const ACL_OR_GRANT: u32 = 1 << 3;
    const COPY_SOURCE: u32 = 1 << 4;
    const REPLICA: u32 = 1 << 5;
    const SSE: u32 = 1 << 6;
    const PRECOND: u32 = 1 << 7;
    const RANGE: u32 = 1 << 8;
    const CHECKSUM_MODE: u32 = 1 << 9;
    const AUTH: u32 = 1 << 10;
    const PAYLOAD_EXTRA: u32 = 1 << 11;
    const CONTENT_MD5: u32 = 1 << 12;
    const LOCK: u32 = 1 << 13;
    const TAGGING: u32 = 1 << 14;
    const IF_MATCH_EXTRA: u32 = 1 << 15;
    const STORED_HDR: u32 = 1 << 16;

    #[inline]
    fn scan(h: &HeaderMap) -> Self {
        let mut bits = 0u32;
        for k in h.keys() {
            if *k == header::AUTHORIZATION {
                bits |= Self::AUTH;
            } else if *k == header::ORIGIN {
                bits |= Self::ORIGIN;
            } else if *k == header::RANGE {
                bits |= Self::RANGE;
            } else if *k == header::IF_MATCH || *k == header::IF_UNMODIFIED_SINCE || *k == header::IF_NONE_MATCH || *k == header::IF_MODIFIED_SINCE {
                bits |= Self::PRECOND;
            } else if *k == H_CONTENT_MD5 {
                bits |= Self::CONTENT_MD5;
            } else if *k == header::CONTENT_TYPE
                || *k == header::CONTENT_ENCODING
                || *k == header::CONTENT_DISPOSITION
                || *k == header::CONTENT_LANGUAGE
                || *k == header::CACHE_CONTROL
                || *k == header::EXPIRES
            {
                bits |= Self::STORED_HDR;
            } else if k.as_str() == replicate::REPLICA {
                bits |= Self::REPLICA;
            } else if k.as_str().starts_with("x-amz-") {
                let s = k.as_str();
                if s == "x-amz-security-token" {
                    bits |= Self::SECURITY_TOKEN;
                } else if *k == H_AMZ_EXPECTED_BUCKET_OWNER {
                    bits |= Self::EXPECTED_OWNER;
                } else if *k == H_AMZ_ACL || s.starts_with("x-amz-grant-") {
                    bits |= Self::ACL_OR_GRANT;
                } else if *k == H_AMZ_COPY_SOURCE {
                    bits |= Self::COPY_SOURCE;
                } else if s == "x-amz-server-side-encryption" || s.starts_with("x-amz-server-side-encryption-") {
                    bits |= Self::SSE;
                } else if *k == H_AMZ_CHECKSUM_MODE {
                    bits |= Self::CHECKSUM_MODE;
                } else if *k == H_AMZ_DECODED_CONTENT_LENGTH || s == "x-amz-trailer" || s == "x-amz-sdk-checksum-algorithm" || s.starts_with("x-amz-checksum-") {
                    bits |= Self::PAYLOAD_EXTRA;
                } else if s.starts_with("x-amz-object-lock-") {
                    bits |= Self::LOCK;
                } else if *k == H_AMZ_TAGGING {
                    bits |= Self::TAGGING;
                } else if *k == H_AMZ_IF_MATCH_MTIME || *k == H_AMZ_IF_MATCH_SIZE {
                    bits |= Self::IF_MATCH_EXTRA;
                } else if s.starts_with("x-amz-meta-") {
                    bits |= Self::STORED_HDR;
                }
            }
        }
        HeaderFlags(bits)
    }

    #[inline]
    fn has(self, bit: u32) -> bool {
        self.0 & bit != 0
    }
}

/// A request body: boxed, so requests can also be made up inside, as for websites.
type InBody = UnsyncBoxBody<Bytes, auth::BodyError>;

fn website_domain() -> Option<String> {
    settings::website_domain()
}

/// Serves one S3 request: from a connection, or made in-process, as SFTP makes them.
pub async fn handle<B>(st: Arc<State>, mut req: Request<B>) -> Result<Response<Body>, Infallible>
where
    B: hyper::body::Body<Data = Bytes, Error: Into<auth::BodyError>> + Send + 'static,
{
    // Settings changed through the admin API, here or on another node, apply from the next request.
    st.refresh_connections();
    // A request to a site: rewritten to its bucket's path, query and credentials dropped.
    let site = website_domain().and_then(|d| website::bucket_of(req.headers().get(header::HOST)?.to_str().ok()?, &d));
    if let Some(bucket) = &site {
        let path = format!("/{bucket}{}", req.uri().path());
        *req.uri_mut() = path.parse().expect("a bucket name of [a-z0-9.-] before a path that parsed");
        req.headers_mut().remove(header::AUTHORIZATION);
    }
    if req.uri().path() == "/_metrics" {
        return Ok(public_metrics(&st, req.headers()).await.unwrap_or_else(|e| e.into_response(false, "/_metrics", "", false)));
    }
    match req.uri().path() {
        "/_health" => return Ok(health(&st, true)),
        "/_health/read" => return Ok(health(&st, false)),
        "/_health/live" => return Ok(Response::builder().header(header::CONTENT_TYPE, "text/plain").body(full("ok\n")).expect("a valid response")),
        _ => {}
    }
    let (began, api, method) = (Instant::now(), if site.is_some() { "Website" } else { api_name(&req) }, method_name(req.method()));
    let flags = HeaderFlags::scan(req.headers());
    let received = if matches!(*req.method(), Method::GET | Method::HEAD) {
        0
    } else {
        req.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse::<u64>().ok()).unwrap_or(0)
    };
    static REQUESTS: AtomicU64 = AtomicU64::new(0);
    // Unique per process, across nodes too: a random part drawn at start, and a counter.
    static RUN: std::sync::LazyLock<u32> = std::sync::LazyLock::new(|| uuid::Uuid::new_v4().as_u128() as u32);
    let mut id = [0u8; 24];
    let request_id = fmt_request_id(*RUN, REQUESTS.fetch_add(1, Ordering::Relaxed), &mut id);
    let head = req.method() == Method::HEAD;
    let uri = req.uri().clone();
    let target = uri.path();
    // What an operator reads to find out why the cluster is stuck needs no leader to answer.
    let diagnostic = req.method() == Method::GET && ["/_admin/v1/cluster", "/_admin/v1/pools", "/_admin/v1/metrics", "/_admin/v1/trace", "/_admin/v1/diagnostics"].contains(&target);
    let header = |name: &HeaderName| req.headers().get(name).and_then(|v: &HeaderValue| v.to_str().ok()).map(str::to_owned);
    let origin = if flags.has(HeaderFlags::ORIGIN) { header(&header::ORIGIN) } else { None };
    let (asked_method, asked_headers) = if origin.is_some() || req.method() == Method::OPTIONS {
        (header(&header::ACCESS_CONTROL_REQUEST_METHOD), header(&header::ACCESS_CONTROL_REQUEST_HEADERS))
    } else {
        (None, None)
    };
    let bucket = percent_decode_fast(target.trim_start_matches('/').split('/').next().unwrap_or("")).ok().filter(|b| !b.is_empty());
    let audit = crate::audit::wanted().then(|| {
        let key = target.trim_start_matches('/').split_once('/').map(|(_, k)| percent_decode_str(k).decode_utf8_lossy().into_owned()).unwrap_or_default();
        let ip = req.extensions().get::<std::net::SocketAddr>().map(|a| a.ip().to_string());
        let access_key = crate::audit::access_key(header(&header::AUTHORIZATION).as_deref(), req.uri().query().unwrap_or(""));
        AuditContext { bucket: bucket.as_deref().unwrap_or_default().to_owned(), key, ip, access_key, user_agent: header(&header::USER_AGENT), request_id: request_id.to_owned() }
    });
    let mut access_log = bucket.as_deref().and_then(|b| {
        let config = st.store.logging_of(b)?;
        let owner = st.store.bucket(b).ok()?.owner.clone();
        Some((config, crate::logging::Record::begin(&req, b, owner, site.is_some(), request_id)))
    });
    let permit = match LIMIT.get().and_then(Option::as_ref) {
        Some(l) if api != "Admin" => {
            let got = match l.slots.clone().try_acquire_owned() {
                Ok(p) => Some(p),
                Err(_) => {
                    let before = l.waiting.fetch_add(1, Ordering::Relaxed);
                    let _waiting = Waiting(&l.waiting);
                    if before >= l.max { None } else { tokio::time::timeout(l.wait, l.slots.clone().acquire_owned()).await.ok().and_then(Result::ok) }
                }
            };
            got.map(Some).ok_or_else(|| S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "SlowDown", "Please reduce your request rate."))
        }
        _ => Ok(None),
    };
    // In a cluster, a node first catches up with every write committed so far; object writes
    // to a bucket it knows need not (see `skips_barrier`).
    let unbarriered = st.store.clustered() && skips_barrier(req.method(), target, req.uri().query().unwrap_or(""), req.headers()) && bucket.as_deref().is_some_and(|b| st.store.bucket(b).is_ok());
    let skip_barrier = diagnostic || unbarriered;
    let track_principal = access_log.is_some() || audit.is_some();
    let (res, code, caller) = CALLER.scope(std::cell::RefCell::new(Caller { unbarriered, track_principal, ..Caller::default() }), async {
        let res = if let Err(e) = &permit {
            THROTTLED.fetch_add(1, Ordering::Relaxed);
            Err(e.clone())
        } else if !skip_barrier && let Err(e) = st.store.barrier().await {
            Err(e)
        } else if site.is_some() {
            website(&st, req.map(|b| b.map_err(Into::into).boxed_unsync()), request_id).await
        } else if req.method() == Method::OPTIONS {
            preflight(&st, bucket.map(|b| b.into_owned()), origin.as_deref(), asked_method.as_deref(), asked_headers.as_deref()).await
        } else {
            // A cross-origin request gets the headers of the rule allowing its method, errors included.
            let cors_method = if origin.is_some() {
                Some(asked_method.unwrap_or_else(|| req.method().as_str().to_owned()))
            } else {
                None
            };
            let mut res = route(&st, req, request_id, flags).await;
            if let (Some(origin), Some(method)) = (origin, cors_method)
                && let Some(bucket) = bucket.map(|b| b.into_owned())
                && let Ok(b) = st.store.bucket(&bucket)
                && let Some(headers) = cors::response_headers(&b.cors, &origin, &method, &[])
            {
                match &mut res {
                    Ok(r) => add_headers(r.headers_mut(), headers),
                    Err(e) => e.headers.extend(headers),
                }
            }
            res
        };
        let code = res.as_ref().err().map(|e| e.code);
        let res = res.unwrap_or_else(|e| e.into_response(head, target, request_id, site.is_some()));
        (res, code, CALLER.with(|c| c.take()))
    })
    .await;
    let mut res = res;
    if let Ok(v) = HeaderValue::from_bytes(request_id.as_bytes()) {
        res.headers_mut().insert(H_AMZ_REQUEST_ID, v);
    }
    let permit = permit.ok().flatten();
    let status = res.status().as_u16();
    let declared = if access_log.is_some() || audit.is_some() {
        res.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    } else {
        None
    };
    let to_head = began.elapsed();
    if let Some((_, r)) = &mut access_log {
        (r.status, r.error, r.turnaround_ms) = (status, code, to_head.as_millis());
        (r.requester, r.acl_required) = (caller.principal.clone(), caller.acl_required);
        r.version_id = res.headers().get(&H_AMZ_VERSION_ID).and_then(|v| v.to_str().ok()).map(str::to_owned);
        if r.key.is_some() && matches!(method, "GET" | "HEAD") {
            r.object_size = declared;
        }
    }
    let principal = caller.principal;
    let extra = (access_log.is_some() || audit.is_some()).then(|| Box::new(BodyReportExtra { access_log, audit, principal, head, declared }));
    // Bytes sent and the request's time are counted when its body ends, or the client leaves.
    let unset = method == "GET" && site.is_none() && code.is_some_and(never_set);
    res.body_mut().report = Some(BodyReport { sent: 0, received, api, method, status, unset, to_head, began, permit, extra });
    Ok(res)
}

/// Whether an error code says that the setting read was never made, rather than that its bucket or
/// object is not there.
fn never_set(code: &str) -> bool {
    matches!(
        code,
        "NoSuchBucketPolicy"
            | "NoSuchConfiguration"
            | "NoSuchCORSConfiguration"
            | "NoSuchLifecycleConfiguration"
            | "NoSuchObjectLockConfiguration"
            | "NoSuchPublicAccessBlockConfiguration"
            | "NoSuchTagSet"
            | "NoSuchWebsiteConfiguration"
            | "ObjectLockConfigurationNotFoundError"
            | "OwnershipControlsNotFoundError"
            | "ReplicationConfigurationNotFoundError"
            | "ServerSideEncryptionConfigurationNotFoundError"
    )
}

#[derive(Default)]
struct Caller {
    principal: Option<String>,
    /// Whether an ACL grant let it through.
    acl_required: bool,
    unbarriered: bool,
    track_principal: bool,
}

tokio::task_local! {
    static CALLER: std::cell::RefCell<Caller>;
}

/// Records who a request's signature proved. Outside a request (tests) there is no record.
fn proved(user: Option<&str>) {
    let _ = CALLER.try_with(|c| {
        let mut c = c.borrow_mut();
        if c.track_principal {
            c.principal = user.map(str::to_owned);
        }
    });
}

fn unbarriered() -> bool {
    CALLER.try_with(|c| c.borrow().unbarriered).unwrap_or(false)
}

fn acl_required() {
    let _ = CALLER.try_with(|c| c.borrow_mut().acl_required = true);
}

fn api_name<B>(req: &Request<B>) -> &'static str {
    let path = req.uri().path().trim_start_matches('/');
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    match () {
        _ if req.method() == Method::OPTIONS => "Preflight",
        _ if bucket.is_empty() => "ListBuckets",
        _ if bucket == admin::PREFIX => "Admin",
        _ => {
            let raw_query = req.uri().query().unwrap_or("");
            if raw_query.is_empty() {
                const EMPTY: Query = Query(Vec::new());
                action(req.method(), !key.is_empty(), &EMPTY).map_or("Other", |a| a.trim_start_matches("s3:"))
            } else {
                action(req.method(), !key.is_empty(), &Query::parse(raw_query)).map_or("Other", |a| a.trim_start_matches("s3:"))
            }
        }
    }
}

/// Whether a request is an object write that may skip the cluster's read barrier: PutObject,
/// UploadPart, CompleteMultipartUpload, DeleteObject and DeleteObjects. The store checks what
/// decides their outcome when it applies them, in the leader's order: the bucket, its
/// versioning, object lock and quota, the upload and its parts, `If-Match`/`If-None-Match`, and
/// for a PutObject without encryption, the bucket's default encryption.
/// What the handler checks before proposing comes from this node's state, which may lag the
/// cluster by about one commit round (milliseconds): a bucket policy, ACL, public access block,
/// ownership, notification or replication rules, or an IAM user or policy
/// changed through another node may not be seen yet. AWS documents bucket configuration and
/// policy changes as eventually consistent too. Copies read their source, and every other
/// request reads or changes configuration, so they keep the barrier.
fn skips_barrier(method: &Method, path: &str, query: &str, h: &HeaderMap) -> bool {
    let path = path.trim_start_matches('/');
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let (has_key, q) = (!key.is_empty(), Query::parse(query));
    if bucket.is_empty() || bucket == admin::PREFIX {
        return false;
    }
    let copies = h.contains_key("x-amz-copy-source") || query.to_ascii_lowercase().contains("x-amz-copy-source");
    match *method {
        Method::PUT => has_key && !copies && (q.0.is_empty() || q.has("uploadId") && q.has("partNumber") && q.only(&["uploadId", "partNumber"])),
        Method::POST if has_key => q.has("uploadId") && q.only(&["uploadId"]),
        Method::POST => q.has("delete") && q.only(&["delete"]),
        Method::DELETE => has_key && q.only(&["versionId"]),
        _ => false,
    }
}

fn method_name(m: &Method) -> &'static str {
    match *m {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::PUT => "PUT",
        Method::POST => "POST",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        _ => "other",
    }
}

/// `/_metrics`: with `OBJELITH_METRICS_TOKEN` set, everything to its bearer; without, open to
/// all but without bucket names and disk paths.
async fn public_metrics(st: &State, h: &HeaderMap) -> Result<Response<Body>, S3Error> {
    let Some(token) = settings::var("OBJELITH_METRICS_TOKEN") else { return metrics_response(st, false).await };
    let sent = h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
    if !auth::constant_time_eq(sent.as_bytes(), token.as_bytes()) {
        return Err(S3Error::access_denied());
    }
    metrics_response(st, true).await
}

pub(crate) async fn metrics_response(st: &State, detailed: bool) -> Result<Response<Body>, S3Error> {
    let disks = &st.store.disks;
    let mut gauges = Vec::new();
    for (d, e) in disks.endpoints.iter().enumerate() {
        let disk = if detailed { e.to_string() } else { d.to_string() };
        let labels = format!("{{disk=\"{}\"}}", metrics::escape_label(&disk));
        gauges.push(("disk_online", "Whether a disk is online (1) or offline (0).", labels, if disks.is_online(d) { 1.0 } else { 0.0 }));
    }
    gauges.push(("leader", "Whether this node leads the cluster: runs lifecycle rules, webhook delivery and scrubs (always 1 alone).", String::new(), if st.store.leads() { 1.0 } else { 0.0 }));
    for p in &disks.pools {
        let labels = format!("{{pool=\"{:04x}\"}}", p.tag);
        gauges.push(("data_shards", "Data shards per block (K), per pool.", labels.clone(), p.data as f64));
        gauges.push(("parity_shards", "Parity shards per block (M), per pool: how many of its disks may fail.", labels, p.parity as f64));
    }
    let buckets = db(st, |s| s.list_buckets()).await?.len();
    let queued = db(st, |s| s.queued_event_count()).await?;
    gauges.push(("events_queued", "Event records and replication jobs waiting for delivery.", String::new(), queued as f64));
    let parked = db(st, |s| s.parked_event_count()).await?;
    gauges.push(("events_parked", "Event records and replication jobs set aside after their target refused them; see GET /_admin/v1/queue.", String::new(), parked as f64));
    gauges.push(("buckets", "Buckets.", String::new(), buckets as f64));
    for (bucket, bytes, versions) in if detailed { db(st, |s| s.usage()).await? } else { Vec::new() } {
        let labels = format!("{{bucket=\"{}\"}}", metrics::escape_label(&bucket));
        gauges.push(("bucket_usage_bytes", "Bytes in a bucket's object versions, noncurrent ones included.", labels.clone(), bytes as f64));
        gauges.push(("bucket_objects", "Object versions in a bucket, delete markers included.", labels, versions as f64));
    }
    gauges.push(("uptime_seconds", "Seconds since the server started.", String::new(), ((unix_ms() - *crate::STARTED_UNIX_MS) / 1000) as f64));
    // The second field of /proc/self/statm is the resident set, in pages (4 KiB on the platforms objelith targets).
    if let Some(pages) = std::fs::read_to_string("/proc/self/statm").ok().and_then(|s| s.split(' ').nth(1)?.parse::<f64>().ok()) {
        gauges.push(("resident_memory_bytes", "Resident memory of the process.", String::new(), pages * 4096.0));
    }
    Ok(Response::builder().header(header::CONTENT_TYPE, "text/plain; version=0.0.4").body(full(metrics::METRICS.render(&gauges)))?)
}

fn add_headers(map: &mut HeaderMap, headers: Vec<(&'static str, String)>) {
    for (k, v) in headers {
        map.insert(k, header::HeaderValue::from_str(&v).expect("CORS header values are printable ASCII"));
    }
}

/// A CORS preflight (OPTIONS): unauthenticated, answered from the bucket's CORS rules.
async fn preflight(st: &State, bucket: Option<String>, origin: Option<&str>, method: Option<&str>, headers: Option<&str>) -> Result<Response<Body>, S3Error> {
    let (Some(bucket), Some(origin), Some(method)) = (bucket, origin, method) else {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "BadRequest", "Insufficient information. Origin request header and Access-Control-Request-Method are needed."));
    };
    let b = st.store.bucket(&bucket)?;
    let rules = &b.cors;
    let headers: Vec<&str> = headers.map(|h| h.split(',').map(str::trim).filter(|h| !h.is_empty()).collect()).unwrap_or_default();
    let allowed = cors::response_headers(rules, origin, method, &headers)
        .ok_or_else(|| S3Error::new(StatusCode::FORBIDDEN, "AccessForbidden", "CORSResponse: This CORS request is not allowed. This is usually because the evalution of Origin, request method / Access-Control-Request-Method or Access-Control-Request-Headers are not whitelisted by the resource's CORS spec."))?;
    let mut res = Response::new(empty());
    add_headers(res.headers_mut(), allowed);
    Ok(res)
}

/// A request to a site, as an anonymous GET of the object at its path, or of the index document
/// for a path ending in `/`. A 4xx error shows the error document, if there is one.
async fn website(st: &State, req: Request<InBody>, request_id: &str) -> Result<Response<Body>, S3Error> {
    let (parts, _) = req.into_parts();
    let path = parts.uri.path();
    let (bucket, raw_key) = path[1..].split_once('/').unwrap_or((&path[1..], ""));
    if parts.method != Method::GET && parts.method != Method::HEAD {
        return Err(S3Error::new(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "The specified method is not allowed against this resource."));
    }
    let b = bucket.to_owned();
    let no_site = || S3Error::new(StatusCode::NOT_FOUND, "NoSuchWebsiteConfiguration", "The specified bucket does not have a website configuration");
    let (index, error) = match db(st, move |s| s.website(&b)).await?.ok_or_else(no_site)? {
        website::Website::Redirect { host, protocol } => {
            let to = format!("{}://{host}/{raw_key}", protocol.as_deref().unwrap_or("http"));
            return Ok(Response::builder().status(StatusCode::MOVED_PERMANENTLY).header(header::LOCATION, to).body(empty())?);
        }
        website::Website::Site { index, error } => (index, error),
    };
    let get = |method: Method, raw_key: &str, headers: Option<&HeaderMap>| -> Result<Request<InBody>, S3Error> {
        let mut r = Request::new(Empty::<Bytes>::new().map_err(|never| match never {}).boxed_unsync());
        *r.method_mut() = method;
        *r.uri_mut() = format!("/{bucket}/{raw_key}").parse().map_err(|_| S3Error::new(StatusCode::BAD_REQUEST, "InvalidURI", "Couldn't parse the specified URI."))?;
        if let Some(h) = headers {
            *r.headers_mut() = h.clone();
        }
        if let Some(a) = parts.extensions.get::<std::net::SocketAddr>() {
            r.extensions_mut().insert(*a);
        }
        Ok(r)
    };
    let index = utf8_percent_encode(&index, NON_ALPHANUMERIC).to_string();
    let page = if raw_key.is_empty() || raw_key.ends_with('/') { format!("{raw_key}{index}") } else { raw_key.to_owned() };
    let e = match Box::pin(route(st, get(parts.method.clone(), &page, Some(&parts.headers))?, request_id, HeaderFlags::scan(&parts.headers))).await {
        Ok(res) => return Ok(res),
        Err(e) => e,
    };
    let missing = e.status == StatusCode::NOT_FOUND || e.status == StatusCode::FORBIDDEN;
    // A folder named without its `/`: send the browser into it, so relative links work.
    if missing && page == raw_key && Box::pin(route(st, get(Method::HEAD, &format!("{raw_key}/{index}"), None)?, request_id, HeaderFlags::default())).await.is_ok() {
        return Ok(Response::builder().status(StatusCode::FOUND).header(header::LOCATION, format!("/{raw_key}/")).body(empty())?);
    }
    if e.status.is_client_error()
        && let Some(doc) = error
        && let Ok(mut res) = Box::pin(route(st, get(parts.method.clone(), &utf8_percent_encode(&doc, NON_ALPHANUMERIC).to_string(), None)?, request_id, HeaderFlags::default())).await
    {
        *res.status_mut() = e.status;
        return Ok(res);
    }
    Err(e)
}

async fn route<B>(st: &State, req: Request<B>, request_id: &str, flags: HeaderFlags) -> Result<Response<Body>, S3Error>
where
    B: hyper::body::Body<Data = Bytes, Error: Into<auth::BodyError>> + Send + 'static,
{
    let mut reads = Vec::new();
    let res = route_limited(st, req, request_id, flags, &mut reads).await?;
    if !reads.is_empty()
        && let Some(n) = res.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok())
    {
        for (subject, limits) in &reads {
            rate::charge_read(subject, limits, n);
        }
    }
    Ok(res)
}

fn limit(subject: String, requests: Option<u32>, limits: rate::Limits, op: &rate::Op, reads: &mut Vec<(String, rate::Limits)>) -> Result<(), S3Error> {
    rate::admit(&subject, requests, &limits, op)?;
    if op.read && limits.read_bytes.is_some() {
        reads.push((subject, limits));
    }
    Ok(())
}

fn limit_caller(user: Option<&auth::User>, ip: Option<std::net::IpAddr>, op: &rate::Op, reads: &mut Vec<(String, rate::Limits)>) -> Result<(), S3Error> {
    if let Some(u) = user {
        let r = u.rate.or_else(|| rate::default("OBJELITH_RATE_KEY"));
        if r.is_some() || u.limits != rate::Limits::default() {
            limit(format!("key/{}", u.creds.access_key), r, u.limits, op, reads)?;
        }
    } else if let (Some(ip), Some(r)) = (ip, rate::default("OBJELITH_RATE_ANONYMOUS")) {
        limit(format!("ip/{ip}"), Some(r), rate::Limits::default(), op, reads)?;
    }
    Ok(())
}

fn limit_bucket(bucket: &str, requests: Option<u32>, limits: rate::Limits, op: &rate::Op, reads: &mut Vec<(String, rate::Limits)>) -> Result<(), S3Error> {
    let r = requests.or_else(|| rate::default("OBJELITH_RATE_BUCKET"));
    if r.is_some() || limits != rate::Limits::default() {
        limit(format!("bucket/{bucket}"), r, limits, op, reads)?;
    }
    Ok(())
}

async fn route_limited<B>(st: &State, req: Request<B>, request_id: &str, mut flags: HeaderFlags, reads: &mut Vec<(String, rate::Limits)>) -> Result<Response<Body>, S3Error>
where
    B: hyper::body::Body<Data = Bytes, Error: Into<auth::BodyError>> + Send + 'static,
{
    let (parts, body) = req.into_parts();
    let box_body = |b: B| b.map_err(Into::into).boxed_unsync();
    let ip = parts.extensions.get::<std::net::SocketAddr>().map(|a| a.ip());
    let (method, uri, mut h) = (parts.method, parts.uri, parts.headers);
    let raw_query = uri.query().unwrap_or("");
    // Browser uploads carry their authorization in the form.
    if method == Method::POST && raw_query.is_empty() && h.get(header::CONTENT_TYPE).is_some_and(|v| v.as_bytes().starts_with(b"multipart/form-data")) {
        let bucket = percent_decode_fast(uri.path().trim_matches('/')).map_err(|_| S3Error::invalid_argument("Invalid bucket name"))?;
        if !bucket.is_empty() && !bucket.contains('/') {
            let origin = Origin { request_id: request_id.to_owned(), ip, principal: String::new(), source: notify::Source::Client };
            return post_object(st, bucket.into_owned(), &h, box_body(body), ip, origin).await;
        }
    }
    let mut users = st.users();
    if method == Method::POST && oidc::is_sts(&method, uri.path(), &h) {
        let form = Payload::new(box_body(body), auth::Mode::Unsigned, &h)?.read_all(64 << 10).await?;
        return oidc::sts(&form, &users, request_id).await;
    }
    if uri.path().starts_with(iceberg::PREFIX) {
        let payload = Payload::new(box_body(body), auth::Mode::Unsigned, &h)?;
        return Ok(iceberg::handle(st, &method, uri.path(), raw_query, &h, payload, ip, request_id).await);
    }
    if (flags.has(HeaderFlags::SECURITY_TOKEN) || !raw_query.is_empty())
        && let Some(session) = oidc::session_user(&h, raw_query, unix_ms() / 1000)?
    {
        users = Arc::new(users.with_session(session));
    }
    let (mode, mut user) = match auth::verify(&users, method.as_str(), uri.path(), raw_query, &h, unix_ms() / 1000)? {
        Some((mode, user)) => (mode, Some(user)),
        None => (auth::Mode::Unsigned, None),
    };
    if let Some((limited, key)) = user.and_then(|u| Some((users.signed_with(u)?, u.creds.access_key.clone()))) {
        users = Arc::new(limited);
        user = users.get(&key);
    }
    let (who, anonymous) = (user.map(|u| u.id.as_str()), user.is_none());
    proved(who);
    let mut origin_source = notify::Source::Client;
    if !flags.has(HeaderFlags::AUTH) && !raw_query.is_empty() {
        query_headers(&mut h, raw_query)?;
        flags = HeaderFlags::scan(&h);
    }
    let make_payload = |b: B, mode: auth::Mode, h: &HeaderMap| {
        if !flags.has(HeaderFlags::PAYLOAD_EXTRA) {
            Ok(Payload::new_plain(box_body(b), mode))
        } else {
            Payload::new(box_body(b), mode, h)
        }
    };
    let q = Query::parse(raw_query);
    let path = percent_decode_fast(uri.path())
        .map_err(|_| S3Error::new(StatusCode::BAD_REQUEST, "InvalidURI", "Couldn't parse the specified URI."))?;
    let path = path.strip_prefix('/').unwrap_or(&path);
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    if bucket == admin::PREFIX {
        let payload = make_payload(body, mode, &h)?;
        return admin::handle(st, &method, key, payload, user, &users).await;
    }
    let is_read = matches!(method, Method::GET | Method::HEAD);
    let op = rate::Op {
        read: is_read,
        list: method == Method::GET && !bucket.is_empty() && key.is_empty() && (q.only(LIST_PARAMS) || q.has("versions") || q.has("uploads")),
        delete: method == Method::DELETE || (method == Method::POST && q.has("delete")),
        bytes_in: if is_read {
            0
        } else {
            (if flags.has(HeaderFlags::PAYLOAD_EXTRA) { h.get(&H_AMZ_DECODED_CONTENT_LENGTH) } else { None })
                .or_else(|| h.get(header::CONTENT_LENGTH))
                .and_then(|v| v.to_str().ok()?.parse().ok())
                .unwrap_or(0)
        },
    };
    limit_caller(user, ip, &op, reads)?;
    const LIST_PARAMS: &[&str] = &["list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "encoding-type", "fetch-owner", "marker"];
    const VERSION_LIST_PARAMS: &[&str] = &["versions", "prefix", "delimiter", "max-keys", "key-marker", "version-id-marker", "encoding-type"];
    const UNSERVED: &[&str] = &[
        "accelerate", "analytics", "intelligent-tiering", "metrics", "requestPayment",
        "versions", "uploads",
    ];
    const UPLOAD_LIST_PARAMS: &[&str] = &["uploads", "prefix", "delimiter", "max-uploads", "key-marker", "upload-id-marker", "encoding-type"];
    // The IAM action and the handler each pick an operation by subresource, in their own order:
    // with two subresources, a request could be authorized as one operation and run as another.
    const SUBRESOURCES: &[&str] = &[
        "acl", "attributes", "cors", "delete", "encryption", "inventory", "legal-hold", "lifecycle", "location", "logging", "notification", "object-lock", "ownershipControls",
        "policy", "policyStatus", "publicAccessBlock", "replication", "restore", "retention", "select", "tagging", "torrent", "uploadId", "uploads",
        "versioning", "versions", "website",
    ];
    if q.0.len() > 1 && q.0.iter().filter(|(k, _)| SUBRESOURCES.contains(&k.as_str()) || UNSERVED.contains(&k.as_str())).count() > 1 {
        return Err(S3Error::invalid_argument("a request takes at most one subresource"));
    }
    if anonymous && bucket.is_empty() {
        return match method {
            Method::GET if q.0.is_empty() => xml(format!("{XML_DECL}<ListAllMyBucketsResult{XMLNS}>{}<Buckets></Buckets></ListAllMyBucketsResult>", owner_xml(""))),
            _ => Err(S3Error::access_denied()),
        };
    }
    let request = |action, b: &str, k: &str| policy::Request { action, resource: arn(b, k), user: who, headers: &h, query: &q.0, ip, tags: None, source: None, at_best: false };
    // DeleteObjects authorizes each key.
    let mut meta: Option<Arc<BucketMeta>> = None;
    if !bucket.is_empty() && !(method == Method::POST && q.has("delete")) {
        // Only owners may make requests objelith has no action name for; the handlers refuse most.
        let a = action(&method, !key.is_empty(), &q).unwrap_or("s3:Unknown");
        // Fast path for root on an existing bucket without a bucket policy: skips ARN allocation
        // and policy evaluation while preserving exact semantics (root takes no IAM policies and
        // bypasses writer_owned).
        let fast_root = who == Some(auth::ROOT) && a != "s3:CreateBucket" && !flags.has(HeaderFlags::COPY_SOURCE) && !flags.has(HeaderFlags::REPLICA);
        if fast_root {
            let b = st.store.bucket(bucket)?;
            if b.policy.is_none() {
                meta = Some(b);
            } else {
                meta = authorize(st, &users, &request(a, bucket, key), bucket, key, &q).await?;
                authorize_side_actions(meta.as_deref(), request(a, bucket, key), side_actions(&method, !key.is_empty(), &q, &h), &users)?;
            }
        } else {
            meta = authorize(st, &users, &request(a, bucket, key), bucket, key, &q).await?;
            authorize_side_actions(meta.as_deref(), request(a, bucket, key), side_actions(&method, !key.is_empty(), &q, &h), &users)?;
            if flags.has(HeaderFlags::REPLICA)
                && matches!(verdict(meta.as_deref(), &request("s3:ReplicateObject", bucket, key), who.and_then(|u| users.identity(u)).as_deref(), &users), Verdict::Allow)
            {
                origin_source = replicate::written(&h).filter(|_| st.store.past_1_0_2()).map_or(notify::Source::UndatedReplica, notify::Source::ReplicaOf);
            }
            if method == Method::PUT && flags.has(HeaderFlags::COPY_SOURCE) {
                if anonymous {
                    return Err(S3Error::access_denied());
                }
                let (b, k, v) = copy_source(&h)?;
                // The version the copy reads, whose ACL and tags decide.
                let source = Query(v.map(|v| ("versionId".to_owned(), version_ref_id(v))).into_iter().collect());
                authorize(st, &users, &request(if v.is_some() { "s3:GetObjectVersion" } else { "s3:GetObject" }, &b, &k), &b, &k, &source).await?;
            }
        }
    }
    let limits = match &meta {
        Some(m) => Some((m.rate, m.limits)),
        None if method == Method::POST && q.has("delete") => st.store.bucket(bucket).ok().map(|m| (m.rate, m.limits)),
        None => None,
    };
    if let Some((r, l)) = limits {
        limit_bucket(bucket, r, l, &op, reads)?;
    }
    if flags.has(HeaderFlags::EXPECTED_OWNER)
        && let (Some(want), Some(m)) = (h.get(&H_AMZ_EXPECTED_BUCKET_OWNER), &meta)
        && want.as_bytes() != m.owner.as_bytes()
    {
        return Err(S3Error::access_denied());
    }
    let block = meta.as_ref().and_then(|m| m.public_block).unwrap_or_default();
    if block.block_public_acls && flags.has(HeaderFlags::ACL_OR_GRANT) && access::from_headers(&h, "")?.is_some_and(|a| access::is_public(Some(&a))) {
        return Err(S3Error::access_denied());
    }
    let owner = meta.as_ref().map_or(auth::ROOT, |m| m.owner.as_str());
    let make_origin = || Origin { request_id: request_id.to_owned(), ip, principal: who.unwrap_or_default().to_owned(), source: origin_source.clone() };

    // Hot path for object GET/HEAD: avoids allocating owned `bucket`, `key`, `owner`, or `Origin`.
    if !bucket.is_empty() && !key.is_empty() && is_read && q.0.iter().all(|(k, _)| k.starts_with("response-") || k == "versionId" || k == "partNumber") {
        if key.len() > 1024 {
            return Err(S3Error::new(StatusCode::BAD_REQUEST, "KeyTooLongError", "Your key is too long"));
        }
        if anonymous && q.0.iter().any(|(k, _)| k.starts_with("response-")) {
            return Err(S3Error::invalid_request("Request specific response headers cannot be used for anonymous GET requests."));
        }
        return get_object(st, bucket, key, &h, &q, flags, method == Method::HEAD, Some(make_origin)).await;
    }

    let (bucket, key) = (bucket.to_owned(), key.to_owned());
    let owner = owner.to_owned();
    let origin = make_origin();

    if bucket.is_empty() {
        return match method {
            Method::GET if q.only(&["max-buckets", "continuation-token", "prefix", "bucket-region"]) => list_buckets(st, &users, user.expect("anonymous callers are answered above"), &h, &q).await,
            _ => Err(S3Error::not_implemented()),
        };
    }
    if key.is_empty() {
        return match method {
            Method::PUT if q.0.is_empty() => create_bucket(st, bucket, &h, make_payload(body, mode, &h)?, user.expect("anonymous callers may not create buckets"), meta.as_deref()).await,
            Method::DELETE if q.0.is_empty() => st.store.delete_bucket(&bucket).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::HEAD if q.0.is_empty() => st.store.bucket(&bucket).and_then(|_| status(StatusCode::OK)),
            Method::GET if q.has("location") => {
                st.store.bucket(&bucket)?;
                // us-east-1 is named by an empty constraint, as AWS does.
                let region = region().filter(|r| r != "us-east-1").unwrap_or_default();
                xml(format!("{XML_DECL}<LocationConstraint{XMLNS}>{}</LocationConstraint>", esc(&region)))
            }
            Method::GET if q.has("versioning") => get_versioning(st, bucket).await,
            Method::PUT if q.has("versioning") => put_versioning(st, bucket, make_payload(body, mode, &h)?).await,
            Method::GET if q.has("tagging") => {
                let b = st.store.bucket(&bucket)?;
                if b.tags.is_empty() {
                    return Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchTagSet", "The TagSet does not exist"));
                }
                xml(tagging_xml(&b.tags))
            }
            Method::PUT if q.has("tagging") => {
                let tags = read_tagging(make_payload(body, mode, &h)?, 50).await?;
                st.store.update_bucket(&bucket, BucketChange::Tags(tags)).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::DELETE if q.has("tagging") => {
                st.store.update_bucket(&bucket, BucketChange::Tags(Vec::new())).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::GET if q.has("versions") && q.only(VERSION_LIST_PARAMS) => list_object_versions(st, bucket, &q, &owner).await,
            Method::GET if q.has("uploads") && q.only(UPLOAD_LIST_PARAMS) => list_uploads(st, bucket, &q, &owner).await,
            Method::GET if q.only(LIST_PARAMS) => list_objects(st, bucket, &q, &owner).await,
            Method::POST if q.has("delete") => {
                let meta = st.store.bucket(&bucket)?;
                if h.get(&H_AMZ_EXPECTED_BUCKET_OWNER).is_some_and(|want| want.as_bytes() != meta.owner.as_bytes()) {
                    return Err(S3Error::access_denied());
                }
                let identity = who.and_then(|u| users.identity(u));
                // As for one key: a policy on the objects' tags reads each key's tags.
                let uses_tags = meta.policy.as_ref().is_some_and(Policy::uses_object_tags) || identity.iter().flatten().any(|p| p.uses_object_tags());
                let allowed = |action: &'static str, key: &str, tags: Option<&[(String, String)]>| {
                    verdict(Some(&meta), &policy::Request { tags, ..request(action, &bucket, key) }, identity.as_deref(), &users) == Verdict::Allow
                };
                delete_objects(st, &bucket, &meta, &h, make_payload(body, mode, &h)?, allowed, uses_tags, &origin).await
            }
            Method::GET if q.has("object-lock") => get_object_lock(st, bucket).await,
            Method::GET if q.has("lifecycle") => {
                let b = st.store.bucket(&bucket)?;
                if b.lifecycle.is_empty() {
                    return Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchLifecycleConfiguration", "The lifecycle configuration does not exist"));
                }
                xml(format!("{XML_DECL}{}", lifecycle::render(&b.lifecycle)))
            }
            Method::PUT if q.has("lifecycle") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(1 << 20).await?).map_err(|_| S3Error::malformed_xml())?;
                let rules = lifecycle::parse(&body, || uuid::Uuid::new_v4().simple().to_string(), &st.remotes().tiers)?;
                st.store.update_bucket(&bucket, BucketChange::Lifecycle(rules)).await?;
                status(StatusCode::OK)
            }
            Method::DELETE if q.has("lifecycle") => {
                st.store.update_bucket(&bucket, BucketChange::Lifecycle(Vec::new())).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::PUT if q.has("object-lock") => put_object_lock(st, bucket, make_payload(body, mode, &h)?).await,
            Method::GET if q.has("encryption") => {
                let b = st.store.bucket(&bucket)?;
                let mode = b.encryption.as_ref().ok_or_else(|| {
                    S3Error::new(StatusCode::NOT_FOUND, "ServerSideEncryptionConfigurationNotFoundError", "The server side encryption configuration was not found")
                })?;
                xml(encryption_xml(mode))
            }
            Method::PUT if q.has("encryption") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let mode = parse_encryption(&body)?;
                st.keys.require_kms()?;
                st.store.update_bucket(&bucket, BucketChange::Encryption(Some(mode))).await?;
                status(StatusCode::OK)
            }
            Method::GET if q.has("acl") => xml(format!("{XML_DECL}{}", access::render(st.store.bucket(&bucket)?.acl.as_ref(), &owner))),
            Method::PUT if q.has("acl") => {
                let acl = read_acl(st, &bucket, &h, make_payload(body, mode, &h)?, block.block_public_acls, &owner).await?;
                st.store.update_bucket(&bucket, BucketChange::Acl(Some(acl))).await?;
                status(StatusCode::OK)
            }
            Method::GET if q.has("policy") => {
                let b = st.store.bucket(&bucket)?;
                let p = b.policy.as_ref().ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchBucketPolicy", "The bucket policy does not exist"))?;
                Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(p.raw.clone()))?)
            }
            Method::PUT if q.has("policy") => {
                let raw = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::new(StatusCode::BAD_REQUEST, "MalformedPolicy", "Policies must be valid JSON"))?;
                let p = policy::parse(&raw, &bucket)?;
                if block.block_public_policy && p.is_public() {
                    return Err(S3Error::access_denied());
                }
                st.store.update_bucket(&bucket, BucketChange::Policy(Some(p))).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::DELETE if q.has("policy") => st.store.update_bucket(&bucket, BucketChange::Policy(None)).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::GET if q.has("policyStatus") => {
                let b = st.store.bucket(&bucket)?;
                let public = b.policy.as_ref().is_some_and(|p| p.is_public()) || access::is_public(b.acl.as_ref());
                xml(format!("{XML_DECL}<PolicyStatus{XMLNS}><IsPublic>{public}</IsPublic></PolicyStatus>"))
            }
            Method::GET if q.has("ownershipControls") => {
                let o = st.store.ownership(&bucket)?;
                let o = o.ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "OwnershipControlsNotFoundError", "The bucket ownership controls were not found"))?;
                xml(format!("{XML_DECL}<OwnershipControls{XMLNS}><Rule><ObjectOwnership>{}</ObjectOwnership></Rule></OwnershipControls>", o.name()))
            }
            Method::PUT if q.has("ownershipControls") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let [rule] = xml_tags(&body, "Rule")[..] else { return Err(S3Error::malformed_xml()) };
                let o = xml_tags(rule, "ObjectOwnership").first().ok_or_else(S3Error::malformed_xml)?.trim().to_owned();
                st.store.update_bucket(&bucket, BucketChange::Ownership(Some(store::Ownership::parse(&o)?))).await?;
                status(StatusCode::OK)
            }
            Method::DELETE if q.has("ownershipControls") => st.store.update_bucket(&bucket, BucketChange::Ownership(None)).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::GET if q.has("logging") => {
                let config = db(st, move |s| s.logging(&bucket)).await?;
                let res = Response::builder().header(header::CONTENT_TYPE, "application/xml");
                let res = match &config {
                    Some(c) => res.header(header::LAST_MODIFIED, http_date(c.changed)),
                    None => res,
                };
                Ok(res.body(full(crate::logging::render(config.as_ref())))?)
            }
            Method::PUT if q.has("logging") => put_logging(st, &bucket, make_payload(body, mode, &h)?, who, &users).await,
            Method::GET if q.has("inventory") => {
                let b = st.store.bucket(&bucket)?;
                match q.get("id") {
                    None => xml(crate::inventory::render_list(&b.inventory)),
                    Some(id) => xml(crate::inventory::render(b.inventory.iter().find(|c| c.id == id).ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchConfiguration", "The specified configuration does not exist."))?)),
                }
            }
            Method::PUT if q.has("inventory") => {
                let id = q.get("id").filter(|i| !i.is_empty()).ok_or_else(|| S3Error::invalid_argument("An inventory configuration needs an id"))?.to_owned();
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let config = crate::inventory::parse(&body, &id)?;
                let dest = st.store.bucket(&config.destination).map_err(|e| if e.code == "NoSuchBucket" { S3Error::invalid_argument("The inventory's destination bucket does not exist") } else { e })?;
                if users.account(&dest.owner) != users.account(&meta.as_ref().ok_or_else(S3Error::access_denied)?.owner) {
                    return Err(S3Error::invalid_argument("The inventory's destination bucket must belong to the same account"));
                }
                st.store.update_bucket(&bucket, BucketChange::PutInventory(config)).await.and_then(|()| status(StatusCode::OK))
            }
            Method::DELETE if q.has("inventory") => {
                let id = q.get("id").ok_or_else(|| S3Error::invalid_argument("Deleting an inventory configuration needs its id"))?.to_owned();
                st.store.update_bucket(&bucket, BucketChange::DeleteInventory(id)).await.and_then(|()| status(StatusCode::NO_CONTENT))
            }
            Method::GET if q.has("publicAccessBlock") => {
                let b = st.store.bucket(&bucket)?.public_block;
                let b = b.ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchPublicAccessBlockConfiguration", "The public access block configuration was not found"))?;
                xml(format!("{XML_DECL}{}", b.render()))
            }
            Method::PUT if q.has("publicAccessBlock") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let b = policy::PublicBlock::parse(&body)?;
                st.store.update_bucket(&bucket, BucketChange::PublicBlock(Some(b))).await.and_then(|()| status(StatusCode::OK))
            }
            Method::DELETE if q.has("publicAccessBlock") => st.store.update_bucket(&bucket, BucketChange::PublicBlock(None)).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::GET if q.has("notification") => xml(format!("{XML_DECL}{}", notify::render(&st.store.bucket(&bucket)?.notification))),
            Method::PUT if q.has("notification") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let rules = notify::parse(&body, &st.targets(), || uuid::Uuid::new_v4().simple().to_string())?;
                st.store.update_bucket(&bucket, BucketChange::Notification(rules)).await?;
                status(StatusCode::OK)
            }
            Method::GET if q.has("replication") => {
                let b = st.store.bucket(&bucket)?;
                if b.replication.is_empty() {
                    return Err(S3Error::new(StatusCode::NOT_FOUND, "ReplicationConfigurationNotFoundError", "The replication configuration was not found"));
                }
                xml(format!("{XML_DECL}{}", replicate::render(&b.replication)))
            }
            Method::PUT if q.has("replication") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                let rules = replicate::parse(&body, &st.remotes())?;
                let old = st.store.bucket(&bucket)?.replication.clone();
                st.store.update_bucket(&bucket, BucketChange::Replication(rules.clone())).await?;
                replicate::backfill(st, &bucket, &old, &rules).await?;
                status(StatusCode::OK)
            }
            Method::DELETE if q.has("replication") => st.store.update_bucket(&bucket, BucketChange::Replication(Vec::new())).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::GET if q.has("cors") => {
                let b = st.store.bucket(&bucket)?;
                if b.cors.is_empty() {
                    return Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchCORSConfiguration", "The CORS configuration does not exist"));
                }
                xml(format!("{XML_DECL}{}", cors::render(&b.cors)))
            }
            Method::PUT if q.has("cors") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                st.store.update_bucket(&bucket, BucketChange::Cors(cors::parse(&body)?)).await?;
                status(StatusCode::OK)
            }
            Method::DELETE if q.has("cors") => {
                st.store.update_bucket(&bucket, BucketChange::Cors(Vec::new())).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::GET if q.has("website") => {
                let site = db(st, move |s| s.website(&bucket)).await?;
                let site = site.ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchWebsiteConfiguration", "The specified bucket does not have a website configuration"))?;
                xml(format!("{XML_DECL}{}", website::render(&site)))
            }
            Method::PUT if q.has("website") => {
                let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
                st.store.update_bucket(&bucket, BucketChange::Website(Some(website::parse(&body)?))).await?;
                status(StatusCode::OK)
            }
            Method::DELETE if q.has("website") => {
                st.store.update_bucket(&bucket, BucketChange::Website(None)).await?;
                status(StatusCode::NO_CONTENT)
            }
            Method::DELETE if q.has("encryption") => {
                st.store.update_bucket(&bucket, BucketChange::Encryption(None)).await?;
                status(StatusCode::NO_CONTENT)
            }
            // Like S3, a listing ignores query parameters it does not know; subresources objelith
            // does not serve stay unimplemented.
            Method::GET if !UNSERVED.iter().any(|r| q.has(r)) => list_objects(st, bucket, &q, &owner).await,
            _ => Err(S3Error::not_implemented()),
        };
    }
    if key.len() > 1024 {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "KeyTooLongError", "Your key is too long"));
    }
    match method {
        Method::PUT if h.contains_key(&H_AMZ_COPY_SOURCE) && q.0.is_empty() => copy_object(st, bucket, key, &h, &origin).await,
        Method::PUT if h.contains_key(&H_AMZ_COPY_SOURCE) && q.has("uploadId") => upload_part_copy(st, bucket, key, &q, &h).await,
        Method::PUT if q.has("uploadId") && q.has("partNumber") => upload_part(st, bucket, key, &q, &h, make_payload(body, mode, &h)?).await,
        Method::GET if q.has("uploadId") => list_parts(st, bucket, key, &q, &owner).await,
        Method::GET if q.has("torrent") => Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchKey", "Torrents are not supported")),
        Method::GET if q.has("attributes") && q.only(&["attributes", "versionId"]) => object_attributes(st, bucket, key, &q, &h).await,
        Method::GET if q.has("acl") && q.only(&["acl", "versionId"]) => {
            let version = version_param(&q)?;
            let (meta, _, _) = db(st, move |s| s.get(&bucket, &key, version, false)).await?;
            xml(format!("{XML_DECL}{}", access::render(meta.acl.as_ref(), meta.owner.as_deref().unwrap_or(&owner))))
        }
        Method::PUT if q.has("acl") && q.only(&["acl", "versionId"]) => {
            let version = version_param(&q)?;
            let (b, k) = (bucket.clone(), key.clone());
            let object_owner = db(st, move |s| s.get(&b, &k, version, false)).await?.0.owner.clone();
            let acl = read_acl(st, &bucket, &h, make_payload(body, mode, &h)?, block.block_public_acls, object_owner.as_deref().unwrap_or(&owner)).await?;
            st.store.update_version(&bucket, &key, version, VersionChange::Acl(Some(acl))).await?;
            status(StatusCode::OK)
        }
        Method::GET if q.has("tagging") && q.only(&["tagging", "versionId"]) => {
            let version = version_param(&q)?;
            let (meta, _, _) = db(st, move |s| s.get(&bucket, &key, version, false)).await?;
            let res = Response::builder().header(header::CONTENT_TYPE, "application/xml").header("x-amz-version-id", meta.version_id());
            Ok(res.body(full(tagging_xml(&meta.tags)))?)
        }
        Method::GET if q.has("retention") && q.only(&["retention", "versionId"]) => {
            let version = version_param(&q)?;
            let (meta, _, _) = db(st, move |s| lock_enabled(s, &bucket).and_then(|()| s.get(&bucket, &key, version, false))).await?;
            let r = meta.retention.as_ref().ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchObjectLockConfiguration", "The specified object does not have a ObjectLock configuration"))?;
            xml(format!("{XML_DECL}<Retention{XMLNS}><Mode>{}</Mode><RetainUntilDate>{}</RetainUntilDate></Retention>", lock_mode_name(r.mode), iso8601(r.until)))
        }
        Method::GET if q.has("legal-hold") && q.only(&["legal-hold", "versionId"]) => {
            let version = version_param(&q)?;
            let (meta, _, _) = db(st, move |s| lock_enabled(s, &bucket).and_then(|()| s.get(&bucket, &key, version, false))).await?;
            xml(format!("{XML_DECL}<LegalHold{XMLNS}><Status>{}</Status></LegalHold>", if meta.legal_hold { "ON" } else { "OFF" }))
        }
        Method::PUT if (q.has("retention") || q.has("legal-hold")) && q.0.iter().all(|(k, _)| ["retention", "legal-hold", "versionId"].contains(&k.as_str())) => {
            let version = version_param(&q)?;
            let body = String::from_utf8(make_payload(body, mode, &h)?.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
            let field = |name| xml_tags(&body, name).first().map(|v| v.trim().to_owned());
            let change = if q.has("retention") {
                let mode = field("Mode").and_then(|m| parse_lock_mode(&m)).ok_or_else(S3Error::malformed_xml)?;
                let until = field("RetainUntilDate").and_then(|d| parse_iso8601_ms(&d)).ok_or_else(S3Error::malformed_xml).and_then(in_future)?;
                VersionChange::Retention { retention: Retention { mode, until }, bypass: bypass_governance(&h), now: unix_ms() }
            } else {
                match field("Status").as_deref() {
                    Some("ON") => VersionChange::LegalHold(true),
                    Some("OFF") => VersionChange::LegalHold(false),
                    _ => return Err(S3Error::malformed_xml()),
                }
            };
            let id = st.store.update_version(&bucket, &key, version, change).await?;
            Ok(Response::builder().header("x-amz-version-id", id).body(empty())?)
        }
        Method::PUT | Method::DELETE if q.has("tagging") && q.only(&["tagging", "versionId"]) => {
            let version = version_param(&q)?;
            let (tags, code) = match method {
                Method::PUT => (read_tagging(make_payload(body, mode, &h)?, 10).await?, StatusCode::OK),
                _ => (Vec::new(), StatusCode::NO_CONTENT),
            };
            let id = st.store.update_version(&bucket, &key, version, VersionChange::Tags(tags)).await?;
            Ok(Response::builder().status(code).header("x-amz-version-id", id).body(empty())?)
        }
        Method::PUT if q.0.is_empty() => put_object_with_flags(st, bucket, key, &h, flags, make_payload(body, mode, &h)?, "s3:ObjectCreated:Put", &origin).await,
        Method::GET | Method::HEAD if q.0.iter().all(|(k, _)| k.starts_with("response-") || k == "versionId" || k == "partNumber") => {
            if anonymous && q.0.iter().any(|(k, _)| k.starts_with("response-")) {
                return Err(S3Error::invalid_request("Request specific response headers cannot be used for anonymous GET requests."));
            }
            get_object(st, &bucket, &key, &h, &q, flags, method == Method::HEAD, Some(|| origin.clone())).await
        }
        Method::DELETE if q.has("uploadId") => {
            let id = q.get("uploadId").unwrap_or_default().to_owned();
            let garbage = st.store.abort_upload(&id, &bucket, &key).await?;
            discard(st, garbage);
            status(StatusCode::NO_CONTENT)
        }
        Method::DELETE if q.only(&["versionId"]) => {
            let (version, expect) = (version_param(&q)?, expect(&h)?);
            let target = store::DeleteTarget { key: key.clone(), version, proposed_seq: st.store.next_seq(), expect, bypass_governance: bypass_governance(&h) };
            let notice = meta.as_ref().and_then(|m| notice(m, &origin, None));
            let deleted = st.store.delete(&bucket, vec![target], notice).await?.pop().expect("one result per target")?;
            discard(st, deleted.garbage);
            let mut res = Response::builder().status(StatusCode::NO_CONTENT);
            if deleted.delete_marker {
                res = res.header("x-amz-delete-marker", "true");
            }
            if let Some(v) = deleted.version_id {
                res = res.header("x-amz-version-id", v);
            }
            Ok(res.body(empty())?)
        }
        Method::POST if q.has("uploads") => create_upload(st, bucket, key, &h, &origin).await,
        Method::POST if q.has("uploadId") => complete_upload(st, bucket, key, &q, &h, make_payload(body, mode, &h)?, &origin).await,
        Method::POST if q.has("select") => select_object(st, bucket, key, &h, make_payload(body, mode, &h)?).await,
        _ => Err(S3Error::not_implemented()),
    }
}

/// The buckets a user owns, all of them for root; for a user with IAM policies, those it may
/// list. With `max-buckets`, a page of them, and the name to go on after as the continuation
/// token. Every bucket is in the one region, so `bucket-region` filters nothing.
async fn list_buckets(st: &State, users: &auth::Users, user: &auth::User, h: &HeaderMap, q: &Query) -> Result<Response<Body>, S3Error> {
    let max = match q.get("max-buckets") {
        None => usize::MAX,
        Some(m) => m.parse().ok().filter(|m| (1..=10000).contains(m)).ok_or_else(|| S3Error::invalid_argument("max-buckets must be from 1 to 10000"))?,
    };
    let (prefix, after) = (q.get("prefix").unwrap_or(""), q.get("continuation-token").unwrap_or(""));
    let buckets = db(st, |s| s.list_buckets()).await?;
    let identity = users.identity(&user.id);
    let visible = |name: &str, owner: &str| match &identity {
        None => user.is_root() || owner == user.id,
        Some(policies) => {
            let r = policy::Request { action: "s3:ListBucket", resource: arn(name, ""), user: Some(&user.id), headers: h, query: &[], ip: None, tags: None, source: None, at_best: false };
            policies.iter().any(|p| p.evaluate(&r) == Effect::Allow) && !policies.iter().any(|p| p.evaluate(&r) == Effect::Deny)
        }
    };
    let mut listed = buckets.into_iter().filter(|(name, _, owner)| name.starts_with(prefix) && name.as_str() > after && visible(name, owner));
    let mut x = format!("{XML_DECL}<ListAllMyBucketsResult{XMLNS}>{}<Buckets>", owner_xml(&user.id));
    let mut last = None;
    for (name, created, _) in listed.by_ref().take(max) {
        x += "<Bucket>";
        tag(&mut x, "Name", &name);
        tag(&mut x, "CreationDate", &iso8601(created));
        x += "</Bucket>";
        last = Some(name);
    }
    x += "</Buckets>";
    if let (Some(last), Some(_)) = (last, listed.next()) {
        tag(&mut x, "ContinuationToken", &last);
    }
    if q.has("prefix") {
        tag(&mut x, "Prefix", prefix);
    }
    x += "</ListAllMyBucketsResult>";
    xml(x)
}

fn valid_bucket_name(b: &str) -> bool {
    let bytes = b.as_bytes();
    (3..=63).contains(&b.len())
        && bytes.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'.' || *c == b'-')
        && bytes[0].is_ascii_alphanumeric()
        && bytes[b.len() - 1].is_ascii_alphanumeric()
        && !["..", ".-", "-."].iter().any(|p| b.contains(p))
        && b.parse::<std::net::Ipv4Addr>().is_err()
}

pub(crate) fn region() -> Option<String> {
    settings::var("OBJELITH_REGION").filter(|r| !r.is_empty())
}

async fn create_bucket(st: &State, bucket: String, h: &HeaderMap, mut payload: Payload, user: &auth::User, existing: Option<&BucketMeta>) -> Result<Response<Body>, S3Error> {
    if !valid_bucket_name(&bucket) {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidBucketName", "The specified bucket is not valid."));
    }
    let body = String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    let location = xml_tags(&body, "LocationConstraint").first().map(|l| l.trim().to_owned()).filter(|l| !l.is_empty());
    if let (Some(want), Some(have)) = (location, region())
        && want != have
    {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidLocationConstraint", format!("The specified location-constraint is not valid: this server's region is {have}")));
    }
    if existing.is_some_and(|b| b.owner != user.id) {
        return Err(S3Error::new(StatusCode::CONFLICT, "BucketAlreadyExists", "The requested bucket name is not available. Please select a different name and try again."));
    }
    let location = format!("/{bucket}");
    let object_lock = h.get("x-amz-bucket-object-lock-enabled").is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"));
    let acl = access::from_headers(h, &user.id)?.map(|a| access::resolve(a, &st.users())).transpose()?;
    let ownership = h.get("x-amz-object-ownership").map(|v| store::Ownership::parse(v.to_str().unwrap_or_default())).transpose()?;
    st.store.create_bucket(&bucket, object_lock, &user.id, acl, ownership).await?;
    Ok(Response::builder().header(header::LOCATION, location).body(empty())?)
}

/// The ACL a write's headers ask for, and the owner of the version it writes when not the bucket
/// owner: under ObjectWriter, an account other than the bucket owner's owns what it writes, and
/// its ACL starts from that account's full control.
fn header_acl(st: &State, bucket: &str, h: &HeaderMap, writer: &str) -> Result<(Option<access::Acl>, Option<String>), S3Error> {
    let asks = h.contains_key(&H_AMZ_ACL) || h.keys().any(|k| k.as_str().starts_with("x-amz-grant-"));
    let bm = st.store.bucket(bucket)?;
    let bucket_owner = bm.owner.as_str();
    if !asks && (writer.is_empty() || writer == bucket_owner) {
        return Ok((None, None));
    }
    let users = st.users();
    let writes_own = !writer.is_empty() && users.account(writer) != users.account(bucket_owner) && st.store.ownership(bucket)? == Some(store::Ownership::ObjectWriter);
    if writes_own {
        let owner = users.account(writer).to_owned();
        let mut acl = access::from_headers(h, &owner)?.unwrap_or_else(|| access::default_acl(&owner));
        match h.get(&H_AMZ_ACL).map(|v| v.as_bytes()) {
            Some(b"bucket-owner-full-control") => acl.push(access::Grant { grantee: access::Grantee::User(bucket_owner.to_owned()), perm: Perm::FullControl }),
            Some(b"bucket-owner-read") => acl.push(access::Grant { grantee: access::Grantee::User(bucket_owner.to_owned()), perm: Perm::Read }),
            _ => {}
        }
        return Ok((Some(access::resolve(acl, &users)?), Some(owner)));
    }
    if !asks {
        return Ok((None, None));
    }
    let Some(acl) = access::from_headers(h, bucket_owner)? else { return Ok((None, None)) };
    acls_allowed(st, bucket, h, &acl, bucket_owner)?;
    Ok((Some(access::resolve(acl, &users)?), None))
}

async fn read_acl(st: &State, bucket: &str, h: &HeaderMap, mut payload: Payload, block_public: bool, owner: &str) -> Result<access::Acl, S3Error> {
    let acl = match access::from_headers(h, owner)? {
        Some(acl) => acl,
        None => access::parse(&String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?)?,
    };
    if block_public && access::is_public(Some(&acl)) {
        return Err(S3Error::access_denied());
    }
    acls_allowed(st, bucket, h, &acl, owner)?;
    access::resolve(acl, &st.users())
}

/// Under BucketOwnerEnforced, ACLs are off: a request may set only the bucket owner's full
/// control, with the `bucket-owner-full-control` canned ACL or the equivalent grant or XML.
fn acls_allowed(st: &State, bucket: &str, h: &HeaderMap, acl: &access::Acl, owner: &str) -> Result<(), S3Error> {
    let owner_only = match h.get("x-amz-acl") {
        Some(canned) => canned == "bucket-owner-full-control",
        None => *acl == access::default_acl(owner),
    };
    if !owner_only && st.store.ownership(bucket)? == Some(store::Ownership::BucketOwnerEnforced) {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "AccessControlListNotSupported", "The bucket does not allow ACLs"));
    }
    Ok(())
}

fn arn(bucket: &str, key: &str) -> String {
    if key.is_empty() { format!("arn:aws:s3:::{bucket}") } else { format!("arn:aws:s3:::{bucket}/{key}") }
}

fn action(method: &Method, object: bool, q: &Query) -> Option<&'static str> {
    let pick = |table: &[(&str, &'static str)]| table.iter().find(|(sub, _)| q.has(sub)).map(|(_, a)| *a);
    let v = q.has("versionId");
    let ver = |plain, versioned| if v { versioned } else { plain };
    Some(match (method, object) {
        (&Method::GET | &Method::HEAD, false) => pick(&[
            ("acl", "s3:GetBucketAcl"),
            ("ownershipControls", "s3:GetBucketOwnershipControls"),
            ("policy", "s3:GetBucketPolicy"),
            ("policyStatus", "s3:GetBucketPolicyStatus"),
            ("publicAccessBlock", "s3:GetBucketPublicAccessBlock"),
            ("cors", "s3:GetBucketCORS"),
            ("website", "s3:GetBucketWebsite"),
            ("notification", "s3:GetBucketNotification"),
            ("replication", "s3:GetReplicationConfiguration"),
            ("encryption", "s3:GetEncryptionConfiguration"),
            ("lifecycle", "s3:GetLifecycleConfiguration"),
            ("versioning", "s3:GetBucketVersioning"),
            ("tagging", "s3:GetBucketTagging"),
            ("object-lock", "s3:GetBucketObjectLockConfiguration"),
            ("location", "s3:GetBucketLocation"),
            ("logging", "s3:GetBucketLogging"),
            ("inventory", "s3:GetInventoryConfiguration"),
            ("versions", "s3:ListBucketVersions"),
            ("uploads", "s3:ListBucketMultipartUploads"),
        ])
        .unwrap_or("s3:ListBucket"),
        (&Method::PUT, false) => pick(&[
            ("acl", "s3:PutBucketAcl"),
            ("ownershipControls", "s3:PutBucketOwnershipControls"),
            ("policy", "s3:PutBucketPolicy"),
            ("publicAccessBlock", "s3:PutBucketPublicAccessBlock"),
            ("cors", "s3:PutBucketCORS"),
            ("website", "s3:PutBucketWebsite"),
            ("notification", "s3:PutBucketNotification"),
            ("replication", "s3:PutReplicationConfiguration"),
            ("encryption", "s3:PutEncryptionConfiguration"),
            ("lifecycle", "s3:PutLifecycleConfiguration"),
            ("versioning", "s3:PutBucketVersioning"),
            ("tagging", "s3:PutBucketTagging"),
            ("object-lock", "s3:PutBucketObjectLockConfiguration"),
            ("logging", "s3:PutBucketLogging"),
            ("inventory", "s3:PutInventoryConfiguration"),
        ])
        .or(q.0.is_empty().then_some("s3:CreateBucket"))?,
        (&Method::DELETE, false) => pick(&[
            ("policy", "s3:DeleteBucketPolicy"),
            ("ownershipControls", "s3:PutBucketOwnershipControls"),
            ("replication", "s3:PutReplicationConfiguration"),
            ("publicAccessBlock", "s3:PutBucketPublicAccessBlock"),
            ("cors", "s3:PutBucketCORS"),
            ("website", "s3:DeleteBucketWebsite"),
            ("encryption", "s3:PutEncryptionConfiguration"),
            ("lifecycle", "s3:PutLifecycleConfiguration"),
            ("tagging", "s3:PutBucketTagging"),
            ("inventory", "s3:PutInventoryConfiguration"),
        ])
        .or(q.0.is_empty().then_some("s3:DeleteBucket"))?,
        (&Method::GET | &Method::HEAD, true) => pick(&[
            ("acl", ver("s3:GetObjectAcl", "s3:GetObjectVersionAcl")),
            ("tagging", ver("s3:GetObjectTagging", "s3:GetObjectVersionTagging")),
            ("retention", "s3:GetObjectRetention"),
            ("legal-hold", "s3:GetObjectLegalHold"),
            ("attributes", ver("s3:GetObjectAttributes", "s3:GetObjectVersionAttributes")),
            ("uploadId", "s3:ListMultipartUploadParts"),
        ])
        .unwrap_or(ver("s3:GetObject", "s3:GetObjectVersion")),
        (&Method::PUT, true) => pick(&[
            ("acl", ver("s3:PutObjectAcl", "s3:PutObjectVersionAcl")),
            ("tagging", ver("s3:PutObjectTagging", "s3:PutObjectVersionTagging")),
            ("retention", "s3:PutObjectRetention"),
            ("legal-hold", "s3:PutObjectLegalHold"),
        ])
        .unwrap_or("s3:PutObject"),
        (&Method::POST, true) if q.has("uploads") || q.has("uploadId") => "s3:PutObject",
        (&Method::POST, true) if q.has("select") => "s3:GetObject",
        (&Method::DELETE, true) => pick(&[("tagging", ver("s3:DeleteObjectTagging", "s3:DeleteObjectVersionTagging")), ("uploadId", "s3:AbortMultipartUpload")]).unwrap_or(ver("s3:DeleteObject", "s3:DeleteObjectVersion")),
        _ => return None,
    })
}

/// The ACL permission that grants `action` to anonymous callers, and whether the object's ACL,
/// rather than the bucket's, holds it.
fn acl_permission(action: &str) -> Option<(Perm, bool)> {
    Some(match action {
        "s3:ListBucket" | "s3:ListBucketVersions" | "s3:ListBucketMultipartUploads" => (Perm::Read, false),
        "s3:GetObject" | "s3:GetObjectVersion" => (Perm::Read, true),
        "s3:PutObject" | "s3:DeleteObject" | "s3:DeleteObjectVersion" | "s3:AbortMultipartUpload" => (Perm::Write, false),
        "s3:GetBucketAcl" => (Perm::ReadAcp, false),
        "s3:PutBucketAcl" => (Perm::WriteAcp, false),
        "s3:GetObjectAcl" | "s3:GetObjectVersionAcl" => (Perm::ReadAcp, true),
        "s3:PutObjectAcl" | "s3:PutObjectVersionAcl" => (Perm::WriteAcp, true),
        _ => return None,
    })
}

#[derive(PartialEq)]
enum Verdict {
    Allow,
    Deny,
    ObjectAcl(Perm),
}

/// An explicit Deny in the bucket policy refuses everyone, except owners managing the policy
/// itself, so they cannot be locked out. Owners (the bucket's and root) may do anything else.
/// Other users and anonymous callers need an Allow in the policy or a grant in the ACLs. The
/// bucket's public access block can discount public grants, and public policies for anonymous
/// callers. Creating a bucket is left to the handler, which knows who owns an existing one.
fn verdict(bucket: Option<&BucketMeta>, r: &policy::Request, identity: Option<&[&Policy]>, users: &auth::Users) -> Verdict {
    // A user with IAM policies may do what they allow, and owning a bucket grants it nothing.
    let iam = identity.map(|policies| {
        policies.iter().map(|p| p.evaluate(r)).fold(Effect::None, |a, e| match (a, e) {
            (Effect::Deny, _) | (_, Effect::Deny) => Effect::Deny,
            (Effect::Allow, _) | (_, Effect::Allow) => Effect::Allow,
            _ => Effect::None,
        })
    });
    if r.action == "s3:CreateBucket" {
        return if r.user.is_some() && iam.is_none_or(|e| e == Effect::Allow) { Verdict::Allow } else { Verdict::Deny };
    }
    if iam == Some(Effect::Deny) {
        return Verdict::Deny;
    }
    let policy = bucket.and_then(|b| b.policy.as_ref());
    let effect = policy.map_or(Effect::None, |p| p.evaluate(r));
    let owner = identity.is_none() && r.user.is_some_and(|u| u == auth::ROOT || bucket.is_some_and(|b| b.owner == u));
    if owner {
        let manages_policy = matches!(r.action, "s3:GetBucketPolicy" | "s3:PutBucketPolicy" | "s3:DeleteBucketPolicy");
        return if effect == Effect::Deny && !manages_policy { Verdict::Deny } else { Verdict::Allow };
    }
    let block = bucket.and_then(|b| b.public_block).unwrap_or_default();
    match (effect, acl_permission(r.action)) {
        (Effect::Deny, _) => Verdict::Deny,
        // RestrictPublicBuckets lets a public policy grant only to the bucket owner's account.
        (Effect::Allow, _) if !(block.restrict_public_buckets && policy.is_some_and(Policy::is_public)) || r.user.zip(bucket).is_some_and(|(u, b)| users.account(u) == users.account(&b.owner)) => Verdict::Allow,
        _ if iam == Some(Effect::Allow) => Verdict::Allow,
        (_, Some((perm, true))) => Verdict::ObjectAcl(perm),
        (_, Some((perm, false))) if access::granted(bucket.and_then(|b| b.acl.as_ref()), r.user, perm, !block.ignore_public_acls) => {
            acl_required();
            Verdict::Allow
        }
        _ => Verdict::Deny,
    }
}

/// What of the console's writes `user` may do in `bucket`, those on objects to some key under
/// `prefix`; without a bucket, whether it may create one. What depends on the request, such as a
/// policy's conditions, counts as a yes: each request is authorized again when it comes.
pub(crate) fn may(bucket: Option<(&str, &BucketMeta)>, users: &auth::Users, user: &str, prefix: &str) -> BTreeMap<&'static str, bool> {
    const OBJECT: &[&str] = &["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:PutObjectTagging", "s3:PutObjectRetention", "s3:PutObjectLegalHold"];
    const BUCKET: &[&str] = &[
        "s3:DeleteBucket",
        "s3:PutBucketVersioning",
        "s3:PutBucketObjectLockConfiguration",
        "s3:PutEncryptionConfiguration",
        "s3:PutBucketTagging",
        "s3:PutBucketWebsite",
        "s3:DeleteBucketWebsite",
        "s3:PutBucketLogging",
        "s3:PutBucketCORS",
        "s3:PutBucketPublicAccessBlock",
        "s3:PutBucketPolicy",
        "s3:DeleteBucketPolicy",
        "s3:PutLifecycleConfiguration",
        "s3:PutInventoryConfiguration",
        "s3:PutBucketNotification",
        "s3:PutReplicationConfiguration",
    ];
    let identity = users.identity(user);
    let headers = HeaderMap::new();
    let ask = |action: &'static str, resource: String| {
        let r = policy::Request { action, resource, user: Some(user), headers: &headers, query: &[], ip: None, tags: None, source: None, at_best: true };
        (action, verdict(bucket.map(|(_, meta)| meta), &r, identity.as_deref(), users) == Verdict::Allow)
    };
    let Some((name, _)) = bucket else { return BTreeMap::from([ask("s3:CreateBucket", arn("*", ""))]) };
    let under = arn(name, &format!("{prefix}*"));
    OBJECT.iter().map(|a| ask(a, under.clone())).chain(BUCKET.iter().map(|a| ask(a, arn(name, "")))).collect()
}

/// `users` are the request's: with the holder of its temporary keys, if any.
async fn authorize(st: &State, users: &auth::Users, r: &policy::Request<'_>, bucket: &str, key: &str, q: &Query) -> Result<Option<Arc<BucketMeta>>, S3Error> {
    // The bucket table is cached in Store, so this skips the blocking pool and redb.
    let meta = match st.store.bucket(bucket) {
        Ok(m) => Some(m),
        Err(e) if e.code == "NoSuchBucket" && r.action == "s3:CreateBucket" => None,
        Err(e) => return Err(e),
    };
    let identity = r.user.and_then(|u| users.identity(u));
    let uses_tags = meta.as_ref().and_then(|m| m.policy.as_ref()).is_some_and(Policy::uses_object_tags) || identity.iter().flatten().any(|p| p.uses_object_tags());
    let (tags, with_tags);
    let r = if uses_tags && !key.is_empty() {
        let (b, k, version) = (bucket.to_owned(), key.to_owned(), version_param(q)?);
        tags = db(st, move |s| Ok(s.get(&b, &k, version, false).ok().map(|(m, _, _)| m.tags.clone()))).await?;
        with_tags = policy::Request { action: r.action, resource: r.resource.clone(), user: r.user, headers: r.headers, query: r.query, ip: r.ip, tags: tags.as_deref(), source: None, at_best: false };
        &with_tags
    } else {
        r
    };
    let perm = match verdict(meta.as_deref(), r, identity.as_deref(), users) {
        Verdict::Allow if !writer_owned(st, r, bucket, key, q).await? => return Ok(meta),
        Verdict::Deny => return Err(S3Error::access_denied()),
        Verdict::Allow => acl_permission(r.action).expect("writer_owned checks an object permission").0,
        Verdict::ObjectAcl(p) => p,
    };
    let public = !meta.as_ref().and_then(|m| m.public_block).unwrap_or_default().ignore_public_acls;
    let (b, k, version) = (bucket.to_owned(), key.to_owned(), version_param(q)?);
    let object_acl = db(st, move |s| Ok(s.get(&b, &k, version, false).ok().map(|(m, _, _)| m.acl.clone()))).await?;
    let allowed = match object_acl {
        // Under BucketOwnerEnforced, object ACLs grant nothing.
        Some(acl) => {
            let granted = access::granted(acl.as_ref(), r.user, perm, public) && st.store.ownership(bucket)? != Some(store::Ownership::BucketOwnerEnforced);
            if granted {
                acl_required();
            }
            granted
        }
        // The handler reports a missing object to whoever may list its key, as S3 does.
        None => {
            let prefix = [("prefix".to_owned(), key.to_owned())];
            let list = policy::Request { action: "s3:ListBucket", resource: arn(bucket, ""), user: r.user, headers: r.headers, query: &prefix, ip: r.ip, tags: None, source: None, at_best: false };
            verdict(meta.as_deref(), &list, identity.as_deref(), users) == Verdict::Allow
        }
    };
    if allowed { Ok(meta) } else { Err(S3Error::access_denied()) }
}

/// Whether a request is for an object, or its ACL, that another account wrote into a bucket
/// whose ownership is ObjectWriter: then the bucket owner and the bucket policy have no say,
/// only the object's ACL, which grants its owner full control. Root may still do anything.
async fn writer_owned(st: &State, r: &policy::Request<'_>, bucket: &str, key: &str, q: &Query) -> Result<bool, S3Error> {
    if !matches!(acl_permission(r.action), Some((_, true))) || r.user == Some(auth::ROOT) || st.store.ownership(bucket)? != Some(store::Ownership::ObjectWriter) {
        return Ok(false);
    }
    let (b, k, version) = (bucket.to_owned(), key.to_owned(), version_param(q)?);
    db(st, move |s| Ok(s.get(&b, &k, version, false).is_ok_and(|(m, _, _)| m.owner.is_some()))).await
}

fn enc_key(url: bool, s: &str) -> std::borrow::Cow<'_, str> {
    if url { std::borrow::Cow::Owned(utf8_percent_encode(s, PATH).to_string()) } else { std::borrow::Cow::Borrowed(s) }
}

async fn list_objects(st: &State, bucket: String, q: &Query, owner: &str) -> Result<Response<Body>, S3Error> {
    let v2 = q.get("list-type") == Some("2");
    let prefix = q.get("prefix").unwrap_or("").to_owned();
    let delimiter = q.get("delimiter").filter(|d| !d.is_empty()).map(str::to_owned);
    let max = match q.get("max-keys") {
        Some(m) => m.parse::<usize>().map_err(|_| S3Error::invalid_argument("max-keys must be a non-negative integer"))?.min(1000),
        None => 1000,
    };
    let url = match q.get("encoding-type") {
        None => false,
        Some("url") => true,
        Some(_) => return Err(S3Error::invalid_argument("Invalid Encoding Method specified in Request")),
    };
    let token = q.get("continuation-token");
    let marker = match (v2, token) {
        // Continuation tokens are the hex-encoded last key, so they are opaque and URL-safe.
        (true, Some(t)) => crate::hex::decode(t)
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(|| S3Error::invalid_argument("The continuation token provided is incorrect"))?,
        (true, None) => q.get("start-after").unwrap_or("").to_owned(),
        (false, _) => q.get("marker").unwrap_or("").to_owned(),
    };

    let fetch_owner = !v2 || q.get("fetch-owner") == Some("true");
    let cache_key = store::ListCacheKey {
        bucket,
        v2,
        prefix,
        delimiter,
        marker,
        max,
        url,
        fetch_owner,
        token: token.map(str::to_owned),
        start_after: q.get("start-after").map(str::to_owned),
        owner: owner.to_owned(),
    };
    if let Some(body) = st.store.list_cache_get(&cache_key) {
        return Ok(xml_bytes(body));
    }
    let epoch = st.store.list_cache_epoch(&cache_key.bucket);
    // Never inline: a scan skips delete markers without counting them, so it has no bound.
    let (cache_key, body) = db(st, move |s| {
        let mut contents = String::with_capacity(cache_key.max.min(1000) * (if cache_key.fetch_owner { 260 } else { 200 }));
        let mut prefixes = String::new();
        let mut key_count = 0u64;
        let mut ts = Iso8601Cache::new();
        let (truncated, last) = s.list_each(
            &cache_key.bucket,
            &cache_key.prefix,
            cache_key.delimiter.as_deref(),
            &cache_key.marker,
            cache_key.max,
            cache_key.fetch_owner,
            |item| {
                key_count += 1;
                match item {
                    store::ListItem::Key(key, meta) => {
                        contents.push_str("<Contents><Key>");
                        push_esc(&mut contents, &enc_key(cache_key.url, key));
                        contents.push_str("</Key><LastModified>");
                        ts.push(&mut contents, meta.mtime);
                        contents.push_str("</LastModified><ETag>&quot;");
                        push_esc(&mut contents, meta.etag);
                        contents.push_str("&quot;</ETag><Size>");
                        push_u64(&mut contents, meta.size);
                        contents.push_str("</Size>");
                        if cache_key.fetch_owner {
                            push_owner_xml(&mut contents, meta.owner.unwrap_or(&cache_key.owner));
                        }
                        contents.push_str("<StorageClass>");
                        push_esc(&mut contents, meta.storage_class);
                        contents.push_str("</StorageClass></Contents>");
                    }
                    store::ListItem::Prefix(cp) => {
                        prefixes.push_str("<CommonPrefixes><Prefix>");
                        push_esc(&mut prefixes, &enc_key(cache_key.url, cp));
                        prefixes.push_str("</Prefix></CommonPrefixes>");
                    }
                }
                Ok(())
            },
        )?;
        let mut x = String::with_capacity(512 + contents.len() + prefixes.len());
        x.push_str(XML_DECL);
        x.push_str("<ListBucketResult");
        x.push_str(XMLNS);
        x.push('>');
        tag(&mut x, "Name", &cache_key.bucket);
        // V1 returns the prefix as sent; clients only decode it in V2.
        tag(&mut x, "Prefix", &enc_key(cache_key.v2 && cache_key.url, &cache_key.prefix));
        if let Some(d) = &cache_key.delimiter {
            tag(&mut x, "Delimiter", &enc_key(cache_key.url, d));
        }
        x.push_str("<MaxKeys>");
        push_u64(&mut x, cache_key.max as u64);
        x.push_str("</MaxKeys>");
        tag(&mut x, "IsTruncated", if truncated { "true" } else { "false" });
        if cache_key.url {
            tag(&mut x, "EncodingType", "url");
        }
        let next = last.as_deref().filter(|_| truncated);
        if cache_key.v2 {
            x.push_str("<KeyCount>");
            push_u64(&mut x, key_count);
            x.push_str("</KeyCount>");
            if let Some(t) = &cache_key.token {
                tag(&mut x, "ContinuationToken", t);
            }
            if let Some(sa) = &cache_key.start_after {
                tag(&mut x, "StartAfter", &enc_key(cache_key.url, sa));
            }
            if let Some(n) = next {
                tag(&mut x, "NextContinuationToken", &crate::hex::encode(n));
            }
        } else {
            tag(&mut x, "Marker", &enc_key(cache_key.url, &cache_key.marker));
            if let Some(n) = next {
                tag(&mut x, "NextMarker", &enc_key(cache_key.url, n));
            }
        }
        x.push_str(&contents);
        x.push_str(&prefixes);
        x.push_str("</ListBucketResult>");
        Ok((cache_key, Bytes::from(x)))
    })
    .await?;
    st.store.list_cache_put(cache_key, body.clone(), epoch);
    Ok(xml_bytes(body))
}

/// `allowed(action, key, tags)`: whether the caller may take the IAM action on the key, whose
/// version to delete has `tags`, read only if `uses_tags`.
#[allow(clippy::too_many_arguments)]
async fn delete_objects(
    st: &State,
    bucket: &str,
    bm: &BucketMeta,
    h: &HeaderMap,
    mut payload: Payload,
    allowed: impl Fn(&'static str, &str, Option<&[(String, String)]>) -> bool,
    uses_tags: bool,
    origin: &Origin,
) -> Result<Response<Body>, S3Error> {
    let bypass = bypass_governance(h);
    let body = payload.read_all(2 << 20).await?;
    check_md5(content_md5(h)?, Md5::digest(&body))?;
    let body = String::from_utf8(body).map_err(|_| S3Error::malformed_xml())?;
    let quiet = xml_tags(&body, "Quiet").first().is_some_and(|q| q.trim() == "true");
    let objects = xml_tags(&body, "Object");
    if objects.is_empty() || objects.len() > 1000 {
        return Err(S3Error::malformed_xml());
    }
    let (mut targets, mut denied) = (Vec::new(), Vec::new());
    for o in objects {
        let field = |name| xml_tags(o, name).first().map(|v| xml_unescape(v.trim())).transpose();
        // Keys may begin or end with spaces.
        let key = xml_unescape(xml_tags(o, "Key").first().ok_or_else(S3Error::malformed_xml)?)?;
        let version = match field("VersionId")? {
            Some(v) => Some(VersionRef::parse(&v).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified"))?),
            None => None,
        };
        let expect = Expect {
            if_match: field("ETag")?,
            mtime: field("LastModifiedTime")?.map(|t| parse_time(&t).ok_or_else(S3Error::malformed_xml)).transpose()?,
            size: field("Size")?.map(|n| n.parse().map_err(|_| S3Error::malformed_xml())).transpose()?,
            ..Expect::default()
        };
        let action = if version.is_some() { "s3:DeleteObjectVersion" } else { "s3:DeleteObject" };
        let tags = match uses_tags {
            true => {
                let (b, k) = (bucket.to_owned(), key.clone());
                db(st, move |s| Ok(s.get(&b, &k, version, false).ok().map(|(m, _, _)| m.tags.clone()))).await?
            }
            false => None,
        };
        if !allowed(action, &key, tags.as_deref()) || (bypass && !allowed("s3:BypassGovernanceRetention", &key, tags.as_deref())) {
            denied.push((Err(S3Error::access_denied()), key, version));
            continue;
        }
        targets.push(store::DeleteTarget { key, version, proposed_seq: st.store.next_seq(), expect, bypass_governance: bypass });
    }
    // Each delete fails before writing or succeeds, so client errors are reported per key; an
    // internal error fails the whole request.
    let names: Vec<(String, Option<VersionRef>)> = targets.iter().map(|t| (t.key.clone(), t.version)).collect();
    let done = if targets.is_empty() { Vec::new() } else { st.store.delete(bucket, targets, notice(bm, origin, None)).await? };
    let results = denied.into_iter().chain(done.into_iter().zip(names).map(|(r, (key, version))| (r, key, version)));
    let mut x = format!("{XML_DECL}<DeleteResult{XMLNS}>");
    for (result, key, requested) in results {
        let deleted = match result {
            Ok(d) => d,
            Err(e) => {
                x += "<Error>";
                tag(&mut x, "Key", &key);
                if let Some(v) = requested {
                    tag(&mut x, "VersionId", &version_ref_id(v));
                }
                tag(&mut x, "Code", e.code);
                tag(&mut x, "Message", &e.message);
                x += "</Error>";
                continue;
            }
        };
        if !quiet {
            x += "<Deleted>";
            tag(&mut x, "Key", &key);
            if let Some(v) = requested {
                tag(&mut x, "VersionId", &version_ref_id(v));
            }
            if deleted.delete_marker {
                tag(&mut x, "DeleteMarker", "true");
                if requested.is_none()
                    && let Some(v) = &deleted.version_id
                {
                    tag(&mut x, "DeleteMarkerVersionId", v);
                }
            }
            x += "</Deleted>";
        }
        discard(st, deleted.garbage);
    }
    x += "</DeleteResult>";
    xml(x)
}

async fn get_versioning(st: &State, bucket: String) -> Result<Response<Body>, S3Error> {
    let meta = db(st, move |s| s.bucket(&bucket)).await?;
    let mut x = match meta.versioning {
        Versioning::Unversioned => String::new(),
        Versioning::Enabled => "<Status>Enabled</Status>".into(),
        Versioning::Suspended => "<Status>Suspended</Status>".into(),
    };
    let ex = &meta.versioning_exclusions;
    if meta.versioning == Versioning::Enabled {
        for p in &ex.prefixes {
            x += "<ExcludedPrefixes>";
            tag(&mut x, "Prefix", p);
            x += "</ExcludedPrefixes>";
        }
        if ex.folders {
            x += "<ExcludeFolders>true</ExcludeFolders>";
        }
    }
    xml(format!("{XML_DECL}<VersioningConfiguration{XMLNS}>{x}</VersioningConfiguration>"))
}

async fn put_versioning(st: &State, bucket: String, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let body = String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    let versioning = match xml_tags(&body, "Status").first().map(|s| s.trim()) {
        Some("Enabled") => Versioning::Enabled,
        Some("Suspended") => Versioning::Suspended,
        _ => return Err(S3Error::malformed_xml()),
    };
    if xml_tags(&body, "MfaDelete").first().is_some_and(|m| m.trim() == "Enabled") {
        return Err(S3Error::not_implemented());
    }
    let mut prefixes = Vec::new();
    for e in xml_tags(&body, "ExcludedPrefixes") {
        let p = xml_tags(e, "Prefix").first().map(|p| xml_unescape(p)).transpose()?.unwrap_or_default();
        if p.is_empty() {
            return Err(S3Error::invalid_argument("An excluded prefix cannot be empty"));
        }
        prefixes.push(p);
    }
    // MinIO's limit.
    if prefixes.len() > 10 {
        return Err(S3Error::invalid_argument("At most 10 prefixes can be excluded from versioning"));
    }
    let folders = xml_tags(&body, "ExcludeFolders").first().is_some_and(|f| f.trim() == "true");
    st.store.update_bucket(&bucket, BucketChange::VersioningExcluding(versioning, Exclusions { prefixes, folders })).await?;
    status(StatusCode::OK)
}

fn lock_mode_name(m: LockMode) -> &'static str {
    match m {
        LockMode::Governance => "GOVERNANCE",
        LockMode::Compliance => "COMPLIANCE",
    }
}

fn parse_lock_mode(s: &str) -> Option<LockMode> {
    match s {
        "GOVERNANCE" => Some(LockMode::Governance),
        "COMPLIANCE" => Some(LockMode::Compliance),
        _ => None,
    }
}

/// The IAM actions a request needs besides its own, for side effects its headers ask for: as
/// on AWS, a bypass of governance retention, and an ACL, tags or object lock set on a new object.
fn side_actions(method: &Method, object: bool, q: &Query, h: &HeaderMap) -> Vec<&'static str> {
    let mut out = Vec::new();
    if !object {
        return out;
    }
    if bypass_governance(h) && (method == Method::DELETE || method == Method::PUT && q.has("retention")) {
        out.push("s3:BypassGovernanceRetention");
    }
    if method == Method::PUT && q.0.is_empty() || method == Method::POST && q.has("uploads") {
        if h.contains_key(&H_AMZ_ACL) || h.keys().any(|k| k.as_str().starts_with("x-amz-grant-")) {
            out.push("s3:PutObjectAcl");
        }
        if h.contains_key(&H_AMZ_TAGGING) {
            out.push("s3:PutObjectTagging");
        }
        if h.contains_key(&H_AMZ_LOCK_MODE) || h.contains_key(&H_AMZ_LOCK_UNTIL) {
            out.push("s3:PutObjectRetention");
        }
        if h.contains_key(&H_AMZ_LOCK_LEGAL_HOLD) {
            out.push("s3:PutObjectLegalHold");
        }
    }
    out
}

fn authorize_side_actions(meta: Option<&BucketMeta>, mut r: policy::Request, actions: Vec<&'static str>, users: &auth::Users) -> Result<(), S3Error> {
    let identity = r.user.and_then(|u| users.identity(u));
    let account_owner = r.user.is_some() && identity.is_none();
    for a in actions {
        r.action = a;
        let allowed = match verdict(meta, &r, identity.as_deref(), users) {
            Verdict::Allow => true,
            Verdict::ObjectAcl(_) => account_owner,
            Verdict::Deny => false,
        };
        if !allowed {
            return Err(S3Error::access_denied());
        }
    }
    Ok(())
}

fn bypass_governance(h: &HeaderMap) -> bool {
    h.get(&H_AMZ_BYPASS_GOVERNANCE).is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"))
}

fn lock_enabled(s: &Store, bucket: &str) -> Result<(), S3Error> {
    match s.bucket(bucket)?.object_lock {
        true => Ok(()),
        false => Err(S3Error::invalid_request("Bucket is missing Object Lock Configuration")),
    }
}

fn in_future(until: i64) -> Result<i64, S3Error> {
    if until > unix_ms() { Ok(until) } else { Err(S3Error::invalid_argument("The retain until date must be in the future!")) }
}

fn lock_headers(h: &HeaderMap) -> Result<(Option<Retention>, bool), S3Error> {
    let get = |name: &HeaderName| h.get(name).map(|v| v.to_str().map_err(|_| S3Error::invalid_argument("Invalid object lock header")));
    let retention = match (get(&H_AMZ_LOCK_MODE).transpose()?, get(&H_AMZ_LOCK_UNTIL).transpose()?) {
        (None, None) => None,
        (Some(mode), Some(until)) => Some(Retention {
            mode: parse_lock_mode(mode).ok_or_else(|| S3Error::invalid_argument("Unknown wormMode directive."))?,
            until: parse_iso8601_ms(until).ok_or_else(|| S3Error::invalid_argument("Invalid retain-until date")).and_then(in_future)?,
        }),
        _ => return Err(S3Error::invalid_argument("x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied")),
    };
    let legal_hold = match get(&H_AMZ_LOCK_LEGAL_HOLD).transpose()? {
        None | Some("OFF") => false,
        Some("ON") => true,
        Some(_) => return Err(S3Error::invalid_argument("Legal Hold must be either of 'ON' or 'OFF'")),
    };
    Ok((retention, legal_hold))
}

async fn get_object_lock(st: &State, bucket: String) -> Result<Response<Body>, S3Error> {
    let meta = db(st, move |s| s.bucket(&bucket)).await?;
    if !meta.object_lock {
        return Err(S3Error::new(StatusCode::NOT_FOUND, "ObjectLockConfigurationNotFoundError", "Object Lock configuration does not exist for this bucket"));
    }
    let mut x = format!("{XML_DECL}<ObjectLockConfiguration{XMLNS}><ObjectLockEnabled>Enabled</ObjectLockEnabled>");
    if let Some(d) = &meta.default_retention {
        let period = match d.period {
            Period::Days(n) => format!("<Days>{n}</Days>"),
            Period::Years(n) => format!("<Years>{n}</Years>"),
        };
        x += &format!("<Rule><DefaultRetention><Mode>{}</Mode>{period}</DefaultRetention></Rule>", lock_mode_name(d.mode));
    }
    xml(x + "</ObjectLockConfiguration>")
}

/// PutBucketLogging: only the bucket owner's account may turn its logging on or off, as on AWS.
/// As there, the target may be the source bucket or log itself: deliveries make no records.
async fn put_logging(st: &State, bucket: &str, mut payload: Payload, who: Option<&str>, users: &auth::Users) -> Result<Response<Body>, S3Error> {
    let meta = st.store.bucket(bucket)?;
    if who.is_none_or(|u| users.account(u) != users.account(&meta.owner)) {
        return Err(S3Error::access_denied());
    }
    let body = String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    let config = crate::logging::parse(&body, unix_ms())?;
    if let Some(c) = &config {
        crate::logging::allowed(st, bucket, &meta.owner, c)?;
    }
    st.store.update_bucket(bucket, BucketChange::Logging(config)).await?;
    status(StatusCode::OK)
}

async fn put_object_lock(st: &State, bucket: String, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let body = String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    let field = |name| xml_tags(&body, name).first().map(|v| v.trim().to_owned());
    if field("ObjectLockEnabled").as_deref() != Some("Enabled") {
        return Err(S3Error::malformed_xml());
    }
    let default = match xml_tags(&body, "DefaultRetention").first() {
        None => None,
        Some(_) => {
            let mode = field("Mode").and_then(|m| parse_lock_mode(&m)).ok_or_else(S3Error::malformed_xml)?;
            let invalid = || S3Error::new(StatusCode::BAD_REQUEST, "InvalidRetentionPeriod", "The retention period must be 1 to 36500 days, or 1 to 100 years");
            let number = |s: String, max: u32| s.parse::<u32>().ok().filter(|n| (1..=max).contains(n)).ok_or_else(invalid);
            let period = match (field("Days"), field("Years")) {
                (Some(d), None) => Period::Days(number(d, 36_500)?),
                (None, Some(y)) => Period::Years(number(y, 100)?),
                _ => return Err(S3Error::malformed_xml()),
            };
            Some(DefaultRetention { mode, period })
        }
    };
    st.store.update_bucket(&bucket, BucketChange::ObjectLock(default)).await?;
    status(StatusCode::OK)
}

async fn list_object_versions(st: &State, bucket: String, q: &Query, owner: &str) -> Result<Response<Body>, S3Error> {
    let prefix = q.get("prefix").unwrap_or("").to_owned();
    let delimiter = q.get("delimiter").filter(|d| !d.is_empty()).map(str::to_owned);
    let max = match q.get("max-keys") {
        Some(m) => m.parse::<usize>().map_err(|_| S3Error::invalid_argument("max-keys must be a non-negative integer"))?.min(1000),
        None => 1000,
    };
    let url = match q.get("encoding-type") {
        None => false,
        Some("url") => true,
        Some(_) => return Err(S3Error::invalid_argument("Invalid Encoding Method specified in Request")),
    };
    let key_marker = q.get("key-marker").unwrap_or("").to_owned();
    let version_marker = match q.get("version-id-marker").filter(|v| !v.is_empty()) {
        Some(_) if key_marker.is_empty() => return Err(S3Error::invalid_argument("A version-id marker cannot be specified without a key marker.")),
        Some(v) => Some(VersionRef::parse(v).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified"))?),
        None => None,
    };

    let (b, p, d, m) = (bucket.clone(), prefix.clone(), delimiter.clone(), key_marker.clone());
    let listing = db(st, move |s| s.list_versions(&b, &p, d.as_deref(), &m, version_marker, max)).await?;

    let mut x = String::with_capacity(512 + listing.entries.len() * 320);
    x.push_str(XML_DECL);
    x.push_str("<ListVersionsResult");
    x.push_str(XMLNS);
    x.push('>');
    tag(&mut x, "Name", &bucket);
    tag(&mut x, "Prefix", &enc_key(url, &prefix));
    tag(&mut x, "KeyMarker", &enc_key(url, &key_marker));
    tag(&mut x, "VersionIdMarker", q.get("version-id-marker").unwrap_or(""));
    x.push_str("<MaxKeys>");
    push_u64(&mut x, max as u64);
    x.push_str("</MaxKeys>");
    if let Some(d) = &delimiter {
        tag(&mut x, "Delimiter", &enc_key(url, d));
    }
    if url {
        tag(&mut x, "EncodingType", "url");
    }
    tag(&mut x, "IsTruncated", if listing.truncated { "true" } else { "false" });
    if listing.truncated {
        match listing.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) => {
                tag(&mut x, "NextKeyMarker", &enc_key(url, key));
                tag(&mut x, "NextVersionIdMarker", &meta.version_id());
            }
            Some(VersionEntry::Prefix(p)) => tag(&mut x, "NextKeyMarker", &enc_key(url, p)),
            None => {}
        }
    }
    for entry in &listing.entries {
        match entry {
            VersionEntry::Version { key, meta, latest } => {
                let element = if meta.delete_marker { "DeleteMarker" } else { "Version" };
                x.push('<');
                x.push_str(element);
                x.push_str("><Key>");
                push_esc(&mut x, &enc_key(url, key));
                x.push_str("</Key>");
                tag(&mut x, "VersionId", &meta.version_id());
                tag(&mut x, "IsLatest", if *latest { "true" } else { "false" });
                x.push_str("<LastModified>");
                push_iso8601(&mut x, meta.mtime);
                x.push_str("</LastModified>");
                if !meta.delete_marker {
                    x.push_str("<ETag>&quot;");
                    push_esc(&mut x, &meta.etag);
                    x.push_str("&quot;</ETag><Size>");
                    push_u64(&mut x, meta.size);
                    x.push_str("</Size><StorageClass>");
                    push_esc(&mut x, meta.storage_class());
                    x.push_str("</StorageClass>");
                }
                push_owner_xml(&mut x, meta.owner.as_deref().unwrap_or(owner));
                x.push_str("</");
                x.push_str(element);
                x.push('>');
            }
            VersionEntry::Prefix(p) => {
                x.push_str("<CommonPrefixes><Prefix>");
                push_esc(&mut x, &enc_key(url, p));
                x.push_str("</Prefix></CommonPrefixes>");
            }
        }
    }
    x.push_str("</ListVersionsResult>");
    xml(x)
}

fn invalid_tag(m: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidTag", m)
}

fn valid_tags(mut tags: Tags, max: usize) -> Result<Tags, S3Error> {
    if tags.len() > max {
        return Err(invalid_tag(&format!("Object tags cannot be greater than {max}")));
    }
    if tags.iter().any(|(k, v)| k.is_empty() || k.chars().count() > 128 || v.chars().count() > 256) {
        return Err(invalid_tag("The TagKey or TagValue you have provided is invalid"));
    }
    tags.sort();
    if tags.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(invalid_tag("Cannot provide multiple Tags with the same key"));
    }
    Ok(tags)
}

/// Tags from the `x-amz-tagging` header, which is URL-query encoded: `k1=v1&k2`.
fn header_tags(h: &HeaderMap) -> Result<Tags, S3Error> {
    let Some(v) = h.get(&H_AMZ_TAGGING) else { return Ok(Vec::new()) };
    let raw = v.to_str().map_err(|_| invalid_tag("Invalid x-amz-tagging header"))?;
    valid_tags(auth::decode_query(&raw.replace('+', "%20")), 10)
}

async fn read_tagging(mut payload: Payload, max: usize) -> Result<Tags, S3Error> {
    let body = String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    parse_tagging(&body, max)
}

pub(crate) fn parse_tagging(body: &str, max: usize) -> Result<Tags, S3Error> {
    let mut tags = Vec::new();
    for t in xml_tags(body, "Tag") {
        let field = |name| xml_tags(t, name).first().map(|v| xml_unescape(v)).transpose();
        tags.push((field("Key")?.ok_or_else(S3Error::malformed_xml)?, field("Value")?.unwrap_or_default()));
    }
    valid_tags(tags, max)
}

fn tagging_xml(tags: &Tags) -> String {
    let mut x = format!("{XML_DECL}<Tagging{XMLNS}><TagSet>");
    for (k, v) in tags {
        x += "<Tag>";
        tag(&mut x, "Key", k);
        tag(&mut x, "Value", v);
        x += "</Tag>";
    }
    x + "</TagSet></Tagging>"
}

fn stored_headers(h: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in h {
        let name = name.as_str();
        if !STORED_HEADERS.contains(&name) && !name.starts_with("x-amz-meta-") {
            continue;
        }
        // Bytes that are not UTF-8 are read as ISO-8859-1, HTTP's old header charset, rather
        // than dropped. (S3 reads every value that way, so it returns UTF-8 metadata encoded
        // twice; objelith keeps UTF-8 as sent.)
        let mut value = match std::str::from_utf8(value.as_bytes()) {
            Ok(s) => s.to_owned(),
            Err(_) => value.as_bytes().iter().map(|&b| char::from(b)).collect(),
        };
        if name.starts_with("x-amz-meta-") {
            value = decode_word(value);
        }
        if name == "content-encoding" {
            // aws-chunked is transport framing, not a property of the object.
            let kept: Vec<&str> = value.split(',').map(str::trim).filter(|e| *e != "aws-chunked").collect();
            if kept.is_empty() {
                continue;
            }
            if kept.len() < value.split(',').count() {
                value = kept.join(", ");
            }
        }
        out.push((name.to_owned(), value));
    }
    out
}

/// A metadata value sent as one RFC 2047 encoded word in UTF-8, decoded, as S3 stores it; any
/// other value as it is.
// A single UTF-8 word only; decode runs of words and other charsets if clients send them.
fn decode_word(value: String) -> String {
    let decoded = || {
        let inner = value.trim().strip_prefix("=?")?.strip_suffix("?=")?;
        let (charset, rest) = inner.split_once('?')?;
        let (encoding, text) = rest.split_once('?')?;
        if !charset.eq_ignore_ascii_case("utf-8") || text.contains('?') {
            return None;
        }
        let bytes = match encoding {
            "B" | "b" => base64::engine::general_purpose::STANDARD.decode(text).ok()?,
            "Q" | "q" => {
                let (b, mut out, mut i) = (text.as_bytes(), Vec::new(), 0);
                while i < b.len() {
                    match b[i] {
                        b'_' => out.push(b' '),
                        b'=' => {
                            out.push(text.get(i + 1..i + 3).filter(|h| h.bytes().all(|c| c.is_ascii_hexdigit())).and_then(|h| u8::from_str_radix(h, 16).ok())?);
                            i += 2;
                        }
                        c => out.push(c),
                    }
                    i += 1;
                }
                out
            }
            _ => return None,
        };
        String::from_utf8(bytes).ok()
    };
    decoded().unwrap_or(value)
}

/// A stored header's value as it goes out: non-ASCII metadata RFC 2047-encoded, as S3 returns
/// it, and anything else as its UTF-8 bytes.
pub(crate) fn stored_header_value(name: &str, value: &str) -> Result<header::HeaderValue, header::InvalidHeaderValue> {
    if name.starts_with("x-amz-meta-") && !value.is_ascii() {
        return header::HeaderValue::from_str(&format!("=?UTF-8?B?{}?=", base64::engine::general_purpose::STANDARD.encode(value)));
    }
    header::HeaderValue::from_bytes(value.as_bytes())
}

fn content_md5(h: &HeaderMap) -> Result<Option<[u8; 16]>, S3Error> {
    let Some(v) = h.get(&H_CONTENT_MD5) else { return Ok(None) };
    base64::engine::general_purpose::STANDARD
        .decode(v.as_bytes())
        .ok()
        .and_then(|b| b.try_into().ok())
        .map(Some)
        .ok_or_else(|| S3Error::new(StatusCode::BAD_REQUEST, "InvalidDigest", "The Content-MD5 you specified was invalid."))
}

fn check_md5(want: Option<[u8; 16]>, got: [u8; 16]) -> Result<(), S3Error> {
    match want {
        Some(w) if w != got => Err(S3Error::new(StatusCode::BAD_REQUEST, "BadDigest", "The Content-MD5 you specified did not match what we received.")),
        _ => Ok(()),
    }
}

static RECV_POOL: crate::pool::BufPool = crate::pool::BufPool::new(32);

pub(crate) fn trim_pools() -> usize {
    RECV_POOL.trim() + BLOCKS.trim() + SSE_POOL.trim()
}

struct RecvBuf(Vec<u8>);

impl RecvBuf {
    fn take(cap: usize) -> Self {
        if (4096..=INLINE_MAX + 64).contains(&cap)
            && let Some(v) = RECV_POOL.take_with_cap(cap)
        {
            return RecvBuf(v);
        }
        RecvBuf(Vec::with_capacity(cap))
    }
}

impl std::ops::Deref for RecvBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for RecvBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if v.capacity() >= 4096 && v.capacity() <= INLINE_MAX + (16 << 10) {
            RECV_POOL.put(v);
        }
    }
}

enum Received {
    Small(RecvBuf),
    Blob(Blob),
}

/// Reads the body, keeping it in memory if it fits in `inline_max` bytes and otherwise streaming
/// it into a new durable blob, sealed with `key` if given, else compressed if `compress`. Returns
/// the data as stored, its MD5 and its plaintext size. `declared` is the length the request
/// declares, for sizing the buffer up front; a client can't make it hold more than `inline_max`.
async fn receive(store: &Store, payload: &mut Payload, declared: u64, inline_max: usize, want_md5: Option<[u8; 16]>, key: Option<&DataKey>, compress: bool) -> Result<(Received, [u8; 16], u64), S3Error> {
    let mut md5 = Md5::new();
    let mut buf = RecvBuf::take(declared.min(inline_max as u64 + 1) as usize);
    while let Some(chunk) = payload.next().await? {
        md5.update(&chunk);
        buf.0.extend_from_slice(&chunk);
        if buf.0.len() > inline_max {
            let head = std::mem::take(&mut buf.0);
            let (blob, digest, _) = spill(store, md5, head, Source::Payload(payload), want_md5, None, Encoding::new(key, compress)).await?;
            return Ok((Received::Blob(blob), digest, blob.len));
        }
    }
    let digest = md5.finalize();
    check_md5(want_md5, digest)?;
    let size = buf.0.len() as u64;
    let stored = match key {
        Some(k) => RecvBuf(k.seal_all(0, &buf.0)),
        None => buf,
    };
    Ok((Received::Small(stored), digest, size))
}

/// An inline body as stored: sealed as blob 0, the only body under its data key.
fn seal(key: Option<&DataKey>, plain: Vec<u8>) -> Vec<u8> {
    match key {
        Some(k) => k.seal_all(0, &plain),
        None => plain,
    }
}

pub(crate) fn unseal(key: Option<&DataKey>, stored: Bytes) -> Result<Bytes, S3Error> {
    match key {
        Some(k) => Ok(Bytes::from(k.open_all(0, &stored)?)),
        None => Ok(stored),
    }
}

enum Source<'a> {
    Payload(&'a mut Payload),
    Chunks(mpsc::Receiver<io::Result<Bytes>>),
    Done,
}

impl Source<'_> {
    async fn next(&mut self) -> Result<Option<Bytes>, S3Error> {
        match self {
            Source::Payload(p) => p.next().await,
            Source::Chunks(rx) => Ok(rx.recv().await.transpose()?),
            Source::Done => Ok(None),
        }
    }
}

#[derive(Clone, Copy)]
enum Encoding<'a> {
    Plain,
    Sealed(&'a DataKey),
    Compressed,
}

impl<'a> Encoding<'a> {
    /// Sealed with `key` if given, else compressed if `compress`: compressing before sealing
    /// would leak how compressible the plaintext is.
    fn new(key: Option<&'a DataKey>, compress: bool) -> Encoding<'a> {
        match key {
            Some(k) => Encoding::Sealed(k),
            None if compress => Encoding::Compressed,
            None => Encoding::Plain,
        }
    }
}

static BLOCKS: crate::pool::BufPool = crate::pool::BufPool::new(32);

/// Pooled 1 MiB staging block for streaming blob uploads. Wrapped in `Bytes::from_owner` so the
/// underlying `Vec<u8>` returns to `BLOCKS` only once every slice (including remote shard uploads)
/// has dropped.
struct PooledBlock(Vec<u8>);

impl PooledBlock {
    fn take() -> Self {
        let v = BLOCKS
            .take()
            .map(|mut v| {
                v.clear();
                v
            })
            .unwrap_or_else(|| Vec::with_capacity(erasure::BLOCK));
        PooledBlock(v)
    }

    fn into_bytes(mut self) -> Bytes {
        let v = std::mem::take(&mut self.0);
        Bytes::from_owner(PooledBlock(v))
    }
}

impl AsRef<[u8]> for PooledBlock {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for PooledBlock {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if v.capacity() >= erasure::BLOCK && v.capacity() <= erasure::BLOCK + (256 << 10) {
            BLOCKS.put(v);
        }
    }
}

/// Writes `head` and the chunks of `rest` to a new blob, stored as `enc` says, and makes it
/// durable. Removes the blob on failure. `md5` must already cover `head`. Also computes the
/// `extra` checksum, if given. Checksums cover the plaintext.
async fn spill(
    store: &Store,
    mut md5: Md5,
    head: Vec<u8>,
    mut rest: Source<'_>,
    want_md5: Option<[u8; 16]>,
    extra: Option<Algo>,
    enc: Encoding<'_>,
) -> Result<(Blob, [u8; 16], Option<Checksum>), S3Error> {
    let id = store.disks.new_id();
    let mut pipe = Pipeline { idle: None, busy: None };
    let res: Result<_, S3Error> = async {
        let disks = store.disks.clone();
        pipe.idle = Some(blocking(move || ShardWriter::create(disks, id)).await?);
        let mut sum = extra.map(|a| (a, a.hasher()));
        let mut sealer = match enc {
            Encoding::Sealed(k) => Some(sse::Sealer::new(k, id)),
            _ => None,
        };
        let mut packer = matches!(enc, Encoding::Compressed).then(Compressor::default);
        let (mut len, mut stored) = (0, 0);
        let mut block = PooledBlock::take();
        async fn write_each_whole_block_once(pipe: &mut Pipeline, block: &mut PooledBlock) -> io::Result<()> {
            let whole = block.0.len() / erasure::BLOCK * erasure::BLOCK;
            for b in block.0[..whole].chunks(erasure::BLOCK) {
                let mut pooled = PooledBlock::take();
                pooled.0.extend_from_slice(b);
                pipe.write(pooled.into_bytes()).await?;
            }
            block.0.drain(..whole);
            Ok(())
        }
        async fn flush(pipe: &mut Pipeline, block: &mut PooledBlock, all: bool) -> io::Result<()> {
            if block.0.len() >= 2 * erasure::BLOCK {
                write_each_whole_block_once(pipe, block).await?;
            }
            while block.0.len() >= erasure::BLOCK || (all && !block.0.is_empty()) {
                let mut next = PooledBlock::take();
                if block.0.len() > erasure::BLOCK {
                    next.0.extend_from_slice(&block.0[erasure::BLOCK..]);
                    block.0.truncate(erasure::BLOCK);
                }
                let ready = std::mem::replace(block, next);
                pipe.write(ready.into_bytes()).await?;
            }
            Ok(())
        }
        let mut chunk = Bytes::from(head);
        loop {
            if let Some((_, h)) = &mut sum {
                h.update(&chunk);
            }
            len += chunk.len() as u64;
            let before = block.0.len();
            if let Some(s) = &mut sealer {
                s.push_into(&chunk, &mut block.0);
            } else if let Some(c) = &mut packer {
                c.push(&chunk, &mut block.0);
            } else {
                block.0.extend_from_slice(&chunk);
            }
            stored += (block.0.len() - before) as u64;
            flush(&mut pipe, &mut block, false).await?;
            match rest.next().await? {
                Some(next) => {
                    md5.update(&next);
                    chunk = next;
                }
                None => break,
            }
        }
        if let Some(s) = sealer {
            let before = block.0.len();
            s.finish_into(&mut block.0);
            stored += (block.0.len() - before) as u64;
        }
        let compressed = packer.is_some();
        if let Some(c) = packer {
            let before = block.0.len();
            c.finish(&mut block.0);
            stored += (block.0.len() - before) as u64;
        }
        flush(&mut pipe, &mut block, true).await?;
        let w = pipe.writer().await?;
        let digest: [u8; 16] = md5.finalize();
        check_md5(want_md5, digest)?;
        blocking(move || w.finish()).await?;
        let sum = sum.map(|(algo, h)| Checksum { algo, value: h.finalize(), parts: None });
        Ok((Blob { id, len, stored, compressed }, digest, sum))
    }
    .await;
    if res.is_err() {
        // A block still being written would recreate the shards after their removal. Its own
        // error, if any, adds nothing to the one being reported.
        let _ = pipe.writer().await;
        store.disks.remove(id);
    }
    res
}

/// Writes a blob's blocks on a blocking thread while the next block arrives: one at a time.
struct Pipeline {
    idle: Option<ShardWriter>,
    busy: Option<tokio::task::JoinHandle<io::Result<ShardWriter>>>,
}

impl Pipeline {
    async fn writer(&mut self) -> io::Result<ShardWriter> {
        match self.busy.take() {
            Some(h) => {
                h.await.map_err(io::Error::other)?
            }
            None => self.idle.take().ok_or_else(|| io::Error::other("no blob writer")),
        }
    }

    async fn write(&mut self, block: Bytes) -> io::Result<()> {
        let mut w = self.writer().await?;
        self.busy = Some(tokio::task::spawn_blocking(move || w.write_block(block).map(|()| w)));
        Ok(())
    }
}

fn declared_len(h: &HeaderMap) -> u64 {
    h.get(&H_AMZ_DECODED_CONTENT_LENGTH).or_else(|| h.get(header::CONTENT_LENGTH)).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0)
}

/// Refuses early a write of `size` more bytes that would take the bucket past its quota, before
/// its body comes. A write to `key` in a bucket without versioning enabled frees the null version
/// it replaces. The commit checks the bytes actually written (see `add_version`).
fn check_quota(st: &State, bucket: &str, meta: &BucketMeta, key: Option<&str>, size: u64) -> Result<(), S3Error> {
    let Some(quota) = meta.quota else { return Ok(()) };
    let (used, _) = st.store.bucket_usage(bucket)?;
    let freed = match key {
        Some(key) if meta.versioning_of(key) != Versioning::Enabled => st.store.null_size(bucket, key)?,
        _ => 0,
    };
    let used = used.saturating_sub(freed);
    if used.saturating_add(size) > quota || used >= quota {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "QuotaExceeded", format!("The bucket's quota of {quota} bytes would be exceeded")));
    }
    Ok(())
}

pub(crate) async fn put_object(st: &State, bucket: String, key: String, h: &HeaderMap, payload: Payload, event: &'static str, origin: &Origin) -> Result<Response<Body>, S3Error> {
    put_object_with_flags(st, bucket, key, h, HeaderFlags::scan(h), payload, event, origin).await
}

#[allow(clippy::too_many_arguments)]
async fn put_object_with_flags(
    st: &State,
    bucket: String,
    key: String,
    h: &HeaderMap,
    flags: HeaderFlags,
    mut payload: Payload,
    event: &'static str,
    origin: &Origin,
) -> Result<Response<Body>, S3Error> {
    // Before the body comes; from the cached bucket table, so without the blocking pool.
    let bm = st.store.bucket(&bucket)?;
    let declared = if flags.has(HeaderFlags::PAYLOAD_EXTRA) {
        declared_len(h)
    } else {
        h.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0)
    };
    check_quota(st, &bucket, &bm, Some(&key), declared)?;
    let expect = if flags.has(HeaderFlags::PRECOND | HeaderFlags::IF_MATCH_EXTRA) { expect(h)? } else { Expect::default() };
    let (retention, legal_hold) = if flags.has(HeaderFlags::LOCK) { lock_headers(h)? } else { (None, false) };
    let want_sse = if flags.has(HeaderFlags::SSE) { sse::for_write(h)? } else { None };
    let (sse, data_key, sse_req) = if want_sse.is_none() && bm.encryption.is_none() {
        (None, None, None)
    } else {
        new_key(st, want_sse, bm.encryption.as_ref()).await?
    };
    let ct = if flags.has(HeaderFlags::STORED_HDR) { h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()) } else { None };
    let compress = compress::wanted(ct, &key);
    let want_md5 = if flags.has(HeaderFlags::CONTENT_MD5) { content_md5(h)? } else { None };
    let (data, md5, size) = receive(&st.store, &mut payload, declared, INLINE_MAX, want_md5, data_key.as_ref(), compress).await?;
    // The ETag header, quoted; the stored ETag is the hex between the quotes.
    let mut quoted = [b'"'; 34];
    crate::hex::encode_to_slice(&md5, &mut quoted[1..33]);
    let etag = std::str::from_utf8(&quoted[1..33]).expect("hex digits are ASCII");
    let seq = st.store.next_seq();
    let checksum = payload.checksum().cloned();
    let (acl, owner) = if !flags.has(HeaderFlags::ACL_OR_GRANT) && (origin.principal.is_empty() || origin.principal == bm.owner) {
        (None, None)
    } else {
        header_acl(st, &bucket, h, &origin.principal)?
    };
    let tags = if flags.has(HeaderFlags::TAGGING) { header_tags(h)? } else { Vec::new() };
    let headers = if flags.has(HeaderFlags::STORED_HDR) { stored_headers(h) } else { Vec::new() };
    let meta = ObjectMeta { etag: etag.to_owned(), size, checksum: checksum.clone(), tags, retention, legal_hold, sse: sse.clone(), acl, owner, ..ObjectMeta::new(seq, headers) };
    let expiration = lifecycle::expiration_header(&bm.lifecycle, &key, &meta);
    // Without the barrier, `bm` may predate the bucket's default encryption: apply checks again.
    let check_sse = sse.is_none() && unbarriered();
    let (old, version_id) = match data {
        Received::Small(body) => st.store.put_checking_sse(&bucket, &key, meta, Some(&body), expect, check_sse, notice(&bm, origin, Some(event))).await?,
        Received::Blob(blob) => {
            let meta = ObjectMeta { data: store::Data::Blobs(vec![blob]), ..meta };
            st.store.put_checking_sse(&bucket, &key, meta, None, expect, check_sse, notice(&bm, origin, Some(event))).await.inspect_err(|e| discard_failed(st, vec![blob], e))?
        }
    };
    discard(st, old);
    if checksum.is_none() && sse.is_none() && version_id.is_none() && expiration.is_none() {
        let mut res = Response::new(empty());
        res.headers_mut().reserve(2);
        res.headers_mut().insert(header::ETAG, HeaderValue::from_bytes(&quoted).expect("valid quoted hex ETag"));
        return Ok(res);
    }
    let res = with_checksum(Response::builder().header(header::ETAG, &quoted[..]), checksum.as_ref());
    let mut res = with_sse(res, sse.as_ref().map(|s| &s.mode), sse_req.as_ref());
    if let Some(v) = version_id {
        res = res.header("x-amz-version-id", v);
    }
    if let Some(e) = expiration {
        res = res.header("x-amz-expiration", e);
    }
    Ok(res.body(empty())?)
}

/// For server features that keep small objects in buckets, such as the Iceberg catalog's: whether
/// `user` may take `action` on `bucket`/`key`, by the same policies, ACLs and blocks as requests.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn allowed(st: &State, users: &auth::Users, user: &str, action: &'static str, bucket: &str, key: &str, h: &HeaderMap, ip: Option<std::net::IpAddr>) -> Result<(), S3Error> {
    let r = policy::Request { action, resource: arn(bucket, key), user: Some(user), headers: h, query: &[], ip, tags: None, source: None, at_best: false };
    authorize(st, users, &r, bucket, key, &Query(Vec::new())).await.map(drop)
}

/// A whole object of at most `limit` bytes and its ETag, decrypted as a GET would; None if
/// there is no such object.
pub(crate) async fn read_small(st: &State, bucket: &str, key: &str, limit: usize) -> Result<Option<(Vec<u8>, String)>, S3Error> {
    let res = match get_object(st, bucket, key, &HeaderMap::new(), &Query(Vec::new()), HeaderFlags::default(), false, None::<fn() -> Origin>).await {
        Ok(res) => res,
        Err(e) if e.code == "NoSuchKey" => return Ok(None),
        Err(e) => return Err(e),
    };
    let etag = res.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).unwrap_or_default().trim_matches('"').to_owned();
    let body = http_body_util::Limited::new(res.into_body(), limit).collect().await.map_err(|e| S3Error::internal(format!("reading {bucket}/{key}: {e}")))?;
    Ok(Some((body.to_bytes().to_vec(), etag)))
}

/// Writes a small object as a PUT would, with `If-Match: etag`, or `If-None-Match: *` for
/// None: a PreconditionFailed error says another writer came first.
pub(crate) async fn write_small(st: &State, bucket: &str, key: &str, body: Vec<u8>, if_match: Option<&str>, origin: &Origin) -> Result<(), S3Error> {
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/json"));
    h.insert(header::CONTENT_LENGTH, body.len().into());
    match if_match {
        Some(etag) => h.insert(header::IF_MATCH, format!("\"{etag}\"").parse().map_err(|_| S3Error::internal("an ETag is a valid header"))?),
        None => h.insert(header::IF_NONE_MATCH, header::HeaderValue::from_static("*")),
    };
    let body = Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed_unsync();
    put_object(st, bucket.to_owned(), key.to_owned(), &h, Payload::new(body, auth::Mode::Unsigned, &h)?, "s3:ObjectCreated:Put", origin).await.map(drop)
}

/// Deletes the latest version of a key as a DELETE would. With `if_match`, only while that is its
/// ETag: the key being gone is an error then.
pub(crate) async fn delete_small(st: &State, bucket: &str, key: &str, if_match: Option<&str>, origin: &Origin) -> Result<(), S3Error> {
    let bm = st.store.bucket(bucket)?;
    let expect = Expect { if_match: if_match.map(|e| format!("\"{e}\"")), ..Expect::default() };
    let target = store::DeleteTarget { key: key.to_owned(), version: None, proposed_seq: st.store.next_seq(), expect, bypass_governance: false };
    let deleted = st.store.delete(bucket, vec![target], notice(&bm, origin, None)).await?.pop().expect("one result per target")?;
    if deleted.missing {
        return Err(S3Error::no_such_key());
    }
    discard(st, deleted.garbage);
    Ok(())
}

/// Up to 1000 keys under `prefix` after `marker`, and the common prefixes at `delimiter`.
pub(crate) async fn list_small(st: &State, bucket: &str, prefix: &str, delimiter: Option<&str>, marker: &str) -> Result<store::Listing, S3Error> {
    let (b, p, d, m) = (bucket.to_owned(), prefix.to_owned(), delimiter.map(str::to_owned), marker.to_owned());
    db(st, move |s| s.list(&b, &p, d.as_deref(), &m, 1000)).await
}

pub(crate) fn notice(bm: &BucketMeta, origin: &Origin, event: Option<&str>) -> Option<store::Notice> {
    // ponytail: a node that has not yet applied the change turning site replication on does not
    // queue its writes for it; resync the site to cover such a write.
    (bm.queues_events() || matches!(origin.source, notify::Source::ReplicaOf(_)) || settings::has_site()).then(|| store::Notice { event: event.map(str::to_owned), origin: origin.clone(), at: unix_ms() })
}

/// `/_health` (`write`) and `/_health/read`: 200 if this node can serve writes (or reads),
/// else 503 and the reasons. Either needs a known leader, through whom a node catches up, and a
/// Raft driver that is not held up.
pub(crate) fn health(st: &State, write: bool) -> Response<Body> {
    let disks = &st.store.disks;
    let what = if write { "writes" } else { "reads" };
    let mut problems: Vec<String> = disks
        .pools
        .iter()
        .filter_map(|p| {
            let (online, need) = (p.disks().filter(|d| disks.is_online(*d)).count(), if write { p.write_quorum() } else { p.data });
            (online < need).then(|| format!("pool {:04x} has {online} disks online; {what} need {need}", p.tag))
        })
        .collect();
    if let (true, Err(e)) = (write, disks.check_meta()) {
        problems.push(e.to_string());
    }
    let leader = st.store.leads() || disks.endpoints.iter().any(|e| matches!(e, crate::cluster::Endpoint::Remote { node, .. } if node.leads.load(Ordering::Relaxed)));
    if !leader {
        problems.push("no leader is known".to_owned());
    }
    if let Some(since) = st.store.raft_held_up() {
        problems.push(format!("the Raft log has been busy for {:.1} s; its disk may be slow", since.as_secs_f32()));
    }
    let (code, text) = match problems.is_empty() {
        true => (StatusCode::OK, "ok\n".to_owned()),
        false => (StatusCode::SERVICE_UNAVAILABLE, problems.join("\n") + "\n"),
    };
    Response::builder().status(code).header(header::CONTENT_TYPE, "text/plain").body(full(text)).expect("a valid response")
}

/// A browser upload: a POST of a form to a bucket. It runs as a PUT of the form's file, with
/// the form's fields as the request headers.
async fn post_object(st: &State, bucket: String, h: &HeaderMap, body: InBody, ip: Option<std::net::IpAddr>, mut origin: Origin) -> Result<Response<Body>, S3Error> {
    let content_type = h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    let mut raw = Payload::new(body, auth::Mode::Unsigned, h)?;
    // The fields come before the file: the form is authorized on them, before the file is read.
    let mut buf = Vec::new();
    let form = loop {
        if let Some(form) = post::fields(content_type, &buf)? {
            break form;
        }
        match raw.next().await? {
            Some(chunk) if buf.len() + chunk.len() <= post::MAX_FIELDS => buf.extend_from_slice(&chunk),
            Some(_) => return Err(S3Error::new(StatusCode::BAD_REQUEST, "MaxPostPreDataLengthExceeded", "Your POST request fields preceding the upload file were too large.")),
            None => return Err(post::parse(content_type, Bytes::from(buf)).err().unwrap_or_else(S3Error::malformed_xml)),
        }
    };
    let mut users = st.users();
    let (mut user, lengths) = post::authorize(&form, &bucket, &users, unix_ms() / 1000)?;
    if let Some((limited, key)) = user.and_then(|u| Some((users.signed_with(u)?, u.creds.access_key.clone()))) {
        users = Arc::new(limited);
        user = users.get(&key);
    }
    origin.principal = user.map(|u| u.id.clone()).unwrap_or_default();
    proved(user.map(|u| u.id.as_str()));
    let op = rate::Op { read: false, list: false, delete: false, bytes_in: declared_len(h) };
    limit_caller(user, ip, &op, &mut Vec::new())?;
    let key = form.get("key").filter(|k| !k.is_empty()).ok_or_else(|| S3Error::invalid_argument("Bucket POST must contain a field named 'key'."))?.to_owned();
    if key.len() > 1024 {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "KeyTooLongError", "Your key is too long"));
    }
    let mut fields = HeaderMap::new();
    for (name, value) in form.fields() {
        let bad = || S3Error::invalid_argument(&format!("Invalid form field {name}"));
        fields.append(header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| bad())?, header::HeaderValue::from_bytes(value.as_bytes()).map_err(|_| bad())?);
    }
    if let Some(xml) = form.get("tagging") {
        let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
        let tags: Vec<String> = parse_tagging(xml, 10)?.iter().map(|(k, v)| format!("{}={}", enc(k), enc(v))).collect();
        fields.insert("x-amz-tagging", header::HeaderValue::from_str(&tags.join("&")).map_err(|_| S3Error::malformed_xml())?);
    }
    let r = policy::Request { action: "s3:PutObject", resource: arn(&bucket, &key), user: user.map(|u| u.id.as_str()), headers: &fields, query: &[], ip, tags: None, source: None, at_best: false };
    let meta = authorize(st, &users, &r, &bucket, &key, &Query(Vec::new())).await?;
    authorize_side_actions(meta.as_deref(), r, side_actions(&Method::PUT, true, &Query(Vec::new()), &fields), &users)?;
    if let Some(m) = &meta {
        limit_bucket(&bucket, m.rate, m.limits, &op, &mut Vec::new())?;
    }
    if meta.and_then(|m| m.public_block).is_some_and(|b| b.block_public_acls) && access::from_headers(&fields, "")?.is_some_and(|a| access::is_public(Some(&a))) {
        return Err(S3Error::access_denied());
    }
    buf.extend(raw.read_all(post::MAX_FORM.saturating_sub(buf.len())).await?);
    let form = post::parse(content_type, Bytes::from(buf))?;
    post::check_length(&lengths, form.file.len() as u64)?;
    let file = Full::new(form.file.clone()).map_err(|never| match never {}).boxed_unsync();
    let put = put_object(st, bucket.clone(), key.clone(), &fields, Payload::new(file, auth::Mode::Unsigned, &fields)?, "s3:ObjectCreated:Post", &origin).await?;
    let etag = put.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).unwrap_or("").to_owned();
    let mut res = Response::builder();
    if let Some(headers) = res.headers_mut() {
        headers.extend(put.headers().clone());
    }
    let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
    if let Some(url) = form.get("success_action_redirect").or(form.get("redirect")) {
        let sep = if url.contains('?') { '&' } else { '?' };
        let location = format!("{url}{sep}bucket={}&key={}&etag={}", enc(&bucket), enc(&key), enc(&etag));
        return Ok(res.status(StatusCode::SEE_OTHER).header(header::LOCATION, location).body(empty())?);
    }
    match form.get("success_action_status") {
        Some("200") => Ok(res.status(StatusCode::OK).body(empty())?),
        Some("201") => {
            let mut x = format!("{XML_DECL}<PostResponse>");
            tag(&mut x, "Location", &format!("/{bucket}/{key}"));
            tag(&mut x, "Bucket", &bucket);
            tag(&mut x, "Key", &key);
            tag(&mut x, "ETag", &etag);
            x += "</PostResponse>";
            Ok(res.status(StatusCode::CREATED).header(header::CONTENT_TYPE, "application/xml").body(full(x))?)
        }
        _ => Ok(res.status(StatusCode::NO_CONTENT).body(empty())?),
    }
}

/// Evaluates conditional headers in RFC 9110 order. `prefix` is "" for GET/HEAD, where a
/// matching If-None-Match or unmet If-Modified-Since means 304, and "x-amz-copy-source-" for
/// copies, where every unmet condition is a 412.
fn preconditions(h: &HeaderMap, prefix: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    const H_COPY_IF_MATCH: HeaderName = HeaderName::from_static("x-amz-copy-source-if-match");
    const H_COPY_IF_UNMODIFIED: HeaderName = HeaderName::from_static("x-amz-copy-source-if-unmodified-since");
    const H_COPY_IF_NONE_MATCH: HeaderName = HeaderName::from_static("x-amz-copy-source-if-none-match");
    const H_COPY_IF_MODIFIED: HeaderName = HeaderName::from_static("x-amz-copy-source-if-modified-since");
    let (h_im, h_ius, h_inm, h_ims) = if prefix.is_empty() {
        (&header::IF_MATCH, &header::IF_UNMODIFIED_SINCE, &header::IF_NONE_MATCH, &header::IF_MODIFIED_SINCE)
    } else {
        (&H_COPY_IF_MATCH, &H_COPY_IF_UNMODIFIED, &H_COPY_IF_NONE_MATCH, &H_COPY_IF_MODIFIED)
    };
    let get = |name: &HeaderName| h.get(name).and_then(|v| v.to_str().ok());
    let (im, ius, inm, ims) = (get(h_im), get(h_ius), get(h_inm), get(h_ims));
    if im.is_none() && ius.is_none() && inm.is_none() && ims.is_none() {
        return Ok(());
    }
    let etag_in = |list: &str| list.split(',').map(str::trim).any(|t| t == "*" || t.trim_matches('"') == meta.etag);
    // HTTP dates have second precision.
    let mtime = UNIX_EPOCH + Duration::from_secs(meta.mtime.max(0) as u64 / 1000);
    let failed = S3Error::precondition_failed;
    let not_modified = || {
        if prefix.is_empty() {
            S3Error::new(StatusCode::NOT_MODIFIED, "NotModified", "Not Modified").with_header("etag", format!("\"{}\"", meta.etag))
        } else {
            failed()
        }
    };
    match im {
        Some(m) if !etag_in(m) => return Err(failed()),
        Some(_) => {}
        None if ius.and_then(|d| httpdate::parse_http_date(d).ok()).is_some_and(|d| mtime > d) => return Err(failed()),
        None => {}
    }
    match inm {
        Some(m) if etag_in(m) => return Err(not_modified()),
        Some(_) => {}
        None if ims.and_then(|d| httpdate::parse_http_date(d).ok()).is_some_and(|d| mtime <= d) => return Err(not_modified()),
        None => {}
    }
    Ok(())
}

/// Bucket, key and version named by x-amz-copy-source: `[/]bucket/key[?versionId=id]`, URL-encoded.
fn copy_source(h: &HeaderMap) -> Result<(String, String, Option<VersionRef>), S3Error> {
    let invalid = || S3Error::invalid_argument("Copy Source must mention the source bucket and key: sourcebucket/sourcekey");
    let raw = h.get("x-amz-copy-source").and_then(|v| v.to_str().ok()).ok_or_else(invalid)?;
    let (path, version) = match raw.split_once("?versionId=") {
        Some((p, v)) => (p, Some(VersionRef::parse(v).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified"))?)),
        None => (raw, None),
    };
    let path = percent_decode_str(path).decode_utf8().map_err(|_| invalid())?;
    let (bucket, key) = path.trim_start_matches('/').split_once('/').filter(|(b, k)| !b.is_empty() && !k.is_empty()).ok_or_else(invalid)?;
    Ok((bucket.to_owned(), key.to_owned(), version))
}

async fn copy_blobs(store: &Store, blobs: Vec<Blob>) -> Result<Vec<Blob>, S3Error> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        let mut copies = Vec::new();
        let res = blobs.iter().try_for_each(|b| -> io::Result<()> {
            copies.push(Blob { id: store.disks.copy(b.id, b.stored)?, ..*b });
            Ok(())
        });
        match res {
            Ok(()) => Ok(copies),
            Err(e) => {
                store.remove_blobs(&copies);
                Err(e.into())
            }
        }
    })
    .await?
}

async fn reseal_blobs(store: &Store, blobs: &[Blob], from: Option<DataKey>, to: Option<&DataKey>) -> Result<Vec<Blob>, S3Error> {
    let mut copies = Vec::new();
    for b in blobs {
        let chunks = blob_chunks(store.clone(), vec![*b], 0, b.len, from.clone());
        match spill(store, Md5::new(), Vec::new(), Source::Chunks(chunks), None, None, Encoding::new(to, b.compressed)).await {
            Ok((blob, _, _)) => copies.push(blob),
            Err(e) => {
                store.remove_blobs(&copies);
                return Err(e);
            }
        }
    }
    Ok(copies)
}

/// How a new object or upload is stored encrypted, its data key, and the request (for response
/// headers). All `None` when it is not encrypted.
type NewKey = (Option<Sse>, Option<DataKey>, Option<sse::Request>);

async fn new_key(st: &State, req: Option<sse::Request>, default: Option<&sse::Mode>) -> Result<NewKey, S3Error> {
    let Some(req) = req.or_else(|| default.and_then(sse::Request::from_mode)) else { return Ok((None, None, None)) };
    let (sse, key) = st.keys.create(&req).await?;
    Ok((Some(sse), Some(key), Some(req)))
}

fn with_sse(mut res: hyper::http::response::Builder, mode: Option<&sse::Mode>, req: Option<&sse::Request>) -> hyper::http::response::Builder {
    for (k, v) in mode.map(|m| sse::headers(m, req)).unwrap_or_default() {
        res = res.header(k, v);
    }
    res
}

fn encryption_xml(mode: &sse::Mode) -> String {
    let mut x = format!("{XML_DECL}<ServerSideEncryptionConfiguration{XMLNS}><Rule><ApplyServerSideEncryptionByDefault>");
    match mode {
        sse::Mode::Kms(id) => {
            tag(&mut x, "SSEAlgorithm", "aws:kms");
            tag(&mut x, "KMSMasterKeyID", id);
        }
        _ => tag(&mut x, "SSEAlgorithm", "AES256"),
    }
    x + "</ApplyServerSideEncryptionByDefault><BucketKeyEnabled>false</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>"
}

pub(crate) fn parse_encryption(body: &str) -> Result<sse::Mode, S3Error> {
    let rule = xml_tags(body, "ApplyServerSideEncryptionByDefault").first().copied().ok_or_else(S3Error::malformed_xml)?;
    let algo = xml_tags(rule, "SSEAlgorithm").first().map(|a| a.trim());
    let id = xml_tags(rule, "KMSMasterKeyID").first().map(|i| i.trim().to_owned()).filter(|i| !i.is_empty());
    match (algo, id) {
        (Some("AES256"), None) => Ok(sse::Mode::S3),
        (Some("aws:kms"), Some(id)) => Ok(sse::Mode::Kms(id)),
        _ => Err(S3Error::malformed_xml()),
    }
}

async fn copy_object(st: &State, bucket: String, key: String, h: &HeaderMap, origin: &Origin) -> Result<Response<Body>, S3Error> {
    let (src_bucket, src_key, src_version) = copy_source(h)?;
    // If-Match and If-None-Match are about the destination, as for a PUT.
    let expect = expect(h)?;
    let replace = match h.get("x-amz-metadata-directive").map(|v| v.as_bytes()) {
        None | Some(b"COPY") => false,
        Some(b"REPLACE") => true,
        Some(_) => return Err(S3Error::invalid_argument("Unknown metadata directive.")),
    };
    let want_sse = sse::for_write(h)?;
    let (retention, legal_hold) = lock_headers(h)?;
    let src_req = sse::customer(h, sse::COPY_SOURCE_CUSTOMER)?;
    let algo = checksum_algorithm(h)?;
    if (&src_bucket, &src_key) == (&bucket, &key) && src_version.is_none() && !replace && want_sse.is_none() {
        return Err(S3Error::new(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.",
        ));
    }
    let b = bucket.clone();
    let dest_b = db(st, move |s| s.bucket(&b)).await?;
    let (src, body, src_b) = db(st, move |s| s.get(&src_bucket, &src_key, src_version, true)).await?;
    if matches!(src.data, store::Data::Remote(_)) {
        return Err(S3Error::new(StatusCode::FORBIDDEN, "InvalidObjectState", "The operation is not valid for the object's storage class"));
    }
    check_quota(st, &bucket, &dest_b, Some(&key), src.size)?;
    let src_data_key = st.keys.open(src.sse.as_ref(), src_req.as_ref()).await?;
    preconditions(h, "x-amz-copy-source-", &src)?;
    let (sse, data_key, sse_req) = new_key(st, want_sse, dest_b.encryption.as_ref()).await?;
    let seq = st.store.next_seq();
    let headers = if replace { stored_headers(h) } else { src.headers.clone() };
    let tags = match h.get("x-amz-tagging-directive").map(|v| v.as_bytes()) {
        None | Some(b"COPY") => src.tags.clone(),
        Some(b"REPLACE") => header_tags(h)?,
        Some(_) => return Err(S3Error::invalid_argument("Unknown tagging directive.")),
    };
    let (acl, owner) = header_acl(st, &bucket, h, &origin.principal)?;
    let (checksum, part_checksums) = match algo {
        Some(a) if src.checksum.as_ref().is_none_or(|c| c.algo != a) => {
            let mut sum = a.hasher();
            let mut data = object_body(st, &src, body.clone(), 0, src.size, src_data_key.clone()).await?;
            while let Some(frame) = data.frame().await {
                sum.update(frame.map_err(|e| S3Error::internal(e.to_string()))?.data_ref().map_or(&[][..], |d| d));
            }
            (Some(Checksum { algo: a, value: sum.finalize(), parts: None }), Vec::new())
        }
        _ => (src.checksum.clone(), src.part_checksums.clone()),
    };
    let meta = ObjectMeta {
        size: src.size,
        etag: src.etag.clone(),
        checksum: checksum.clone(),
        part_checksums,
        tags,
        retention,
        legal_hold,
        sse: sse.clone(),
        acl,
        owner,
        ..ObjectMeta::new(seq, headers)
    };
    let mtime = meta.mtime;
    let (old, version_id) = match body {
        Some(body) => {
            let body = seal(data_key.as_ref(), unseal(src_data_key.as_ref(), body)?.to_vec());
            st.store.put_checking_sse(&bucket, &key, meta, Some(&body), expect.clone(), false, notice(&dest_b, origin, Some("s3:ObjectCreated:Copy"))).await?
        }
        None => {
            let blobs = match (&src_data_key, &data_key) {
                (None, None) => copy_blobs(&st.store, src.blobs().to_vec()).await?,
                _ => reseal_blobs(&st.store, src.blobs(), src_data_key, data_key.as_ref()).await?,
            };
            let meta = ObjectMeta { data: store::Data::Blobs(blobs.clone()), ..meta };
            st.store.put_checking_sse(&bucket, &key, meta, None, expect, false, notice(&dest_b, origin, Some("s3:ObjectCreated:Copy"))).await.inspect_err(|e| discard_failed(st, blobs, e))?
        }
    };
    discard(st, old);
    let mut x = format!("{XML_DECL}<CopyObjectResult{XMLNS}>");
    tag(&mut x, "LastModified", &iso8601(mtime));
    tag(&mut x, "ETag", &format!("\"{}\"", src.etag));
    if let Some(c) = &checksum {
        tag(&mut x, &c.algo.xml_tag(), &c.encoded());
        tag(&mut x, "ChecksumType", c.kind());
    }
    x += "</CopyObjectResult>";
    let mut res = with_sse(Response::builder().header(header::CONTENT_TYPE, "application/xml"), sse.as_ref().map(|s| &s.mode), sse_req.as_ref());
    if let Some(v) = version_id {
        res = res.header("x-amz-version-id", v);
    }
    if src_b.versioned() {
        res = res.header("x-amz-copy-source-version-id", src.version_id());
    }
    Ok(res.body(full(x))?)
}

/// Parses a single `bytes=` range into a half-open interval. Unsupported syntax yields `None`
/// (serve the whole object), as S3 does.
pub(crate) fn parse_range(v: &str, size: u64) -> Result<Option<(u64, u64)>, S3Error> {
    let unsatisfiable = || S3Error::new(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange", "The requested range is not satisfiable");
    let Some((a, b)) = v.strip_prefix("bytes=").filter(|s| !s.contains(',')).and_then(|s| s.split_once('-')) else {
        return Ok(None);
    };
    let (a, b) = (a.trim(), b.trim());
    let range = match (a.parse::<u64>(), b.parse::<u64>()) {
        _ if a.is_empty() && b.is_empty() => return Ok(None),
        (Err(_), Ok(n)) if a.is_empty() => (size.saturating_sub(n), size),
        (Ok(s), Err(_)) if b.is_empty() => (s, size),
        (Ok(s), Ok(e)) if s <= e => (s, e.saturating_add(1).min(size)),
        _ => return Ok(None),
    };
    if range.0 >= size || range.0 == range.1 {
        return Err(unsatisfiable());
    }
    Ok(Some(range))
}

#[allow(clippy::too_many_arguments)]
async fn get_object<F: FnOnce() -> Origin>(st: &State, bucket: &str, key: &str, h: &HeaderMap, q: &Query, flags: HeaderFlags, head: bool, make_origin: Option<F>) -> Result<Response<Body>, S3Error> {
    let version = if q.0.is_empty() { None } else { version_param(q)? };
    let part = if q.0.is_empty() { None } else { q.get("partNumber").map(|_| part_number(q)).transpose()? };
    let sse_req = if flags.has(HeaderFlags::SSE) { sse::supplied(h)? } else { None };
    let cached = if version.is_none() { st.store.get_cached_head(bucket, key)? } else { None };
    let (meta, small, b, cached_etag, cached_lm) = match cached {
        Some((cached, b)) => match (head, &cached.meta.data) {
            (true, _) | (false, store::Data::Blobs(_) | store::Data::Remote(_)) => (cached.meta, None, b, cached.etag, Some(cached.last_modified)),
            (false, &store::Data::Segment(loc)) => {
                let stored_len = cached.meta.stored_len();
                let start = LOOKUP_CLOCK.elapsed();
                let before = disk_blocks_read();
                let body = if before.is_none() || pooled_at(start) {
                    let (bk, k) = (bucket.to_owned(), key.to_owned());
                    db(st, move |s| s.read_segment_body(loc, &bk, &k, stored_len)).await?
                } else {
                    run_inline_checked(start, before, || st.store.read_segment_body(loc, bucket, key, stored_len))?
                };
                match body {
                    Some(body) => (cached.meta, Some(body), b, cached.etag, Some(cached.last_modified)),
                    None => {
                        let (k, bk) = (key.to_owned(), bucket.to_owned());
                        let (meta, small, b) = lookup_inline_unless_cold(st, move |s| s.get(&bk, &k, None, true)).await?;
                        (meta, small, b, None, None)
                    }
                }
            }
        },
        None => {
            let (k, bk) = (key.to_owned(), bucket.to_owned());
            let (meta, small, b) = lookup_inline_unless_cold(st, move |s| s.get(&bk, &k, version, !head)).await?;
            (meta, small, b, None, None)
        }
    };
    if flags.has(HeaderFlags::PRECOND) {
        preconditions(h, "", &meta)?;
    }
    // Multipart objects keep one blob per part, so a part is a range of the object.
    let multipart = meta.etag.contains('-');
    let range = match (part, if flags.has(HeaderFlags::RANGE) { h.get(header::RANGE).map(|v| v.to_str()) } else { None }) {
        (Some(n), _) if multipart => {
            let lens = meta.part_lens();
            let i = n as usize - 1;
            let len = *lens.get(i).ok_or_else(invalid_part_number)?;
            let start: u64 = lens[..i].iter().sum();
            Some((start, start + len))
        }
        (Some(1), _) => None,
        (Some(_), _) => return Err(invalid_part_number()),
        (None, Some(Ok(v))) => parse_range(v, meta.size)?,
        (None, _) => None,
    };
    let (start, end) = range.unwrap_or((0, meta.size));
    // An empty part has no byte range to name: it is answered whole, as an empty object is.
    let partial = range.is_some() && end > start;
    let data_key = if meta.sse.is_none() && sse_req.is_none() { None } else { st.keys.open(meta.sse.as_ref(), sse_req.as_ref()).await? };
    let body = if head { empty() } else { object_body(st, &meta, small, start, end, data_key).await? };
    let mut res = Response::new(body);
    if partial {
        *res.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    let headers = res.headers_mut();
    headers.reserve(8 + meta.headers.len());
    let etag_val = match cached_etag {
        Some(v) => v,
        None => etag_header(&meta.etag).map_err(|_| S3Error::internal("stored ETag is not a valid header"))?,
    };
    headers.insert(header::ETAG, etag_val);
    headers.insert(header::LAST_MODIFIED, cached_lm.unwrap_or_else(|| http_date_header(meta.mtime)));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(end - start));
    if partial {
        headers.insert(header::CONTENT_RANGE, HeaderValue::from_str(&format!("bytes {start}-{}/{}", end - 1, meta.size)).map_err(|_| S3Error::internal("invalid content-range"))?);
    }
    if let Some(n) = part.filter(|_| multipart) {
        headers.insert(H_AMZ_MP_PARTS_COUNT, HeaderValue::from(meta.part_lens().len()));
        // The part's own checksum, labeled with the object's checksum type.
        if let (Some(sum), Some(value)) = (&meta.checksum, meta.part_checksums.get(n as usize - 1)) {
            let part_sum = Checksum { value: value.to_vec(), parts: None, ..sum.clone() };
            headers.insert(sum.algo.header_name().clone(), HeaderValue::from_str(&part_sum.encoded()).map_err(|_| S3Error::internal("invalid checksum"))?);
            headers.insert(H_AMZ_CHECKSUM_TYPE, HeaderValue::from_static(sum.kind()));
        }
    }
    if range.is_none() && flags.has(HeaderFlags::CHECKSUM_MODE) && h.get(&H_AMZ_CHECKSUM_MODE).is_some_and(|m| m.as_bytes().eq_ignore_ascii_case(b"ENABLED"))
        && let Some(c) = &meta.checksum
    {
        headers.insert(c.algo.header_name().clone(), HeaderValue::from_str(&c.encoded()).map_err(|_| S3Error::internal("invalid checksum"))?);
        headers.insert(H_AMZ_CHECKSUM_TYPE, HeaderValue::from_static(c.kind()));
    }
    let mut has_ct = false;
    for (k, v) in &meta.headers {
        if k == "content-type" {
            has_ct = true;
            headers.append(header::CONTENT_TYPE, stored_header_value(k, v).map_err(|_| S3Error::internal(format!("stored header {k} is not a valid value")))?);
        } else {
            let name = HeaderName::from_bytes(k.as_bytes()).map_err(|_| S3Error::internal(format!("stored header {k} is not a valid name")))?;
            headers.append(name, stored_header_value(k, v).map_err(|_| S3Error::internal(format!("stored header {k} is not a valid value")))?);
        }
    }
    if !has_ct {
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("binary/octet-stream"));
    }
    if b.versioned() {
        headers.insert(H_AMZ_VERSION_ID, HeaderValue::from_str(&meta.version_id()).map_err(|_| S3Error::internal("invalid version id"))?);
    }
    if version.is_none() && !b.lifecycle.is_empty()
        && let Some(e) = lifecycle::expiration_header(&b.lifecycle, key, &meta)
    {
        headers.insert(H_AMZ_EXPIRATION, HeaderValue::from_str(&e).map_err(|_| S3Error::internal("invalid expiration header"))?);
    }
    if !meta.tags.is_empty() {
        headers.insert(H_AMZ_TAGGING_COUNT, HeaderValue::from(meta.tags.len()));
    }
    if let store::Data::Remote(t) = &meta.data {
        headers.insert(H_AMZ_STORAGE_CLASS, HeaderValue::from_str(&t.class).map_err(|_| S3Error::internal("invalid storage class"))?);
    }
    if let Some(r) = &meta.retention {
        headers.insert(H_AMZ_LOCK_MODE, HeaderValue::from_static(lock_mode_name(r.mode)));
        headers.insert(H_AMZ_LOCK_UNTIL, HeaderValue::from_str(&iso8601(r.until)).map_err(|_| S3Error::internal("invalid retention date"))?);
    }
    if meta.legal_hold {
        headers.insert(H_AMZ_LOCK_LEGAL_HOLD, HeaderValue::from_static("ON"));
    }
    if let Some(s) = &meta.sse {
        for (k, v) in sse::headers(&s.mode, sse_req.as_ref()) {
            headers.insert(k, HeaderValue::from_str(&v).map_err(|_| S3Error::internal("invalid sse header"))?);
        }
    }
    if !q.0.is_empty() {
        // The headers S3 lets a signed request override; other response-* parameters are ignored.
        const OVERRIDES: &[&str] = &["cache-control", "content-disposition", "content-encoding", "content-language", "content-type", "expires"];
        for (k, v) in &q.0 {
            let Some(name) = OVERRIDES.iter().find(|o| k.strip_prefix("response-") == Some(**o)) else { continue };
            let name = header::HeaderName::from_static(name);
            let value = header::HeaderValue::from_str(v).map_err(|_| S3Error::invalid_argument("Invalid response header override"))?;
            headers.insert(name, value);
        }
    }
    if !b.notification.is_empty()
        && let Some(make_origin) = make_origin
        && notify::wants_reads(&b.notification)
    {
        let origin = make_origin();
        let name = if head { "s3:ObjectAccessed:Head" } else { "s3:ObjectAccessed:Get" };
        let version_id = b.versioned().then(|| meta.version_id());
        let event = notify::Event { name, key, created: Some((meta.size, &meta.etag)), version_id: version_id.as_deref(), seq: meta.seq };
        notify::gather_read(notify::records(&b.notification, bucket, &b.owner, &origin, &event, unix_ms()));
    }
    Ok(res)
}

async fn select_object(st: &State, bucket: String, key: String, h: &HeaderMap, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let xml = String::from_utf8(payload.read_all(256 << 10).await?).map_err(|_| S3Error::malformed_xml())?;
    let req = select::parse_request(&xml)?;
    let sse_req = sse::supplied(h)?;
    let (meta, small, _) = db(st, move |s| s.get(&bucket, &key, None, true)).await?;
    let data_key = st.keys.open(meta.sse.as_ref(), sse_req.as_ref()).await?;
    if req.parquet() {
        let small = small.map(|data| unseal(data_key.as_ref(), data)).transpose()?;
        let object = Object { store: st.store.clone(), remotes: st.remotes(), meta, small, key: data_key };
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            if let Err(e) = parquet_groups(&object, &tx).await {
                let _ = tx.send(Err(e)).await; // a client that left gets nothing
            }
        });
        return Ok(Response::builder().body(channel_body(select::run_rows(req, rx)))?);
    }
    let body = object_body(st, &meta, small, 0, meta.size, data_key).await?;
    Ok(Response::builder().body(channel_body(select::run(req, body)))?)
}

/// What reading ranges of a version takes, owned, so that a task can go on reading after the
/// request handler returns. `small` is the plaintext of a version stored inline.
struct Object {
    store: Store,
    remotes: replicate::Remotes,
    meta: Arc<ObjectMeta>,
    small: Option<Bytes>,
    key: Option<DataKey>,
}

impl Object {
    async fn bytes(&self, start: u64, end: u64) -> Result<Bytes, S3Error> {
        let body = match (&self.small, &self.meta.data) {
            (Some(b), _) => return Ok(b.slice(start as usize..end as usize)),
            (None, store::Data::Remote(t)) => tier::read(&self.remotes, t, start, end).await?,
            (None, _) => stream_blobs(self.store.clone(), self.meta.blobs().to_vec(), start, end, self.key.clone()),
        };
        Ok(body.collect().await.map_err(|e| S3Error::internal(format!("reading the object: {e}")))?.to_bytes())
    }
}

/// Reads a Parquet object's footer, then sends each row group's rows on `tx`.
async fn parquet_groups(object: &Object, tx: &mpsc::Sender<Result<select::Rows, S3Error>>) -> Result<(), S3Error> {
    let bad = |e: parquet::Error| match e {
        parquet::Error::Invalid(m) => S3Error::new(StatusCode::BAD_REQUEST, "ParquetParsingError", format!("The object is not valid Parquet: {m}")),
        parquet::Error::Unsupported(m) => S3Error::new(StatusCode::BAD_REQUEST, "UnsupportedParquetType", format!("S3 Select does not read {m}")),
    };
    let size = object.meta.size;
    if size < 12 {
        return Err(bad(parquet::Error::Invalid("too short".into())));
    }
    let len = parquet::footer_len(&object.bytes(size - 8, size).await?).map_err(bad)?;
    if len > size - 12 || len > 64 << 20 {
        return Err(bad(parquet::Error::Invalid("a footer longer than the file".into())));
    }
    let file = Arc::new(parquet::footer(&object.bytes(size - 8 - len, size - 8).await?, size).map_err(bad)?);
    let names: Vec<String> = file.columns.iter().map(|c| c.name.clone()).collect();
    let mut scanned = len + 8;
    for g in 0..file.groups() {
        let (start, end) = file.group_range(g);
        if end - start > 1 << 30 {
            return Err(bad(parquet::Error::Unsupported("row groups over 1 GiB".into())));
        }
        let bytes = object.bytes(start, end).await?;
        let f = file.clone();
        let rows = tokio::task::spawn_blocking(move || f.group(g, &bytes, start)).await.map_err(|e| S3Error::internal(e.to_string()))?.map_err(bad)?;
        scanned += end - start;
        if tx.send(Ok(select::Rows { names: names.clone(), rows, bytes: std::mem::take(&mut scanned) })).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

/// Bytes `start..end` of a version's body; `small` is its body if it is stored inline.
pub(crate) async fn object_body(st: &State, meta: &ObjectMeta, small: Option<Bytes>, start: u64, end: u64, data_key: Option<DataKey>) -> Result<Body, S3Error> {
    Ok(match (small, &meta.data) {
        _ if start == end => empty(),
        (Some(data), _) => full(unseal(data_key.as_ref(), data)?.slice(start as usize..end as usize)),
        (None, store::Data::Remote(t)) => tier::read(&st.remotes(), t, start, end).await?,
        (None, _) => {
            let mut rx = blob_chunks(st.store.clone(), meta.blobs().to_vec(), start, end, data_key);
            // The first chunk decides the status: a 200 cannot be taken back.
            let first = rx.recv().await.transpose()?;
            Body { inner: BodyInner::Channel { first, rx }, report: None }
        }
    })
}

fn with_checksum(res: hyper::http::response::Builder, sum: Option<&Checksum>) -> hyper::http::response::Builder {
    match sum {
        Some(c) => res.header(c.algo.header_name(), c.encoded()).header(&H_AMZ_CHECKSUM_TYPE, c.kind()),
        None => res,
    }
}

fn invalid_part_number() -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidPart", "The requested part number does not exist")
}

/// A body of the chunks sent on `rx`, ending when every sender is gone.
pub(crate) fn channel_body(rx: mpsc::Receiver<io::Result<Bytes>>) -> Body {
    Body { inner: BodyInner::Channel { first: None, rx }, report: None }
}

pub(crate) fn stream_blobs(store: Store, blobs: Vec<Blob>, start: u64, end: u64, key: Option<DataKey>) -> Body {
    channel_body(blob_chunks(store, blobs, start, end, key))
}

/// Reads bytes [start, end) of the object made of `blobs` in the background, decrypted with
/// `key` if given. A read error is the last item, so a response body built from it ends
/// truncated rather than wrong. One that is not the first item is logged here, as a response
/// under way cannot report it.
fn blob_chunks(store: Store, blobs: Vec<Blob>, start: u64, end: u64, key: Option<DataKey>) -> mpsc::Receiver<io::Result<Bytes>> {
    let (tx, rx) = mpsc::channel(4);
    let pieces = Pieces::new(store, blobs, start, end, key);
    tokio::task::spawn_blocking(move || send_pieces(pieces, tx));
    rx
}

/// Reads on this blocking thread for as long as the receiver keeps up. Once it does not, a task
/// waits for it instead and then goes on on another: a slow client must not hold a thread of the
/// pool every other request needs.
fn send_pieces(mut pieces: Pieces, tx: mpsc::Sender<io::Result<Bytes>>) {
    while let Some(piece) = pieces.next() {
        match tx.try_send(piece) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => return, // client went away
            Err(mpsc::error::TrySendError::Full(piece)) => {
                tokio::spawn(async move {
                    if tx.send(piece).await.is_ok() {
                        tokio::task::spawn_blocking(move || send_pieces(pieces, tx));
                    }
                });
                return;
            }
        }
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> io::Result<T> + Send + 'static) -> io::Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(io::Error::other)?
}

static SSE_POOL: crate::pool::BufPool = crate::pool::BufPool::new(32);

struct SseBuf(Vec<u8>);

impl SseBuf {
    fn take(cap: usize) -> Vec<u8> {
        SSE_POOL.take_with_cap(cap).unwrap_or_else(|| Vec::with_capacity(cap))
    }
}

impl AsRef<[u8]> for SseBuf {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for SseBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if v.capacity() >= 4096 && v.capacity() <= sse::CHUNK + 64 {
            SSE_POOL.put(v);
        }
    }
}

/// The piece of blob `b` holding plaintext offset `pos`, and the offset it starts at: the rest of
/// an erasure block, which the reader hands over without a copy, or a whole sealed chunk or
/// compressed frame. `frames` caches a compressed blob's frame table.
fn read_piece(reader: &mut ShardReader, frames: &mut Option<Frames>, b: &Blob, key: Option<&DataKey>, pos: u64) -> io::Result<(Bytes, u64)> {
    if let Some(k) = key {
        let (at, n, base, _) = sse::chunk_at(b.len, pos / sse::CHUNK as u64);
        let raw = reader.read_at(at, n)?;
        let mut sealed = SseBuf::take(n);
        sealed.extend_from_slice(&raw);
        k.open(b.id, base / sse::CHUNK as u64, &mut sealed)?;
        return Ok((Bytes::from_owner(SseBuf(sealed)), base));
    }
    if b.compressed {
        let frames = match frames {
            Some(f) => f,
            None => frames.insert(Frames::load(b.stored, |at, n| reader.read_at(at, n))?),
        };
        let base = pos - pos % FRAME as u64;
        let plain = (b.len - base).min(FRAME as u64) as usize;
        return Ok((frames.frame((pos / FRAME as u64) as usize, plain, |at, n| reader.read_at(at, n))?, base));
    }
    let n = (erasure::BLOCK - (pos % erasure::BLOCK as u64) as usize).min((b.len - pos) as usize);
    Ok((reader.read_at(pos, n)?, pos))
}

/// The blob being read, and where in it.
struct OpenBlob {
    blob: Blob,
    reader: ShardReader,
    frames: Option<Frames>,
    pos: u64,
    stop: u64,
}

/// The pieces of bytes [start, end) of the object made of `blobs`, in order. An error is the last.
struct Pieces {
    store: Store,
    /// Each blob left to read, with the part of it to read.
    todo: std::vec::IntoIter<(Blob, u64, u64)>,
    open: Option<OpenBlob>,
    key: Option<DataKey>,
    started: bool,
    /// Keeps the blobs' shards until the read ends.
    _reading: crate::erasure::Reading,
}

impl Pieces {
    fn new(store: Store, blobs: Vec<Blob>, start: u64, end: u64, key: Option<DataKey>) -> Self {
        let _reading = crate::erasure::Reading::new(blobs.iter().map(|b| b.id).collect());
        let mut offset = 0;
        let mut todo = Vec::new();
        for b in blobs {
            let (bs, be) = (offset, offset + b.len);
            offset = be;
            if be > start && bs < end {
                todo.push((b, start.max(bs) - bs, end.min(be) - bs));
            }
        }
        Pieces { store, todo: todo.into_iter(), open: None, key, started: false, _reading }
    }

    fn read(&mut self) -> io::Result<Option<Bytes>> {
        loop {
            if let Some(o) = self.open.as_mut().filter(|o| o.pos < o.stop) {
                // Every block is checked against its shards' CRCs before it is sent.
                let (buf, base) = read_piece(&mut o.reader, &mut o.frames, &o.blob, self.key.as_ref(), o.pos)?;
                let next = (base + buf.len() as u64).min(o.stop);
                let buf = buf.slice((o.pos - base) as usize..(next - base) as usize);
                o.pos = next;
                return Ok(Some(buf));
            }
            if let Some(o) = self.open.take()
                && !o.reader.bad.is_empty()
            {
                self.store.disks.report_damage(o.blob.id, o.blob.stored);
            }
            let Some((blob, pos, stop)) = self.todo.next() else { return Ok(None) };
            let mut reader = ShardReader::new(self.store.disks.clone(), blob.id, blob.stored);
            if !blob.compressed {
                let stored_stop = if self.key.is_some() { sse::stored_len(stop) } else { stop };
                reader.set_prefetch_end(stored_stop);
            }
            self.open = Some(OpenBlob { blob, reader, frames: None, pos, stop });
        }
    }
}

impl Iterator for Pieces {
    type Item = io::Result<Bytes>;

    fn next(&mut self) -> Option<Self::Item> {
        let piece = self.read().transpose()?;
        if let Err(e) = &piece {
            if self.started {
                warn!("read failed: {e}");
            }
            (self.open, self.todo) = (None, Vec::new().into_iter());
        }
        self.started = true;
        Some(piece)
    }
}

fn checksum_algorithm(h: &HeaderMap) -> Result<Option<Algo>, S3Error> {
    let unsupported = || S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", "Unsupported checksum algorithm");
    auth::one_header(h, &H_AMZ_CHECKSUM_ALGO)?.map(|v| v.to_str().ok().and_then(Algo::parse).ok_or_else(unsupported)).transpose()
}

async fn create_upload(st: &State, bucket: String, key: String, h: &HeaderMap, origin: &Origin) -> Result<Response<Body>, S3Error> {
    let headers = stored_headers(h);
    let invalid = |m: &str| S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", m.to_owned());
    let algo = checksum_algorithm(h)?;
    let full_object = match auth::one_header(h, "x-amz-checksum-type")?.map(|v| v.as_bytes()) {
        // CRC64NVME only comes as a whole-object checksum.
        None => algo == Some(Algo::Crc64Nvme),
        Some(b"FULL_OBJECT") => true,
        Some(b"COMPOSITE") => false,
        Some(_) => return Err(invalid("Invalid checksum type")),
    };
    let checksum = match algo {
        Some(a) if full_object && !a.combines() => return Err(invalid("The FULL_OBJECT checksum type needs a CRC algorithm")),
        Some(Algo::Crc64Nvme) if !full_object => return Err(invalid("CRC64NVME only supports the FULL_OBJECT checksum type")),
        None if h.contains_key("x-amz-checksum-type") => return Err(invalid("A checksum type needs a checksum algorithm")),
        a => a.map(|a| (a, full_object)),
    };
    let (b, k) = (bucket.clone(), key.clone());
    let (retention, legal_hold) = lock_headers(h)?;
    let want_sse = sse::for_write(h)?;
    let default = st.store.bucket(&b)?.encryption.clone();
    let (sse, _, sse_req) = new_key(st, want_sse, default.as_ref()).await?;
    let mode = sse.as_ref().map(|s| s.mode.clone());
    let (acl, owner) = header_acl(st, &bucket, h, &origin.principal)?;
    let upload = store::Upload { bucket: bucket.clone(), key: k, headers, tags: header_tags(h)?, retention, legal_hold, created: unix_ms(), checksum, sse, acl, owner };
    let id = st.store.create_upload(upload, Some(origin.principal.as_str()).filter(|p| !p.is_empty())).await?;
    let mut x = format!("{XML_DECL}<InitiateMultipartUploadResult{XMLNS}>");
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "Key", &key);
    tag(&mut x, "UploadId", &id);
    x += "</InitiateMultipartUploadResult>";
    let mut res = with_sse(Response::builder().header(header::CONTENT_TYPE, "application/xml"), mode.as_ref(), sse_req.as_ref());
    if let Some((algo, full_object)) = checksum {
        res = res.header("x-amz-checksum-algorithm", algo.name()).header("x-amz-checksum-type", if full_object { "FULL_OBJECT" } else { "COMPOSITE" });
    }
    Ok(res.body(full(x))?)
}

fn upload_compressible(headers: &[(String, String)], key: &str) -> bool {
    compress::wanted(headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("content-type")).map(|(_, v)| v.as_str()), key)
}

async fn upload_part(st: &State, bucket: String, key: String, q: &Query, h: &HeaderMap, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let n = part_number(q)?;
    let up = upload_known(st, &id, &bucket, &key).await?; // fail before receiving the body
    let bm = st.store.bucket(&bucket)?;
    check_quota(st, &bucket, &bm, Some(&key), declared_len(h))?;
    if let Some((algo, _)) = up.checksum {
        payload.require(algo)?;
    }
    let sse_req = sse::customer(h, sse::CUSTOMER)?;
    let data_key = st.keys.open(up.sse.as_ref(), sse_req.as_ref()).await?;
    let compress = upload_compressible(&up.headers, &key);
    let (blob, md5, _) = spill(&st.store, Md5::new(), Vec::new(), Source::Payload(&mut payload), content_md5(h)?, None, Encoding::new(data_key.as_ref(), compress)).await?;
    let checksum = payload.checksum().cloned();
    let part = Part { blob, md5, mtime: unix_ms(), checksum: checksum.clone() };
    match st.store.put_part(&id, &bucket, &key, n, part).await {
        Ok(old) => discard(st, old),
        Err(e) => {
            discard_failed(st, vec![blob], &e);
            return Err(e);
        }
    }
    let res = with_checksum(Response::builder().header(header::ETAG, format!("\"{}\"", crate::hex::encode(md5))), checksum.as_ref());
    Ok(with_sse(res, up.sse.as_ref().map(|s| &s.mode), sse_req.as_ref()).body(empty())?)
}

/// An upload, after catching up with the cluster if this node doesn't know it yet: object
/// writes skip the barrier, and the upload may have been created through another node.
async fn upload_known(st: &State, id: &str, bucket: &str, key: &str) -> Result<store::Upload, S3Error> {
    let read = || {
        let (i, b, k) = (id.to_owned(), bucket.to_owned(), key.to_owned());
        db(st, move |s| s.upload(&i, &b, &k))
    };
    match read().await {
        Err(e) if e.code == "NoSuchUpload" && st.store.clustered() => {
            st.store.barrier().await?;
            read().await
        }
        r => r,
    }
}

async fn complete_upload(st: &State, bucket: String, key: String, q: &Query, h: &HeaderMap, mut payload: Payload, origin: &Origin) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let expect = expect(h)?;
    let sse_req = sse::customer(h, sse::CUSTOMER)?;
    let invalid = |m: &str| S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", m);
    let declared_size = h.get("x-amz-mp-object-size").map(|v| v.to_str().ok().and_then(|v| v.parse::<u64>().ok()).ok_or_else(|| invalid("Invalid x-amz-mp-object-size"))).transpose()?;
    // An SSE-C upload completes only with its key, and with the checksum type it began with.
    let open = match upload_known(st, &id, &bucket, &key).await {
        Ok(up) => {
            st.keys.open(up.sse.as_ref(), sse_req.as_ref()).await?;
            // Without a checksum algorithm, S3 takes a whole object's checksum.
            let full = up.checksum.is_none_or(|(_, full)| full);
            if let Some(kind) = auth::one_header(h, "x-amz-checksum-type")?
                && kind.as_bytes() != if full { &b"FULL_OBJECT"[..] } else { b"COMPOSITE" }
            {
                return Err(invalid("The checksum type does not match the one the upload was created with"));
            }
            Some(up.checksum)
        }
        Err(e) if e.code == "NoSuchUpload" => None, // perhaps a retried completion, which the store answers
        Err(e) => return Err(e),
    };
    payload.ignore_checksum();
    let body = String::from_utf8(payload.read_all(4 << 20).await?).map_err(|_| S3Error::malformed_xml())?;
    let checksum = open.flatten();
    let mut parts = std::collections::HashMap::new();
    if open.is_some() && (declared_size.is_some() || (checksum.is_none() && body.contains("<Checksum"))) {
        // Checked before the commit, so a part replaced meanwhile goes unseen; the
        // store would have to take the size and the algorithms to close that.
        let (i, b, k) = (id.clone(), bucket.clone(), key.clone());
        parts.extend(db(st, move |s| s.list_parts(&i, &b, &k, 0, 10_000)).await?.0);
    }
    let chosen = chosen_parts(&body, |n| checksum.map(|(algo, _)| algo).or_else(|| Some(parts.get(&n)?.checksum.as_ref()?.algo)))?;
    if let Some(size) = declared_size
        && let Some(sum) = chosen.iter().map(|c| parts.get(&c.number).map(|p| p.blob.len)).sum::<Option<u64>>()
        && open.is_some()
        && sum != size
    {
        return Err(invalid("x-amz-mp-object-size does not match the size of the parts"));
    }
    let want = completed_checksum(h, checksum, chosen.len())?;
    let bm = st.store.bucket(&bucket)?;
    let notice = notice(&bm, origin, Some("s3:ObjectCreated:CompleteMultipartUpload"));
    let done = st.store.complete_upload(&id, &bucket, &key, chosen, want, expect, notice).await?;
    let (etag, version_id) = (done.etag, done.version_id);
    discard(st, done.garbage);
    let mut x = format!("{XML_DECL}<CompleteMultipartUploadResult{XMLNS}>");
    tag(&mut x, "Location", &format!("/{bucket}/{key}"));
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "Key", &key);
    tag(&mut x, "ETag", &format!("\"{etag}\""));
    if let Some(c) = &done.checksum {
        tag(&mut x, &c.algo.xml_tag(), &c.encoded());
        tag(&mut x, "ChecksumType", c.kind());
    }
    x += "</CompleteMultipartUploadResult>";
    let mut res = with_sse(Response::builder().header(header::CONTENT_TYPE, "application/xml"), done.sse.as_ref(), sse_req.as_ref());
    if let Some(v) = version_id {
        res = res.header("x-amz-version-id", v);
    }
    Ok(res.body(full(x))?)
}

fn wrong_algorithm(upload: Algo) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", format!("Checksum algorithm must be {}", upload.name()))
}

/// The checksum a CompleteMultipartUpload of `parts` parts must match, as the store writes it: a
/// COMPOSITE one ends in the part count, which some clients (minio-go 7.0.94) leave out. It is
/// added here and not where the store compares, which nodes of different versions must do alike.
/// `upload` is the algorithm the upload was created with, and whether for a FULL_OBJECT checksum.
fn completed_checksum(h: &HeaderMap, upload: Option<(Algo, bool)>, parts: usize) -> Result<Option<String>, S3Error> {
    let Some((algo, want)) = Algo::ALL.into_iter().find_map(|a| Some((a, h.get(a.header())?.to_str().ok()?.trim()))) else { return Ok(None) };
    match upload {
        Some((a, _)) if a != algo => Err(wrong_algorithm(a)),
        Some((_, false)) if !want.contains('-') => Ok(Some(format!("{want}-{parts}"))),
        _ => Ok(Some(want.to_owned())),
    }
}

/// The parts a CompleteMultipartUpload body lists. A part number listed twice in a row, as by a
/// client that sent the part again and kept both ETags, counts once, with the ETag listed last.
/// The store compares a part's checksum by value alone, so one of another algorithm than the
/// part's, which `algo` gives by part number, is refused here.
pub(crate) fn chosen_parts(body: &str, algo: impl Fn(u32) -> Option<Algo>) -> Result<Vec<store::ChosenPart>, S3Error> {
    let mut chosen: Vec<store::ChosenPart> = Vec::new();
    for p in xml_tags(body, "Part") {
        let n = xml_tags(p, "PartNumber").first().and_then(|n| n.trim().parse().ok());
        let etag = xml_tags(p, "ETag").first().map(|e| xml_unescape(e)).transpose()?;
        let (Some(number), Some(etag)) = (n, etag) else { return Err(S3Error::malformed_xml()) };
        let mut checksum = None;
        for a in Algo::ALL {
            for v in xml_tags(p, &a.xml_tag()) {
                if let Some(algo) = algo(number).filter(|algo| *algo != a) {
                    return Err(wrong_algorithm(algo));
                }
                if checksum.replace(v.trim().to_owned()).is_some() {
                    return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", "Expecting a single checksum per part"));
                }
            }
        }
        if chosen.last().is_some_and(|c| c.number == number) {
            chosen.pop();
        }
        chosen.push(store::ChosenPart { number, etag: etag.trim().trim_matches('"').to_owned(), checksum });
    }
    Ok(chosen)
}

async fn object_attributes(st: &State, bucket: String, key: String, q: &Query, h: &HeaderMap) -> Result<Response<Body>, S3Error> {
    let version = version_param(q)?;
    let wanted: Vec<String> = h.get_all("x-amz-object-attributes").iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).map(|a| a.trim().to_owned()).collect();
    let bad = || S3Error::invalid_argument("Invalid part-number marker or max-parts");
    let marker: usize = h.get("x-amz-part-number-marker").map(|v| v.to_str().ok().and_then(|v| v.parse().ok()).ok_or_else(bad)).transpose()?.unwrap_or(0);
    let max: usize = h.get("x-amz-max-parts").map(|v| v.to_str().ok().and_then(|v| v.parse().ok()).ok_or_else(bad)).transpose()?.unwrap_or(1000).min(1000);
    let sse_req = sse::supplied(h)?;
    let (meta, _, b) = db(st, move |s| s.get(&bucket, &key, version, false)).await?;
    st.keys.open(meta.sse.as_ref(), sse_req.as_ref()).await?;
    let has = |a: &str| wanted.iter().any(|w| w == a);
    let mut x = format!("{XML_DECL}<GetObjectAttributesResponse{XMLNS}>");
    if has("ETag") {
        tag(&mut x, "ETag", &meta.etag);
    }
    if let (true, Some(c)) = (has("Checksum"), &meta.checksum) {
        x += "<Checksum>";
        tag(&mut x, &c.algo.xml_tag(), &c.encoded());
        tag(&mut x, "ChecksumType", c.kind());
        x += "</Checksum>";
    }
    if has("ObjectParts") && meta.etag.contains('-') {
        let parts = meta.part_lens();
        let page: Vec<usize> = (marker..parts.len()).take(max).collect();
        x += "<ObjectParts>";
        tag(&mut x, "PartsCount", &parts.len().to_string());
        tag(&mut x, "PartNumberMarker", &marker.to_string());
        if let Some(last) = page.last() {
            tag(&mut x, "NextPartNumberMarker", &(last + 1).to_string());
        }
        tag(&mut x, "MaxParts", &max.to_string());
        tag(&mut x, "IsTruncated", if page.last().is_some_and(|l| l + 1 < parts.len()) { "true" } else { "false" });
        for i in page {
            x += "<Part>";
            tag(&mut x, "PartNumber", &(i + 1).to_string());
            tag(&mut x, "Size", &parts[i].to_string());
            if let (Some(c), Some(v)) = (&meta.checksum, meta.part_checksums.get(i)) {
                tag(&mut x, &c.algo.xml_tag(), &Checksum { value: v.to_vec(), parts: None, ..c.clone() }.encoded());
            }
            x += "</Part>";
        }
        x += "</ObjectParts>";
    }
    if has("StorageClass") {
        tag(&mut x, "StorageClass", meta.storage_class());
    }
    if has("ObjectSize") {
        tag(&mut x, "ObjectSize", &meta.size.to_string());
    }
    x += "</GetObjectAttributesResponse>";
    let mut res = Response::builder().header(header::CONTENT_TYPE, "application/xml").header(header::LAST_MODIFIED, http_date(meta.mtime));
    if b.versioned() {
        res = res.header("x-amz-version-id", meta.version_id());
    }
    Ok(res.body(full(x))?)
}

async fn upload_part_copy(st: &State, bucket: String, key: String, q: &Query, h: &HeaderMap) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let n = part_number(q)?;
    let (i, b, k) = (id.clone(), bucket.clone(), key.clone());
    let up = db(st, move |s| s.upload(&i, &b, &k)).await?;
    let sse_req = sse::customer(h, sse::CUSTOMER)?;
    let data_key = st.keys.open(up.sse.as_ref(), sse_req.as_ref()).await?;
    let src_req = sse::customer(h, sse::COPY_SOURCE_CUSTOMER)?;
    let (src_bucket, src_key, src_version) = copy_source(h)?;
    let (src, body, src_b) = db(st, move |s| s.get(&src_bucket, &src_key, src_version, true)).await?;
    if matches!(src.data, store::Data::Remote(_)) {
        return Err(S3Error::new(StatusCode::FORBIDDEN, "InvalidObjectState", "The operation is not valid for the object's storage class"));
    }
    let src_data_key = st.keys.open(src.sse.as_ref(), src_req.as_ref()).await?;
    preconditions(h, "x-amz-copy-source-", &src)?;
    let (start, end) = match h.get("x-amz-copy-source-range").map(|v| v.to_str().unwrap_or("")) {
        None => (0, src.size),
        Some(r) => {
            let (a, b) = r
                .strip_prefix("bytes=")
                .and_then(|r| r.split_once('-'))
                .and_then(|(a, b)| Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?)))
                .ok_or_else(|| S3Error::invalid_argument("The x-amz-copy-source-range value must be of the form bytes=first-last"))?;
            if a > b || b >= src.size {
                return Err(S3Error::new(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange", format!("Range specified is not valid for source object of size: {}", src.size)));
            }
            (a, b + 1)
        }
    };
    let bm = st.store.bucket(&bucket)?;
    check_quota(st, &bucket, &bm, Some(&key), end - start)?;
    let algo = up.checksum.map(|(a, _)| a);
    let compress = upload_compressible(&up.headers, &key);
    let (blob, md5, checksum) = match body {
        Some(body) => {
            let body = unseal(src_data_key.as_ref(), body)?;
            let slice = &body[start as usize..end as usize];
            let mut md5 = Md5::new();
            md5.update(slice);
            spill(&st.store, md5, slice.to_vec(), Source::Done, None, algo, Encoding::new(data_key.as_ref(), compress)).await?
        }
        None => {
            let chunks = blob_chunks(st.store.clone(), src.blobs().to_vec(), start, end, src_data_key);
            spill(&st.store, Md5::new(), Vec::new(), Source::Chunks(chunks), None, algo, Encoding::new(data_key.as_ref(), compress)).await?
        }
    };
    let part = Part { blob, md5, mtime: unix_ms(), checksum: checksum.clone() };
    let mtime = part.mtime;
    match st.store.put_part(&id, &bucket, &key, n, part).await {
        Ok(old) => discard(st, old),
        Err(e) => {
            discard_failed(st, vec![blob], &e);
            return Err(e);
        }
    }
    let mut x = format!("{XML_DECL}<CopyPartResult{XMLNS}>");
    tag(&mut x, "LastModified", &iso8601(mtime));
    tag(&mut x, "ETag", &format!("\"{}\"", crate::hex::encode(md5)));
    if let Some(c) = &checksum {
        tag(&mut x, &c.algo.xml_tag(), &c.encoded());
    }
    x += "</CopyPartResult>";
    let mut res = with_sse(Response::builder().header(header::CONTENT_TYPE, "application/xml"), up.sse.as_ref().map(|s| &s.mode), sse_req.as_ref());
    if src_b.versioned() {
        res = res.header("x-amz-copy-source-version-id", src.version_id());
    }
    Ok(res.body(full(x))?)
}

async fn list_parts(st: &State, bucket: String, key: String, q: &Query, owner: &str) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let bad = || S3Error::invalid_argument("Invalid list-parts argument");
    let marker: u32 = q.get("part-number-marker").map(|m| m.parse().map_err(|_| bad())).transpose()?.unwrap_or(0);
    let max: usize = q.get("max-parts").map(|m| m.parse().map_err(|_| bad())).transpose()?.unwrap_or(1000).min(1000);
    let (i, b, k) = (id.clone(), bucket.clone(), key.clone());
    let (parts, truncated) = db(st, move |s| s.list_parts(&i, &b, &k, marker, max)).await?;
    let i = id.clone();
    // Uploads started anonymously, or before initiators were recorded, show the bucket owner.
    let initiator = db(st, move |s| s.initiator(&i)).await?;
    let by = initiator.as_deref().unwrap_or(owner);
    let mut x = format!("{XML_DECL}<ListPartsResult{XMLNS}>");
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "Key", &key);
    tag(&mut x, "UploadId", &id);
    tag(&mut x, "PartNumberMarker", &marker.to_string());
    if let Some((n, _)) = parts.last() {
        tag(&mut x, "NextPartNumberMarker", &n.to_string());
    }
    tag(&mut x, "MaxParts", &max.to_string());
    tag(&mut x, "IsTruncated", if truncated { "true" } else { "false" });
    for (n, p) in &parts {
        x += "<Part>";
        tag(&mut x, "PartNumber", &n.to_string());
        tag(&mut x, "LastModified", &iso8601(p.mtime));
        tag(&mut x, "ETag", &format!("\"{}\"", crate::hex::encode(p.md5)));
        tag(&mut x, "Size", &p.blob.len.to_string());
        if let Some(c) = &p.checksum {
            tag(&mut x, &c.algo.xml_tag(), &c.encoded());
        }
        x += "</Part>";
    }
    x += &format!("{}{}<StorageClass>STANDARD</StorageClass></ListPartsResult>", initiator_xml(by), owner_xml(owner));
    xml(x)
}

async fn list_uploads(st: &State, bucket: String, q: &Query, owner: &str) -> Result<Response<Body>, S3Error> {
    let prefix = q.get("prefix").unwrap_or("").to_owned();
    let delimiter = q.get("delimiter").filter(|d| !d.is_empty());
    let key_marker = q.get("key-marker").unwrap_or("");
    let id_marker = q.get("upload-id-marker").filter(|_| !key_marker.is_empty()).unwrap_or("");
    let max: usize = q.get("max-uploads").map(|m| m.parse().map_err(|_| S3Error::invalid_argument("Invalid max-uploads"))).transpose()?.unwrap_or(1000).min(1000);
    let url = q.get("encoding-type") == Some("url");
    enum Row {
        Prefix(String),
        Upload(String, Box<store::Upload>, Option<String>),
    }
    let (b, p, d, km, im) = (bucket.clone(), prefix.clone(), delimiter.map(str::to_owned), key_marker.to_owned(), id_marker.to_owned());
    let (rows, truncated) = db(st, move |s| {
        // Without an upload id marker, the key marker skips every upload of that key; a marker
        // that is a common prefix (it ends with the delimiter) skips every key under it.
        let marker_prefix = d.as_deref().is_some_and(|d| km.ends_with(d));
        let after_marker = |id: &str, key: &str| !(marker_prefix && key.starts_with(&km)) && if im.is_empty() { key > km.as_str() } else { (key, id) > (km.as_str(), im.as_str()) };
        let (mut rows, mut truncated, mut last_prefix) = (Vec::new(), false, None::<String>);
        s.each_upload(&b, &p, (&km, &im), |id, up, initiator| {
            if !after_marker(id, &up.key) {
                return true;
            }
            let cp = d.as_deref().and_then(|d| up.key[p.len()..].find(d).map(|i| up.key[..p.len() + i + d.len()].to_owned()));
            if cp.is_some() && cp == last_prefix {
                return true;
            }
            if rows.len() == max {
                truncated = true;
                return false;
            }
            rows.push(match cp {
                Some(cp) => {
                    last_prefix = Some(cp.clone());
                    Row::Prefix(cp)
                }
                None => Row::Upload(id.to_owned(), Box::new(up), initiator),
            });
            true
        })?;
        Ok((rows, truncated))
    })
    .await?;

    let enc = |s: &str| if url { utf8_percent_encode(s, PATH).to_string() } else { s.to_owned() };
    let (mut entries, mut prefixes, mut last) = (String::new(), Vec::<String>::new(), None);
    for row in rows {
        match row {
            Row::Prefix(cp) => {
                last = Some((cp.clone(), String::new()));
                prefixes.push(cp);
            }
            Row::Upload(id, up, initiator) => {
                entries += "<Upload>";
                tag(&mut entries, "Key", &enc(&up.key));
                tag(&mut entries, "UploadId", &id);
                let by = initiator.as_deref().unwrap_or(owner);
                entries += &initiator_xml(by);
                entries += &owner_xml(owner);
                entries += "<StorageClass>STANDARD</StorageClass>";
                tag(&mut entries, "Initiated", &iso8601(up.created));
                entries += "</Upload>";
                last = Some((up.key, id));
            }
        }
    }
    let mut x = format!("{XML_DECL}<ListMultipartUploadsResult{XMLNS}>");
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "KeyMarker", &enc(key_marker));
    tag(&mut x, "UploadIdMarker", id_marker);
    if let (true, Some((k, id))) = (truncated, &last) {
        tag(&mut x, "NextKeyMarker", &enc(k));
        if !id.is_empty() {
            tag(&mut x, "NextUploadIdMarker", id);
        }
    }
    tag(&mut x, "Prefix", &enc(&prefix));
    if let Some(d) = delimiter {
        tag(&mut x, "Delimiter", &enc(d));
    }
    if url {
        tag(&mut x, "EncodingType", "url");
    }
    tag(&mut x, "MaxUploads", &max.to_string());
    tag(&mut x, "IsTruncated", if truncated { "true" } else { "false" });
    x += &entries;
    for cp in &prefixes {
        x += "<CommonPrefixes>";
        tag(&mut x, "Prefix", &enc(cp));
        x += "</CommonPrefixes>";
    }
    x += "</ListMultipartUploadsResult>";
    xml(x)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_settings_never_made_are_unset() {
        assert!(never_set("NoSuchCORSConfiguration"));
        assert!(!["NoSuchBucket", "NoSuchKey", "NoSuchVersion"].into_iter().any(never_set));
    }

    #[test]
    fn may_says_no_only_to_what_would_be_refused() {
        let creds = |k: &str| auth::Credentials { access_key: k.into(), secret_key: "secret123".into() };
        let user = |id: &str, policies: &[&str]| store::IamUser {
            id: id.into(),
            email: None,
            access_key: id.into(),
            secret_key: "secret123".into(),
            policies: policies.iter().map(|p| p.to_string()).collect(),
            keys: Vec::new(),
            disabled: false,
            rate: None,
            limits: Default::default(),
        };
        let allow = |rest: &str| format!(r#"{{"Statement":[{{"Effect":"Allow","Action":"s3:*",{rest}}}]}}"#);
        let policies = [
            ("home", allow(r#""Resource":"arn:aws:s3:::b/home/*""#)),
            ("office", allow(r#""Resource":"arn:aws:s3:::*","Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#)),
        ];
        let iam = store::Iam {
            users: vec![user("owner", &[]), user("other", &[]), user("reader", &["readonly"]), user("writer", &["readwrite"]), user("homely", &["home"]), user("office", &["office"])],
            policies: policies.into_iter().map(|(n, p)| (n.to_owned(), p)).collect(),
            ..Default::default()
        };
        let users = auth::Users::load(creds("root"), None).unwrap().with_stored(iam).unwrap();
        let mut bucket = BucketMeta {
            created: 0,
            versioning: Versioning::Unversioned,
            tags: Vec::new(),
            object_lock: false,
            default_retention: None,
            lifecycle: Vec::new(),
            encryption: None,
            cors: Vec::new(),
            acl: None,
            policy: None,
            public_block: None,
            owner: "owner".into(),
            notification: Vec::new(),
            replication: Vec::new(),
            quota: None,
            versioning_exclusions: Default::default(),
            rate: None,
            inventory: Vec::new(),
            limits: Default::default(),
        };
        let ask = |b: &BucketMeta, user: &str, prefix: &str| {
            let may = may(Some(("b", b)), &users, user, prefix);
            (may["s3:PutObject"], may["s3:PutBucketTagging"])
        };
        assert_eq!(ask(&bucket, "owner", ""), (true, true));
        assert_eq!(ask(&bucket, "writer", ""), (true, true));
        assert_eq!(ask(&bucket, "other", ""), (false, false), "someone else's bucket");
        assert_eq!(ask(&bucket, "reader", ""), (false, false));
        assert_eq!(ask(&bucket, "office", ""), (true, true), "a condition may hold");
        assert_eq!(ask(&bucket, "homely", ""), (true, false), "a folder below may be written");
        assert_eq!(ask(&bucket, "homely", "home/a/"), (true, false));
        assert_eq!(ask(&bucket, "homely", "work/"), (false, false));

        let deny = |rest: &str| Some(policy::parse(&format!(r#"{{"Statement":[{{"Effect":"Deny","Principal":"*","Action":"s3:*",{rest}}}]}}"#), "b").unwrap());
        bucket.policy = deny(r#""Resource":"arn:aws:s3:::b/home/*""#);
        assert_eq!(ask(&bucket, "writer", ""), (true, true), "only a folder below is closed");
        assert_eq!(ask(&bucket, "writer", "home/"), (false, true));
        bucket.policy = deny(r#""Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"],"Condition":{"Bool":{"aws:SecureTransport":"false"}}"#);
        assert_eq!(ask(&bucket, "writer", ""), (true, true), "a condition may not hold");
        assert_eq!(ask(&bucket, "reader", ""), (false, false), "a conditional Deny grants nothing");

        bucket.policy = Some(policy::parse(r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":"other"},"Action":["s3:DeleteBucketPolicy","s3:DeleteBucketWebsite"],"Resource":"arn:aws:s3:::b"}]}"#, "b").unwrap());
        let other = may(Some(("b", &bucket)), &users, "other", "");
        let yes: Vec<_> = other.into_iter().filter(|(_, yes)| *yes).map(|(a, _)| a).collect();
        assert_eq!(yes, ["s3:DeleteBucketPolicy", "s3:DeleteBucketWebsite"], "removing is allowed apart from changing");

        let create = |user: &str| may(None, &users, user, "")["s3:CreateBucket"];
        assert_eq!(["owner", "writer", "reader", "homely"].map(create), [true, true, false, false]);
    }

    #[test]
    fn iso8601_times_keep_their_instant() {
        let t = parse_iso8601_ms("2030-01-02T03:04:05Z").unwrap();
        assert_eq!(iso8601(t), "2030-01-02T03:04:05.000Z");
        assert_eq!(parse_iso8601_ms("2030-01-02T03:04:05.678Z"), Some(t + 678));
        assert_eq!(parse_iso8601_ms("2030-01-02T03:04:05.6789"), Some(t + 678));
        assert_eq!(parse_iso8601_ms("2030-01-02T05:04:05+02:00"), Some(t));
        assert_eq!(parse_iso8601_ms("2030-01-01T22:04:05-0500"), Some(t));
        for bad in ["2030-13-02T03:04:05Z", "2030-02-30T03:04:05Z", "2030-01-02T24:04:05Z", "2030-01-02T03:04:05.Z", "2030-01-02T03:04:05+2:00", "2030-1-02T03:04:05Z", "2030-01-02"] {
            assert_eq!(parse_iso8601_ms(bad), None, "{bad}");
        }
    }

    #[test]
    fn disk_blocks_read_counts_disk_reads_only() {
        use std::os::{fd::AsRawFd, unix::fs::FileExt};
        // /var/tmp is usually a disk file system; the temp dir may be tmpfs, which reads no blocks.
        let path = std::path::Path::new("/var/tmp").join(format!("objelith-blocks-{}", uuid::Uuid::new_v4().simple()));
        std::fs::write(&path, vec![7u8; 1 << 20]).unwrap();
        let file = std::fs::File::open(&path).unwrap();
        file.sync_all().unwrap();
        // SAFETY: fadvise only hints the kernel about an open descriptor's cached pages.
        assert_eq!(unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) }, 0);
        let mut buf = [0u8; 4096];
        let before = disk_blocks_read().unwrap();
        file.read_exact_at(&mut buf, 300 << 10).unwrap();
        let cold = disk_blocks_read().unwrap();
        file.read_exact_at(&mut buf, 300 << 10).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(cold > before, "a read the page cache misses reads blocks");
        assert_eq!(disk_blocks_read().unwrap(), cold, "a read the page cache serves reads none");
    }

    #[test]
    fn completed_checksums() {
        let want = |algo: Algo, value: &'static str, upload| {
            let h = HeaderMap::from_iter([(algo.header_name().clone(), HeaderValue::from_static(value))]);
            completed_checksum(&h, upload, 2).map(Option::unwrap).map_err(|e| e.code)
        };
        let (composite, full) = (Some((Algo::Crc32c, false)), Some((Algo::Crc32c, true)));
        assert_eq!(want(Algo::Crc32c, "+0NuKw==", composite).unwrap(), "+0NuKw==-2");
        // A count the client did send is compared, and a whole object's checksum has none.
        assert_eq!(want(Algo::Crc32c, "+0NuKw==-3", composite).unwrap(), "+0NuKw==-3");
        assert_eq!(want(Algo::Crc32c, "+0NuKw==", full).unwrap(), "+0NuKw==");
        assert_eq!(want(Algo::Crc32c, "+0NuKw==", None).unwrap(), "+0NuKw==");
        assert_eq!(want(Algo::Crc32, "+0NuKw==", composite).unwrap_err(), "InvalidRequest");
        assert!(completed_checksum(&HeaderMap::new(), composite, 2).unwrap().is_none());

        // The checksum of an empty part is AAAAAA== in both algorithms.
        let part = "<Part><PartNumber>1</PartNumber><ETag>e</ETag><ChecksumCRC32C>AAAAAA==</ChecksumCRC32C></Part>";
        assert_eq!(chosen_parts(part, |_| Some(Algo::Crc32c)).unwrap()[0].checksum.as_deref(), Some("AAAAAA=="));
        assert!(chosen_parts(part, |_| Some(Algo::Crc32)).is_err());
        for more in ["<ChecksumCRC32C>AAAAAQ==</ChecksumCRC32C></Part>", "<ChecksumCRC32>AAAAAQ==</ChecksumCRC32></Part>"] {
            assert!(chosen_parts(&part.replace("</Part>", more), |_| None).is_err());
        }
    }

    /// A header the scan misses is ignored without an error.
    #[test]
    fn header_flags_find_every_header_they_gate() {
        type F = HeaderFlags;
        let gated = [
            (F::ORIGIN, "origin"),
            (F::AUTH, "authorization"),
            (F::RANGE, "range"),
            (F::REPLICA, replicate::REPLICA),
            (F::CONTENT_MD5, "content-md5"),
            (F::SECURITY_TOKEN, "x-amz-security-token"),
            (F::EXPECTED_OWNER, "x-amz-expected-bucket-owner"),
            (F::ACL_OR_GRANT, "x-amz-acl"),
            (F::ACL_OR_GRANT, "x-amz-grant-read"),
            (F::COPY_SOURCE, "x-amz-copy-source"),
            (F::SSE, "x-amz-server-side-encryption"),
            (F::SSE, "x-amz-server-side-encryption-aws-kms-key-id"),
            (F::SSE, "x-amz-server-side-encryption-customer-key"),
            (F::PRECOND, "if-match"),
            (F::PRECOND, "if-none-match"),
            (F::PRECOND, "if-modified-since"),
            (F::PRECOND, "if-unmodified-since"),
            (F::IF_MATCH_EXTRA, "x-amz-if-match-last-modified-time"),
            (F::IF_MATCH_EXTRA, "x-amz-if-match-size"),
            (F::CHECKSUM_MODE, "x-amz-checksum-mode"),
            (F::PAYLOAD_EXTRA, "x-amz-decoded-content-length"),
            (F::PAYLOAD_EXTRA, "x-amz-trailer"),
            (F::PAYLOAD_EXTRA, "x-amz-sdk-checksum-algorithm"),
            (F::LOCK, "x-amz-object-lock-mode"),
            (F::LOCK, "x-amz-object-lock-retain-until-date"),
            (F::LOCK, "x-amz-object-lock-legal-hold"),
            (F::TAGGING, "x-amz-tagging"),
            (F::STORED_HDR, "x-amz-meta-a"),
        ];
        let checksums = Algo::ALL.iter().map(|a| (F::PAYLOAD_EXTRA, a.header_name().as_str().to_owned()));
        let stored = STORED_HEADERS.iter().map(|h| (F::STORED_HDR, h.to_string()));
        for (bit, name) in gated.map(|(bit, name)| (bit, name.to_owned())).into_iter().chain(checksums).chain(stored) {
            let h = HeaderMap::from_iter([(header::HeaderName::from_bytes(name.as_bytes()).unwrap(), header::HeaderValue::from_static("v"))]);
            assert_eq!(HeaderFlags::scan(&h).0, bit, "{name}");
        }
    }

    #[test]
    fn downloads_nobody_reads_hold_no_blocking_thread() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).max_blocking_threads(2).enable_all().build().unwrap();
        let dir = std::env::temp_dir().join(format!("objelith-slow-{}", uuid::Uuid::new_v4().simple()));
        rt.block_on(async {
            let st = crate::sftp::harness::server(&dir);
            let disks = st.store.disks.clone();
            let data: Vec<u8> = (0..12 * erasure::BLOCK).map(|i| (i / 1000) as u8).collect();
            let id = disks.new_id();
            let mut w = erasure::ShardWriter::create(disks, id).unwrap();
            for block in data.chunks(erasure::BLOCK) {
                w.write_block(Bytes::copy_from_slice(block)).unwrap();
            }
            w.finish().unwrap();
            let len = data.len() as u64;
            let blob = Blob { id, len, stored: len, compressed: false };
            // The object is the blob twice; the range starts in one and ends in the other.
            let (start, end) = (100, len + 5000);
            let mut stalled: Vec<_> = (0..8).map(|_| blob_chunks(st.store.clone(), vec![blob, blob], start, end, None)).collect();
            tokio::time::sleep(Duration::from_millis(300)).await;
            tokio::time::timeout(Duration::from_secs(5), tokio::task::spawn_blocking(|| ())).await.expect("a blocking thread is free").unwrap();
            let mut got = Vec::new();
            while let Some(piece) = stalled[0].recv().await {
                got.extend_from_slice(&piece.unwrap());
            }
            assert!(got == [&data[start as usize..], &data[..5000]].concat(), "the range came back changed");
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn form_uploads_obey_the_buckets_rate_limits() {
        let dir = std::env::temp_dir().join(format!("objelith-form-{}", uuid::Uuid::new_v4().simple()));
        let st = crate::sftp::harness::server(&dir);
        let bucket = format!("form-{}", uuid::Uuid::new_v4().simple());
        let open = access::from_headers(&HeaderMap::from_iter([(header::HeaderName::from_static("x-amz-acl"), header::HeaderValue::from_static("public-read-write"))]), "root").unwrap();
        st.store.create_bucket(&bucket, false, "root", open, None).await.unwrap();
        st.store.update_bucket(&bucket, BucketChange::Limits { rate: None, limits: rate::Limits { writes: Some(1), ..Default::default() } }).await.unwrap();
        let post = async || {
            let form = "--x\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nk\r\n--x\r\nContent-Disposition: form-data; name=\"file\"\r\n\r\nhi\r\n--x--\r\n";
            let req = Request::post(format!("/{bucket}")).header(header::CONTENT_TYPE, "multipart/form-data; boundary=x").body(Full::new(Bytes::from(form))).unwrap();
            handle(st.clone(), req).await.unwrap().status()
        };
        assert_eq!(post().await, StatusCode::NO_CONTENT);
        assert_eq!(post().await, StatusCode::SERVICE_UNAVAILABLE);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn presigned_urls_carry_headers_in_their_query() {
        let raw = "X-Amz-Signature=s&x-id=PutObject&x-amz-acl=public-read&X-Amz-Meta-A=1&x-amz-checksum-crc32=AAAAAA%3D%3D&x-amz-sdk-checksum-algorithm=CRC32&versionId=v";
        let mut h = HeaderMap::from_iter([(header::HeaderName::from_static("x-amz-meta-a"), header::HeaderValue::from_static("sent"))]);
        query_headers(&mut h, raw).unwrap();
        assert_eq!((&h["x-amz-acl"], &h["x-amz-sdk-checksum-algorithm"], &h["x-amz-meta-a"]), (&"public-read".parse().unwrap(), &"CRC32".parse().unwrap(), &"sent".parse().unwrap()));
        assert!(!h.contains_key("x-amz-checksum-crc32"));
        assert_eq!(Query::parse(raw).0, [("versionId".to_owned(), "v".to_owned())]);
        assert!(query_headers(&mut h, "x-amz-meta-b=a%0Ab").is_err());
    }

    #[test]
    fn object_writes_skip_the_barrier() {
        let (none, mut copy) = (HeaderMap::new(), HeaderMap::new());
        copy.insert("x-amz-copy-source", "/b/src".parse().unwrap());
        let skips = |m: Method, path: &str, query: &str, h: &HeaderMap| skips_barrier(&m, path, query, h);
        assert!(skips(Method::PUT, "/b/k", "", &none));
        assert!(skips(Method::PUT, "/b/dir/k", "", &none));
        assert!(skips(Method::PUT, "/b/k", "partNumber=1&uploadId=u", &none));
        assert!(skips(Method::POST, "/b/k", "uploadId=u", &none));
        assert!(skips(Method::DELETE, "/b/k", "", &none));
        assert!(skips(Method::DELETE, "/b/k", "versionId=v", &none));
        assert!(skips(Method::POST, "/b", "delete", &none));
        assert!(skips(Method::POST, "/b/", "delete", &none));
        for (m, path, query, h) in [
            (Method::GET, "/b/k", "", &none),
            (Method::HEAD, "/b/k", "", &none),
            (Method::GET, "/b", "", &none),
            (Method::GET, "/", "", &none),
            (Method::PUT, "/b/k", "", &copy),
            (Method::PUT, "/b/k", "partNumber=1&uploadId=u", &copy),
            (Method::PUT, "/b/k", "X-Amz-Copy-Source=%2Fb%2Fsrc", &none),
            (Method::POST, "/b/k", "uploads", &none),
            (Method::DELETE, "/b/k", "uploadId=u", &none),
            (Method::POST, "/b/k", "select&select-type=2", &none),
            (Method::POST, "/b", "", &none),
            (Method::PUT, "/b/k", "acl", &none),
            (Method::PUT, "/b/k", "tagging", &none),
            (Method::DELETE, "/b/k", "tagging", &none),
            (Method::PUT, "/b/k", "retention", &none),
            (Method::PUT, "/b/k", "legal-hold", &none),
            (Method::PUT, "/b", "", &none),
            (Method::DELETE, "/b", "", &none),
            (Method::DELETE, "/b/", "", &none),
            (Method::PUT, "/b", "policy", &none),
            (Method::PUT, "/b", "versioning", &none),
            (Method::PUT, "/b", "encryption", &none),
            (Method::PUT, "/b", "acl", &none),
            (Method::PUT, "/_admin/v1/users/alice", "", &none),
            (Method::DELETE, "/_admin/v1/users/alice", "", &none),
            (Method::OPTIONS, "/b/k", "", &none),
        ] {
            assert!(!skips(m.clone(), path, query, h), "{m} {path}?{query}");
        }
    }

    #[test]
    fn dates() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2013, 5, 24), 15849);
        for d in [-1000, 0, 15849, 20000, 60000] {
            let (y, m, dd) = civil_from_days(d);
            assert_eq!(days_from_civil(y, m, dd), d);
        }
        assert_eq!(iso8601(1_369_353_600_123), "2013-05-24T00:00:00.123Z");
        for ms in [0, 86_400_000, 951_782_400_000, 1_369_353_600_123, 1_709_164_799_999, 1_735_689_600_000, 4_102_444_800_000] {
            let expected = httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_millis(ms as u64));
            assert_eq!(http_date(ms), expected, "ms={ms}");
            assert_eq!(http_date_header(ms).to_str().unwrap(), expected, "ms={ms}");
        }
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range("bytes=0-9", 100).unwrap(), Some((0, 10)));
        assert_eq!(parse_range("bytes=90-", 100).unwrap(), Some((90, 100)));
        assert_eq!(parse_range("bytes=-10", 100).unwrap(), Some((90, 100)));
        assert_eq!(parse_range("bytes=50-500", 100).unwrap(), Some((50, 100)));
        assert_eq!(parse_range(&format!("bytes=5-{}", u64::MAX), 100).unwrap(), Some((5, 100)));
        assert_eq!(parse_range("bytes=0-1,5-6", 100).unwrap(), None);
        assert!(parse_range("bytes=100-", 100).is_err());
        assert!(parse_range("bytes=-5", 0).is_err());
    }

    #[test]
    fn tags() {
        let mut h = HeaderMap::new();
        h.insert("x-amz-tagging", "foo=bar&bar&a%20b=c+d".parse().unwrap());
        let pairs = |v: &[(&str, &str)]| v.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
        assert_eq!(header_tags(&h).unwrap(), pairs(&[("a b", "c d"), ("bar", ""), ("foo", "bar")]));
        let many = (0..11).map(|i| (i.to_string(), String::new())).collect();
        assert_eq!(valid_tags(many, 10).unwrap_err().code, "InvalidTag");
        assert!(valid_tags(pairs(&[("k", "1"), ("k", "2")]), 10).is_err(), "duplicate keys");
        assert!(valid_tags(pairs(&[(&"k".repeat(129), "")]), 10).is_err());
        assert!(valid_tags(pairs(&[("k", &"é".repeat(256))]), 10).is_ok(), "limits count characters");
    }

    #[test]
    fn xml_parsing() {
        let body = "<Delete><Object><Key>a&amp;b&#x41;</Key></Object><Object><Key>c</Key></Object></Delete>";
        let keys: Vec<_> = xml_tags(body, "Object").iter().map(|o| xml_unescape(xml_tags(o, "Key")[0]).unwrap()).collect();
        assert_eq!(keys, ["a&bA", "c"]);
    }

    #[test]
    fn non_ascii_metadata_goes_out_rfc2047_encoded() {
        let mut h = HeaderMap::new();
        h.insert("x-amz-meta-utf8", header::HeaderValue::from_bytes("Hello Worldé".as_bytes()).unwrap());
        h.insert("x-amz-meta-latin1", header::HeaderValue::from_bytes(b"caf\xe9").unwrap());
        h.insert("x-amz-meta-word", "=?UTF-8?B?w6k=?=".parse().unwrap());
        h.insert("x-amz-meta-q", "=?utf-8?Q?a_=C3=A9?=".parse().unwrap());
        h.insert("x-amz-meta-bad", "=?UTF-8?Q?=ZZ?=".parse().unwrap());
        h.insert("x-amz-meta-plain", "AMAZONS3".parse().unwrap());
        let stored: std::collections::HashMap<String, String> = stored_headers(&h).into_iter().collect();
        assert_eq!(stored["x-amz-meta-utf8"], "Hello Worldé");
        assert_eq!(stored["x-amz-meta-latin1"], "café", "bytes that are not UTF-8 are kept as ISO-8859-1");
        assert_eq!(stored["x-amz-meta-word"], "é");
        assert_eq!(stored["x-amz-meta-q"], "a é");
        assert_eq!(stored["x-amz-meta-bad"], "=?UTF-8?Q?=ZZ?=", "a malformed word is kept as sent");
        let out = |k: &str| stored_header_value(k, &stored[k]).unwrap();
        assert_eq!(out("x-amz-meta-utf8"), "=?UTF-8?B?SGVsbG8gV29ybGTDqQ==?=");
        assert_eq!(out("x-amz-meta-word"), "=?UTF-8?B?w6k=?=");
        assert_eq!(out("x-amz-meta-plain"), "AMAZONS3");
        assert_eq!(stored_header_value("content-disposition", "é").unwrap().as_bytes(), "é".as_bytes(), "only metadata is encoded");
    }

    #[test]
    fn a_part_listed_again_counts_with_its_last_etag() {
        let part = |n: u32, e: &str| format!("<Part><PartNumber>{n}</PartNumber><ETag>\"{e}\"</ETag></Part>");
        let body = format!("<CompleteMultipartUpload>{}{}{}</CompleteMultipartUpload>", part(1, "old"), part(1, "new"), part(2, "two"));
        let chosen: Vec<_> = chosen_parts(&body, |_| None).unwrap().into_iter().map(|c| (c.number, c.etag)).collect();
        assert_eq!(chosen, [(1, "new".to_owned()), (2, "two".to_owned())]);
        // Not in a row, it stays out of order for the store to refuse.
        let body = format!("<CompleteMultipartUpload>{}{}{}</CompleteMultipartUpload>", part(1, "a"), part(2, "b"), part(1, "c"));
        assert_eq!(chosen_parts(&body, |_| None).unwrap().len(), 3);
    }

    #[test]
    fn push_esc_swar_matches_reference() {
        let reference = |s: &str| -> String {
            let mut out = String::new();
            for ch in s.chars() {
                match ch {
                    '&' => out.push_str("&amp;"),
                    '<' => out.push_str("&lt;"),
                    '>' => out.push_str("&gt;"),
                    '"' => out.push_str("&quot;"),
                    '\'' => out.push_str("&apos;"),
                    _ => out.push(ch),
                }
            }
            out
        };
        for b in 0u8..=127u8 {
            let ch = b as char;
            for offset in 0..16 {
                let mut s = "a".repeat(offset);
                s.push(ch);
                s.push_str("zzzzzzzzzz");
                let mut got = String::new();
                push_esc(&mut got, &s);
                assert_eq!(got, reference(&s), "byte {b:#x} at offset {offset}");
            }
        }
        for s in ["", "plain", "01234567", "0123456789abcdef", "a&b<c>d\"e'f", "héllo/world/0123456789/key.json"] {
            let mut got = String::new();
            push_esc(&mut got, s);
            assert_eq!(got, reference(s), "sample {s:?}");
        }
    }
}
