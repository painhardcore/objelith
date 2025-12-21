//! S3 REST API: routing, request handlers and XML responses (path-style addressing).

use std::{
    convert::Infallible,
    io::{self, SeekFrom},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::Engine;
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Empty, Full, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Frame, Incoming},
    header,
};
use md5::{Digest, Md5};
use percent_encoding::{percent_decode_str, utf8_percent_encode};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufWriter},
    sync::mpsc,
};

use crate::{
    auth::{self, Credentials, PATH, Payload},
    segment,
    store::{self, Blob, INLINE_MAX, ObjectMeta, Part, Store, VersionEntry, VersionRef, Versioning},
};

pub type Body = UnsyncBoxBody<Bytes, io::Error>;

pub struct State {
    pub store: Store,
    pub creds: Credentials,
}

const XML_DECL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;
const XMLNS: &str = r#" xmlns="http://s3.amazonaws.com/doc/2006-03-01/""#;
const STORED_HEADERS: &[&str] = &["content-type", "content-encoding", "content-disposition", "content-language", "cache-control", "expires"];
const READ_CHUNK: usize = 256 << 10;

#[derive(Debug, Clone)]
pub struct S3Error {
    status: StatusCode,
    code: &'static str,
    message: String,
    headers: Vec<(&'static str, String)>,
}

impl S3Error {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        S3Error { status, code, message: message.into(), headers: Vec::new() }
    }
    pub fn with_header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", message)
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
    pub fn method_not_allowed() -> Self {
        Self::new(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "The specified method is not allowed against this resource.")
    }
    pub fn invalid_argument(message: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidArgument", message)
    }
    fn not_implemented() -> Self {
        Self::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "A header or query you provided implies functionality that is not implemented.")
    }

    fn into_response(self, head: bool, target: &str) -> Response<Body> {
        let message = if self.is_internal() {
            eprintln!("objelith: {} {target}: {}", self.code, self.message);
            "We encountered an internal error. Please try again."
        } else {
            &self.message
        };
        let body = format!("{XML_DECL}<Error><Code>{}</Code><Message>{}</Message><Resource>{}</Resource></Error>", self.code, esc(message), esc(target));
        let mut res = Response::new(if head { empty() } else { full(body) });
        *res.status_mut() = self.status;
        res.headers_mut().insert(header::CONTENT_TYPE, header::HeaderValue::from_static("application/xml"));
        for (name, value) in self.headers {
            if let Ok(v) = header::HeaderValue::from_str(&value) {
                res.headers_mut().insert(name, v);
            }
        }
        res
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
    io::Error,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    postcard::Error,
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

fn civil_from_days(z: i64) -> (i64, i64, i64) {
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

fn iso8601(ms: i64) -> String {
    let (y, m, d) = civil_from_days(ms.div_euclid(86_400_000));
    let t = ms.rem_euclid(86_400_000);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", t / 3_600_000, t / 60_000 % 60, t / 1000 % 60, t % 1000)
}

fn http_date(ms: i64) -> String {
    httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_millis(ms.max(0) as u64))
}

fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

fn tag(out: &mut String, name: &str, value: &str) {
    out.push_str(&format!("<{name}>{}</{name}>", esc(value)));
}

/// Inner text of every `<name>...</name>` element, in document order (no nesting of the same name).
fn xml_tags<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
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

fn xml_unescape(s: &str) -> Result<String, S3Error> {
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

fn full(b: impl Into<Bytes>) -> Body {
    Full::new(b.into()).map_err(|e| match e {}).boxed_unsync()
}

fn empty() -> Body {
    Empty::new().map_err(|e| match e {}).boxed_unsync()
}

fn xml(body: String) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/xml").body(full(body))?)
}

fn status(s: StatusCode) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().status(s).body(empty())?)
}

async fn db<T: Send + 'static>(st: &State, f: impl FnOnce(&Store) -> Result<T, S3Error> + Send + 'static) -> Result<T, S3Error> {
    let store = st.store.clone();
    tokio::task::spawn_blocking(move || f(&store)).await?
}

fn discard(st: &State, blobs: Vec<Blob>) {
    if !blobs.is_empty() {
        let store = st.store.clone();
        tokio::task::spawn_blocking(move || store.remove_blobs(&blobs));
    }
}

fn version_param(q: &Query) -> Result<Option<VersionRef>, S3Error> {
    q.get("versionId")
        .map(|v| VersionRef::parse(v).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified")))
        .transpose()
}

struct Query(Vec<(String, String)>);

impl Query {
    fn parse(raw: &str) -> Self {
        // x-id is a hint some SDKs append (`?x-id=PutObject`); it carries no meaning for the server.
        Query(auth::decode_query(raw).into_iter().filter(|(k, _)| k != "x-id").collect())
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

pub async fn handle(st: Arc<State>, req: Request<Incoming>) -> Result<Response<Body>, Infallible> {
    let head = req.method() == Method::HEAD;
    let target = req.uri().path().to_owned();
    Ok(route(&st, req).await.unwrap_or_else(|e| e.into_response(head, &target)))
}

async fn route(st: &State, req: Request<Incoming>) -> Result<Response<Body>, S3Error> {
    let (parts, body) = req.into_parts();
    let (method, uri, h) = (parts.method, parts.uri, parts.headers);
    let raw_query = uri.query().unwrap_or("");
    let mode = auth::verify(&st.creds, method.as_str(), uri.path(), raw_query, &h, unix_ms() / 1000)?;
    let payload = Payload::new(body.boxed_unsync(), mode, &h)?;
    let q = Query::parse(raw_query);
    let path = percent_decode_str(uri.path())
        .decode_utf8()
        .map_err(|_| S3Error::new(StatusCode::BAD_REQUEST, "InvalidURI", "Couldn't parse the specified URI."))?;
    let path = path.strip_prefix('/').unwrap_or(&path);
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    let (bucket, key) = (bucket.to_owned(), key.to_owned());

    if bucket.is_empty() {
        return match method {
            Method::GET if q.0.is_empty() => list_buckets(st).await,
            _ => Err(S3Error::not_implemented()),
        };
    }
    const LIST_PARAMS: &[&str] = &["list-type", "prefix", "delimiter", "max-keys", "continuation-token", "start-after", "encoding-type", "fetch-owner", "marker"];
    const VERSION_LIST_PARAMS: &[&str] = &["versions", "prefix", "delimiter", "max-keys", "key-marker", "version-id-marker", "encoding-type"];
    if key.is_empty() {
        return match method {
            Method::PUT if q.0.is_empty() => create_bucket(st, bucket).await,
            Method::DELETE if q.0.is_empty() => st.store.write(move |tx| store::delete_bucket(tx, &bucket)).await.and_then(|()| status(StatusCode::NO_CONTENT)),
            Method::HEAD if q.0.is_empty() => db(st, move |s| s.bucket(&bucket)).await.and_then(|_| status(StatusCode::OK)),
            Method::GET if q.has("location") => {
                db(st, move |s| s.bucket(&bucket)).await?;
                xml(format!("{XML_DECL}<LocationConstraint{XMLNS}></LocationConstraint>"))
            }
            Method::GET if q.has("versioning") => get_versioning(st, bucket).await,
            Method::PUT if q.has("versioning") => put_versioning(st, bucket, payload).await,
            Method::GET if q.has("versions") && q.only(VERSION_LIST_PARAMS) => list_object_versions(st, bucket, &q).await,
            Method::GET if q.only(LIST_PARAMS) => list_objects(st, bucket, &q).await,
            Method::POST if q.has("delete") => delete_objects(st, bucket, payload).await,
            _ => Err(S3Error::not_implemented()),
        };
    }
    if key.len() > 1024 {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "KeyTooLongError", "Your key is too long"));
    }
    match method {
        Method::PUT if h.contains_key("x-amz-copy-source") => Err(S3Error::not_implemented()),
        Method::PUT if q.has("uploadId") && q.has("partNumber") => upload_part(st, bucket, key, &q, &h, payload).await,
        Method::PUT if q.0.is_empty() => put_object(st, bucket, key, &h, payload).await,
        Method::GET | Method::HEAD if q.0.iter().all(|(k, _)| k.starts_with("response-") || k == "versionId") => {
            get_object(st, bucket, key, &h, &q, method == Method::HEAD).await
        }
        Method::DELETE if q.has("uploadId") => {
            let id = q.get("uploadId").unwrap_or_default().to_owned();
            let garbage = st.store.write(move |tx| store::abort_upload(tx, &id, &bucket, &key)).await?;
            discard(st, garbage);
            status(StatusCode::NO_CONTENT)
        }
        Method::DELETE if q.only(&["versionId"]) => {
            let version = version_param(&q)?;
            let seq = st.store.next_seq();
            let deleted = st.store.write(move |tx| store::delete(tx, &bucket, &key, version, seq)).await?;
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
        Method::POST if q.has("uploads") => create_upload(st, bucket, key, &h).await,
        Method::POST if q.has("uploadId") => complete_upload(st, bucket, key, &q, payload).await,
        _ => Err(S3Error::not_implemented()),
    }
}

async fn list_buckets(st: &State) -> Result<Response<Body>, S3Error> {
    let buckets = db(st, |s| s.list_buckets()).await?;
    let mut x = format!("{XML_DECL}<ListAllMyBucketsResult{XMLNS}><Owner><ID>objelith</ID><DisplayName>objelith</DisplayName></Owner><Buckets>");
    for (name, created) in buckets {
        x += "<Bucket>";
        tag(&mut x, "Name", &name);
        tag(&mut x, "CreationDate", &iso8601(created));
        x += "</Bucket>";
    }
    x += "</Buckets></ListAllMyBucketsResult>";
    xml(x)
}

fn valid_bucket_name(b: &str) -> bool {
    let bytes = b.as_bytes();
    (3..=63).contains(&b.len())
        && bytes.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'.' || *c == b'-')
        && bytes[0].is_ascii_alphanumeric()
        && bytes[b.len() - 1].is_ascii_alphanumeric()
}

async fn create_bucket(st: &State, bucket: String) -> Result<Response<Body>, S3Error> {
    if !valid_bucket_name(&bucket) {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidBucketName", "The specified bucket is not valid."));
    }
    let location = format!("/{bucket}");
    st.store.write(move |tx| store::create_bucket(tx, &bucket)).await?;
    Ok(Response::builder().header(header::LOCATION, location).body(empty())?)
}

async fn list_objects(st: &State, bucket: String, q: &Query) -> Result<Response<Body>, S3Error> {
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
        (true, Some(t)) => hex::decode(t)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(|| S3Error::invalid_argument("The continuation token provided is incorrect"))?,
        (true, None) => q.get("start-after").unwrap_or("").to_owned(),
        (false, _) => q.get("marker").unwrap_or("").to_owned(),
    };

    let (b, p, d, m) = (bucket.clone(), prefix.clone(), delimiter.clone(), marker.clone());
    let listing = db(st, move |s| s.list(&b, &p, d.as_deref(), &m, max)).await?;

    let enc = |s: &str| if url { utf8_percent_encode(s, PATH).to_string() } else { s.to_owned() };
    let mut x = format!("{XML_DECL}<ListBucketResult{XMLNS}>");
    tag(&mut x, "Name", &bucket);
    tag(&mut x, "Prefix", &enc(&prefix));
    if let Some(d) = &delimiter {
        tag(&mut x, "Delimiter", &enc(d));
    }
    tag(&mut x, "MaxKeys", &max.to_string());
    tag(&mut x, "IsTruncated", if listing.truncated { "true" } else { "false" });
    if url {
        tag(&mut x, "EncodingType", "url");
    }
    let next = listing.last.as_deref().filter(|_| listing.truncated);
    if v2 {
        tag(&mut x, "KeyCount", &(listing.objects.len() + listing.prefixes.len()).to_string());
        if let Some(t) = token {
            tag(&mut x, "ContinuationToken", t);
        }
        if let Some(sa) = q.get("start-after") {
            tag(&mut x, "StartAfter", &enc(sa));
        }
        if let Some(n) = next {
            tag(&mut x, "NextContinuationToken", &hex::encode(n));
        }
    } else {
        tag(&mut x, "Marker", &enc(&marker));
        if let Some(n) = next {
            tag(&mut x, "NextMarker", &enc(n));
        }
    }
    for (key, meta) in &listing.objects {
        x += "<Contents>";
        tag(&mut x, "Key", &enc(key));
        tag(&mut x, "LastModified", &iso8601(meta.mtime));
        tag(&mut x, "ETag", &format!("\"{}\"", meta.etag));
        tag(&mut x, "Size", &meta.size.to_string());
        x += "<StorageClass>STANDARD</StorageClass></Contents>";
    }
    for cp in &listing.prefixes {
        x += "<CommonPrefixes>";
        tag(&mut x, "Prefix", &enc(cp));
        x += "</CommonPrefixes>";
    }
    x += "</ListBucketResult>";
    xml(x)
}

async fn delete_objects(st: &State, bucket: String, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let body = String::from_utf8(payload.read_all(2 << 20).await?).map_err(|_| S3Error::malformed_xml())?;
    let quiet = xml_tags(&body, "Quiet").first().is_some_and(|q| q.trim() == "true");
    let mut targets = Vec::new();
    for o in xml_tags(&body, "Object") {
        let key = xml_unescape(xml_tags(o, "Key").first().ok_or_else(S3Error::malformed_xml)?)?;
        let version = match xml_tags(o, "VersionId").first() {
            Some(v) => Some(VersionRef::parse(v.trim()).ok_or_else(|| S3Error::invalid_argument("Invalid version id specified"))?),
            None => None,
        };
        targets.push((key, version, st.store.next_seq()));
    }
    if targets.is_empty() || targets.len() > 1000 {
        return Err(S3Error::malformed_xml());
    }
    let results = st
        .store
        .write(move |tx| targets.into_iter().map(|(key, version, seq)| Ok((store::delete(tx, &bucket, &key, version, seq)?, key, version))).collect::<Result<Vec<_>, S3Error>>())
        .await?;
    let mut x = format!("{XML_DECL}<DeleteResult{XMLNS}>");
    for (deleted, key, requested) in results {
        if !quiet {
            x += "<Deleted>";
            tag(&mut x, "Key", &key);
            if let (Some(_), Some(v)) = (requested, &deleted.version_id) {
                tag(&mut x, "VersionId", v);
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
    let status = match meta.versioning {
        Versioning::Unversioned => "",
        Versioning::Enabled => "<Status>Enabled</Status>",
        Versioning::Suspended => "<Status>Suspended</Status>",
    };
    xml(format!("{XML_DECL}<VersioningConfiguration{XMLNS}>{status}</VersioningConfiguration>"))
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
    st.store.write(move |tx| store::set_versioning(tx, &bucket, versioning)).await?;
    status(StatusCode::OK)
}

async fn list_object_versions(st: &State, bucket: String, q: &Query) -> Result<Response<Body>, S3Error> {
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

    let enc = |s: &str| if url { utf8_percent_encode(s, PATH).to_string() } else { s.to_owned() };
    let mut x = format!("{XML_DECL}<ListVersionsResult{XMLNS}>");
    tag(&mut x, "Name", &bucket);
    tag(&mut x, "Prefix", &enc(&prefix));
    tag(&mut x, "KeyMarker", &enc(&key_marker));
    tag(&mut x, "VersionIdMarker", q.get("version-id-marker").unwrap_or(""));
    tag(&mut x, "MaxKeys", &max.to_string());
    if let Some(d) = &delimiter {
        tag(&mut x, "Delimiter", &enc(d));
    }
    if url {
        tag(&mut x, "EncodingType", "url");
    }
    tag(&mut x, "IsTruncated", if listing.truncated { "true" } else { "false" });
    if listing.truncated {
        match listing.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) => {
                tag(&mut x, "NextKeyMarker", &enc(key));
                tag(&mut x, "NextVersionIdMarker", &meta.version_id());
            }
            Some(VersionEntry::Prefix(p)) => tag(&mut x, "NextKeyMarker", &enc(p)),
            None => {}
        }
    }
    const OWNER: &str = "<Owner><ID>objelith</ID><DisplayName>objelith</DisplayName></Owner>";
    for entry in &listing.entries {
        match entry {
            VersionEntry::Version { key, meta, latest } => {
                let element = if meta.delete_marker { "DeleteMarker" } else { "Version" };
                x += &format!("<{element}>");
                tag(&mut x, "Key", &enc(key));
                tag(&mut x, "VersionId", &meta.version_id());
                tag(&mut x, "IsLatest", if *latest { "true" } else { "false" });
                tag(&mut x, "LastModified", &iso8601(meta.mtime));
                if !meta.delete_marker {
                    tag(&mut x, "ETag", &format!("\"{}\"", meta.etag));
                    tag(&mut x, "Size", &meta.size.to_string());
                    x += "<StorageClass>STANDARD</StorageClass>";
                }
                x += OWNER;
                x += &format!("</{element}>");
            }
            VersionEntry::Prefix(p) => {
                x += "<CommonPrefixes>";
                tag(&mut x, "Prefix", &enc(p));
                x += "</CommonPrefixes>";
            }
        }
    }
    x += "</ListVersionsResult>";
    xml(x)
}

fn stored_headers(h: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in h {
        let name = name.as_str();
        if !STORED_HEADERS.contains(&name) && !name.starts_with("x-amz-meta-") {
            continue;
        }
        let Ok(mut value) = String::from_utf8(value.as_bytes().to_vec()) else { continue };
        if name == "content-encoding" {
            // aws-chunked is transport framing, not a property of the object.
            value = value.split(',').map(str::trim).filter(|e| *e != "aws-chunked").collect::<Vec<_>>().join(",");
            if value.is_empty() {
                continue;
            }
        }
        out.push((name.to_owned(), value));
    }
    out
}

fn content_md5(h: &HeaderMap) -> Result<Option<[u8; 16]>, S3Error> {
    let Some(v) = h.get("content-md5") else { return Ok(None) };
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

enum Received {
    Small(Vec<u8>),
    Blob(Blob),
}

/// Reads the body, keeping it in memory if it fits in `inline_max` bytes and otherwise streaming
/// it into a new durable blob. Returns the data and its MD5.
async fn receive(store: &Store, payload: &mut Payload, inline_max: usize, want_md5: Option<[u8; 16]>) -> Result<(Received, [u8; 16]), S3Error> {
    let mut md5 = Md5::new();
    let mut buf = Vec::new();
    while let Some(chunk) = payload.next().await? {
        md5.update(&chunk);
        buf.extend_from_slice(&chunk);
        if buf.len() > inline_max {
            let (blob, digest) = spill(store, md5, buf, payload, want_md5).await?;
            return Ok((Received::Blob(blob), digest));
        }
    }
    let digest = md5.finalize().into();
    check_md5(want_md5, digest)?;
    Ok((Received::Small(buf), digest))
}

/// Writes `head` and the rest of the body to a new blob file and fsyncs it. Removes the file on failure.
async fn spill(store: &Store, mut md5: Md5, head: Vec<u8>, payload: &mut Payload, want_md5: Option<[u8; 16]>) -> Result<(Blob, [u8; 16]), S3Error> {
    let id = uuid::Uuid::new_v4().as_u128();
    let path = store.blob_path(id);
    let res: Result<_, S3Error> = async {
        let file = tokio::fs::OpenOptions::new().write(true).create_new(true).open(&path).await?;
        // Tokio::fs hops to a blocking thread per write; io_uring/O_DIRECT if profiling says so.
        let mut w = BufWriter::with_capacity(1 << 20, file);
        w.write_all(&head).await?;
        let mut len = head.len() as u64;
        while let Some(chunk) = payload.next().await? {
            md5.update(&chunk);
            w.write_all(&chunk).await?;
            len += chunk.len() as u64;
        }
        w.flush().await?;
        let digest: [u8; 16] = md5.finalize().into();
        check_md5(want_md5, digest)?;
        let file = w.into_inner().into_std().await;
        let dir = path.parent().expect("blob paths have a parent").to_owned();
        tokio::task::spawn_blocking(move || {
            file.sync_data()?;
            std::fs::File::open(dir)?.sync_all()
        })
        .await??;
        Ok((Blob { id, len }, digest))
    }
    .await;
    if res.is_err() {
        store.remove_blobs(&[Blob { id, len: 0 }]);
    }
    res
}

async fn put_object(st: &State, bucket: String, key: String, h: &HeaderMap, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let b = bucket.clone();
    db(st, move |s| s.bucket(&b)).await?; // fail before receiving the body
    let (data, md5) = receive(&st.store, &mut payload, INLINE_MAX, content_md5(h)?).await?;
    let etag = hex::encode(md5);
    let seq = st.store.next_seq();
    let mut meta = ObjectMeta { etag: etag.clone(), ..ObjectMeta::new(seq, stored_headers(h)) };
    let (old, version_id) = match data {
        Received::Small(body) => {
            meta.size = body.len() as u64;
            let record = segment::encode(&bucket, &key, seq, &body);
            st.store.write_record(record, move |tx, loc| store::put(tx, &bucket, &key, ObjectMeta { data: store::Data::Segment(loc), ..meta })).await?
        }
        Received::Blob(blob) => {
            (meta.size, meta.data) = (blob.len, store::Data::Blobs(vec![blob]));
            st.store.write(move |tx| store::put(tx, &bucket, &key, meta)).await.inspect_err(|_| discard(st, vec![blob]))?
        }
    };
    discard(st, old);
    let mut res = Response::builder().header(header::ETAG, format!("\"{etag}\""));
    if let Some(v) = version_id {
        res = res.header("x-amz-version-id", v);
    }
    Ok(res.body(empty())?)
}

/// Parses a single `bytes=` range into a half-open interval. Unsupported syntax yields `None`
/// (serve the whole object), as S3 does.
fn parse_range(v: &str, size: u64) -> Result<Option<(u64, u64)>, S3Error> {
    let unsatisfiable = || S3Error::new(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange", "The requested range is not satisfiable");
    let Some((a, b)) = v.strip_prefix("bytes=").filter(|s| !s.contains(',')).and_then(|s| s.split_once('-')) else {
        return Ok(None);
    };
    let (a, b) = (a.trim(), b.trim());
    let range = match (a.parse::<u64>(), b.parse::<u64>()) {
        _ if a.is_empty() && b.is_empty() => return Ok(None),
        (Err(_), Ok(n)) if a.is_empty() => (size.saturating_sub(n), size),
        (Ok(s), Err(_)) if b.is_empty() => (s, size),
        (Ok(s), Ok(e)) if s <= e => (s, (e + 1).min(size)),
        _ => return Ok(None),
    };
    if range.0 >= size || range.0 == range.1 {
        return Err(unsatisfiable());
    }
    Ok(Some(range))
}

async fn get_object(st: &State, bucket: String, key: String, h: &HeaderMap, q: &Query, head: bool) -> Result<Response<Body>, S3Error> {
    let version = version_param(q)?;
    let (meta, small, versioned) = db(st, move |s| s.get(&bucket, &key, version, !head)).await?;
    let range = match h.get(header::RANGE).map(|v| v.to_str()) {
        Some(Ok(v)) => parse_range(v, meta.size)?,
        _ => None,
    };
    let (start, end) = range.unwrap_or((0, meta.size));
    let mut res = Response::builder()
        .status(if range.is_some() { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK })
        .header(header::ETAG, format!("\"{}\"", meta.etag))
        .header(header::LAST_MODIFIED, http_date(meta.mtime))
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, end - start);
    if range.is_some() {
        res = res.header(header::CONTENT_RANGE, format!("bytes {start}-{}/{}", end - 1, meta.size));
    }
    if !meta.headers.iter().any(|(k, _)| k == "content-type") {
        res = res.header(header::CONTENT_TYPE, "binary/octet-stream");
    }
    for (k, v) in &meta.headers {
        res = res.header(k, v);
    }
    if versioned {
        res = res.header("x-amz-version-id", meta.version_id());
    }
    for (k, v) in q.0.iter().filter(|(k, _)| k.starts_with("response-")) {
        res = res.header(&k["response-".len()..], v);
    }
    let body = match small {
        _ if head => empty(),
        Some(data) => full(Bytes::from(data).slice(start as usize..end as usize)),
        None => stream_blobs(st.store.clone(), meta.blobs().to_vec(), start, end),
    };
    Ok(res.body(body)?)
}

struct ChannelBody(mpsc::Receiver<io::Result<Bytes>>);

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        self.0.poll_recv(cx).map(|o| o.map(|r| r.map(Frame::data)))
    }
}

/// Streams bytes [start, end) of the object made of `blobs`.
fn stream_blobs(store: Store, blobs: Vec<Blob>, start: u64, end: u64) -> Body {
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        if let Err(e) = send_blobs(&store, &blobs, start, end, &tx).await {
            eprintln!("objelith: read failed: {e}");
            // Aborts the response so the client sees a truncated body rather than wrong data.
            let _ = tx.send(Err(e)).await;
        }
    });
    BodyExt::boxed_unsync(ChannelBody(rx))
}

async fn send_blobs(store: &Store, blobs: &[Blob], start: u64, end: u64, tx: &mpsc::Sender<io::Result<Bytes>>) -> io::Result<()> {
    let mut offset = 0;
    for b in blobs {
        let (bs, be) = (offset, offset + b.len);
        offset = be;
        if be <= start || bs >= end {
            continue;
        }
        // An overwrite racing this read can unlink the blob first; defer unlinks if it shows up.
        let mut f = tokio::fs::File::open(store.blob_path(b.id)).await?;
        let from = start.max(bs) - bs;
        f.seek(SeekFrom::Start(from)).await?;
        let mut left = end.min(be) - bs - from;
        while left > 0 {
            let mut buf = BytesMut::with_capacity(READ_CHUNK.min(left as usize));
            let n = f.read_buf(&mut buf).await?;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, format!("blob {:032x} is shorter than recorded", b.id)));
            }
            left -= n as u64;
            if tx.send(Ok(buf.freeze())).await.is_err() {
                return Ok(()); // client went away
            }
        }
    }
    Ok(())
}

async fn create_upload(st: &State, bucket: String, key: String, h: &HeaderMap) -> Result<Response<Body>, S3Error> {
    let headers = stored_headers(h);
    let (b, k) = (bucket.clone(), key.clone());
    let id = st.store.write(move |tx| store::create_upload(tx, &b, &k, headers)).await?;
    let mut x = format!("{XML_DECL}<InitiateMultipartUploadResult{XMLNS}>");
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "Key", &key);
    tag(&mut x, "UploadId", &id);
    x += "</InitiateMultipartUploadResult>";
    xml(x)
}

async fn upload_part(st: &State, bucket: String, key: String, q: &Query, h: &HeaderMap, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let n: u32 = q
        .get("partNumber")
        .and_then(|n| n.parse().ok())
        .filter(|n| (1..=10_000).contains(n))
        .ok_or_else(|| S3Error::invalid_argument("Part number must be an integer between 1 and 10000, inclusive"))?;
    let (i, b, k) = (id.clone(), bucket.clone(), key.clone());
    db(st, move |s| s.check_upload(&i, &b, &k)).await?; // fail before receiving the body
    let (blob, md5) = spill(&st.store, Md5::new(), Vec::new(), &mut payload, content_md5(h)?).await?;
    let part = Part { blob, md5 };
    match st.store.write(move |tx| store::put_part(tx, &id, &bucket, &key, n, &part)).await {
        Ok(old) => discard(st, old),
        Err(e) => {
            discard(st, vec![blob]);
            return Err(e);
        }
    }
    Ok(Response::builder().header(header::ETAG, format!("\"{}\"", hex::encode(md5))).body(empty())?)
}

async fn complete_upload(st: &State, bucket: String, key: String, q: &Query, mut payload: Payload) -> Result<Response<Body>, S3Error> {
    let id = q.get("uploadId").unwrap_or_default().to_owned();
    let body = String::from_utf8(payload.read_all(4 << 20).await?).map_err(|_| S3Error::malformed_xml())?;
    let mut chosen = Vec::new();
    for p in xml_tags(&body, "Part") {
        let n = xml_tags(p, "PartNumber").first().and_then(|n| n.trim().parse().ok());
        let etag = xml_tags(p, "ETag").first().map(|e| xml_unescape(e)).transpose()?;
        let (Some(n), Some(etag)) = (n, etag) else { return Err(S3Error::malformed_xml()) };
        chosen.push((n, etag.trim().trim_matches('"').to_owned()));
    }
    let (b, k, seq) = (bucket.clone(), key.clone(), st.store.next_seq());
    let (etag, garbage, version_id) = st.store.write(move |tx| store::complete_upload(tx, &id, &b, &k, &chosen, seq)).await?;
    discard(st, garbage);
    let mut x = format!("{XML_DECL}<CompleteMultipartUploadResult{XMLNS}>");
    tag(&mut x, "Location", &format!("/{bucket}/{key}"));
    tag(&mut x, "Bucket", &bucket);
    tag(&mut x, "Key", &key);
    tag(&mut x, "ETag", &format!("\"{etag}\""));
    x += "</CompleteMultipartUploadResult>";
    let mut res = Response::builder().header(header::CONTENT_TYPE, "application/xml");
    if let Some(v) = version_id {
        res = res.header("x-amz-version-id", v);
    }
    Ok(res.body(full(x))?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2013, 5, 24), 15849);
        for d in [-1000, 0, 15849, 20000, 60000] {
            let (y, m, dd) = civil_from_days(d);
            assert_eq!(days_from_civil(y, m, dd), d);
        }
        assert_eq!(iso8601(1_369_353_600_123), "2013-05-24T00:00:00.123Z");
    }

    #[test]
    fn ranges() {
        assert_eq!(parse_range("bytes=0-9", 100).unwrap(), Some((0, 10)));
        assert_eq!(parse_range("bytes=90-", 100).unwrap(), Some((90, 100)));
        assert_eq!(parse_range("bytes=-10", 100).unwrap(), Some((90, 100)));
        assert_eq!(parse_range("bytes=50-500", 100).unwrap(), Some((50, 100)));
        assert_eq!(parse_range("bytes=0-1,5-6", 100).unwrap(), None);
        assert!(parse_range("bytes=100-", 100).is_err());
        assert!(parse_range("bytes=-5", 0).is_err());
    }

    #[test]
    fn xml_parsing() {
        let body = "<Delete><Object><Key>a&amp;b&#x41;</Key></Object><Object><Key>c</Key></Object></Delete>";
        let keys: Vec<_> = xml_tags(body, "Object").iter().map(|o| xml_unescape(xml_tags(o, "Key")[0]).unwrap()).collect();
        assert_eq!(keys, ["a&bA", "c"]);
    }
}
