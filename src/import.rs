//! `objelith import`: copies buckets from another S3 server (MinIO, Silo, objelith) into a
//! running objelith over the S3 API. Every object version is copied in order, delete markers
//! included, with its metadata, tags, retention, legal hold and encryption mode; objects
//! uploaded in parts are copied part by part, so their ETags stay the same. Bucket
//! configuration follows the objects, so that policies, default encryption or default retention
//! do not apply to the copies.

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming, client::conn::http1::SendRequest, header};
use hyper_util::rt::TokioIo;
use crate::md5::Md5;
use percent_encoding::{percent_decode_str, utf8_percent_encode};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::{
    auth::{self, Credentials, PATH, STRICT},
    s3::{iso8601, parse_iso8601_ms, unix_ms, xml_tags, xml_unescape},
    tls,
};

type Res<T> = Result<T, Box<dyn Error + Send + Sync>>;
pub(crate) use crate::s3::{Body, empty, full};

pub(crate) struct Server {
    /// `host:port`, also the Host header.
    host: String,
    tls: bool,
    creds: Credentials,
    region: String,
}

impl Server {
    pub(crate) fn host(&self) -> &str {
        &self.host
    }
}

impl Server {
    pub(crate) fn new(url: &str, creds: Credentials, region: &str) -> Res<Server> {
        let (tls, host) = match (url.strip_prefix("https://"), url.strip_prefix("http://")) {
            (Some(h), _) => (true, h),
            (_, Some(h)) => (false, h),
            _ => return Err("endpoints must be http:// or https:// URLs".into()),
        };
        let host = host.trim_end_matches('/');
        let host = if host.rsplit(']').next().is_some_and(|port| port.contains(':')) { host.to_owned() } else { format!("{host}:{}", if tls { 443 } else { 80 }) };
        Ok(Server { host, tls, creds, region: region.to_owned() })
    }

    /// A SigV4-signed request for `/bucket/key?query`, with an unsigned payload.
    pub(crate) fn request<B>(&self, method: Method, bucket: &str, key: &str, query: &[(&str, String)], mut headers: HeaderMap, body: B) -> Res<Request<B>> {
        let path = match (bucket, key) {
            ("", _) => "/".to_owned(),
            (b, "") => format!("/{b}"),
            (b, k) => format!("/{b}/{}", utf8_percent_encode(k, PATH)),
        };
        let mut q: Vec<String> = query.iter().map(|(k, v)| format!("{}={}", utf8_percent_encode(k, STRICT), utf8_percent_encode(v, STRICT))).collect();
        q.sort();
        let q = q.join("&");
        // YYYYMMDDTHHMMSSZ
        let date: String = iso8601(unix_ms()).chars().filter(|c| c.is_ascii_alphanumeric()).collect();
        let amz_date = format!("{}Z", &date[..15]);
        headers.insert(header::HOST, self.host.parse()?);
        headers.insert("x-amz-date", amz_date.parse()?);
        headers.insert("x-amz-content-sha256", header::HeaderValue::from_static("UNSIGNED-PAYLOAD"));
        let mut names: Vec<&str> = headers.keys().map(|n| n.as_str()).collect();
        names.sort();
        let signed = names.join(";");
        let mut canonical = format!("{method}\n{path}\n{q}\n");
        for n in &names {
            let v = headers.get(*n).map(|v| String::from_utf8_lossy(v.as_bytes()).split_whitespace().collect::<Vec<_>>().join(" ")).unwrap_or_default();
            canonical += &format!("{n}:{v}\n");
        }
        canonical += &format!("\n{signed}\nUNSIGNED-PAYLOAD");
        let scope = format!("{}/{}/s3/aws4_request", &amz_date[..8], self.region);
        let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", crate::hex::encode(Sha256::digest(canonical)));
        let sig = crate::hex::encode(auth::hmac(&auth::signing_key(&self.creds.secret_key, &amz_date[..8], &self.region), sts.as_bytes()));
        let authz = format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={sig}", self.creds.access_key);
        headers.insert(header::AUTHORIZATION, authz.parse()?);
        let uri = if q.is_empty() { path } else { format!("{path}?{q}") };
        let mut req = Request::builder().method(method).uri(uri).body(body)?;
        *req.headers_mut() = headers;
        Ok(req)
    }
}

/// One HTTP/1 connection to a server, reopened when it closes.
pub(crate) struct Conn {
    server: Arc<Server>,
    sender: Option<SendRequest<Body>>,
}

#[derive(Debug)]
struct Failed {
    status: StatusCode,
    code: String,
    message: String,
    what: String,
}

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: {} {}: {}", self.what, self.status, self.code, self.message)
    }
}

impl Error for Failed {}

impl Conn {
    pub(crate) fn new(server: &Arc<Server>) -> Conn {
        Conn { server: server.clone(), sender: None }
    }

    /// Sends a request; a response other than 2xx becomes a [`Failed`] error.
    pub(crate) async fn send(&mut self, method: Method, bucket: &str, key: &str, query: &[(&str, String)], headers: HeaderMap, body: Body) -> Res<Response<Incoming>> {
        let what = format!("{method} /{bucket}/{key}{}", query.iter().map(|(k, v)| format!(" {k}={v}")).collect::<String>());
        let req = self.server.request(method, bucket, key, query, headers, body)?;
        if let Some(s) = &mut self.sender
            && s.ready().await.is_err()
        {
            self.sender = None;
        }
        if self.sender.is_none() {
            let (name, port) = self.server.host.rsplit_once(':').expect("host:port, made in Server::new");
            let stream = tls::connect(name, port.parse()?, self.server.tls).await?;
            // A server that stops answering, mid-request or mid-body, fails the request after a
            // minute instead of holding up the import, replication or tier move waiting on it.
            let stream = crate::cluster::Stall::new(stream, std::time::Duration::from_secs(60));
            let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
            // A broken connection also fails the request in flight, which reports it.
            tokio::spawn(async move { drop(conn.await) });
            self.sender = Some(sender);
        }
        let res = self.sender.as_mut().expect("connected above").send_request(req).await?;
        if res.status().is_success() {
            return Ok(res);
        }
        let status = res.status();
        let body = String::from_utf8_lossy(&res.into_body().collect().await?.to_bytes()).into_owned();
        let tag = |name| xml_tags(&body, name).first().map_or_else(String::new, |c| c.to_string());
        // A body that is not an S3 error, such as /_health's reasons, is the message itself.
        let message = if body.trim_start().starts_with('<') { tag("Message") } else { body.trim().to_owned() };
        Err(Box::new(Failed { status, code: tag("Code"), message, what }))
    }

    async fn text(&mut self, method: Method, bucket: &str, key: &str, query: &[(&str, String)]) -> Res<String> {
        self.text_with(method, bucket, key, query, HeaderMap::new()).await
    }

    async fn text_with(&mut self, method: Method, bucket: &str, key: &str, query: &[(&str, String)], headers: HeaderMap) -> Res<String> {
        let res = self.send(method, bucket, key, query, headers, empty()).await?;
        Ok(String::from_utf8(res.into_body().collect().await?.to_bytes().to_vec())?)
    }
}

/// The MD5 of what was sent of a body: of all of it only once the server answered.
pub(crate) struct SentMd5(Arc<std::sync::Mutex<Md5>>);

pub(crate) fn summed(body: Body) -> (Body, SentMd5) {
    let sum = Arc::new(std::sync::Mutex::new(Md5::new()));
    let s = sum.clone();
    let body = body.map_frame(move |f| {
        if let Some(d) = f.data_ref() {
            s.lock().expect("md5 lock poisoned").update(d);
        }
        f
    });
    (Body::boxed(body.boxed_unsync()), SentMd5(sum))
}

impl SentMd5 {
    /// Checks the ETag a server answered against the MD5 of the body sent, where the ETag is one:
    /// not for a body the server encrypts with a KMS key, nor for one it stores in parts.
    pub(crate) fn check(self, answer: &HeaderMap) -> Res<()> {
        let get = |name: &str| answer.get(name).and_then(|v| v.to_str().ok()).unwrap_or_default();
        let etag = get("etag").trim_matches('"').to_ascii_lowercase();
        let sent = crate::hex::encode(self.0.lock().expect("md5 lock poisoned").clone().finalize());
        let is_md5 = etag.len() == 32 && etag.bytes().all(|b| b.is_ascii_hexdigit()) && !get("x-amz-server-side-encryption").starts_with("aws:kms");
        if is_md5 && etag != sent { Err(format!("the server stored MD5 {etag}, not the {sent} sent").into()) } else { Ok(()) }
    }
}

pub(crate) async fn body_text(res: Response<Incoming>) -> Res<String> {
    Ok(String::from_utf8(res.into_body().collect().await?.to_bytes().to_vec())?)
}

pub(crate) fn status_of(e: &(dyn Error + Send + Sync + 'static)) -> Option<StatusCode> {
    e.downcast_ref::<Failed>().map(|f| f.status)
}

fn field(xml: &str, name: &str) -> Res<Option<String>> {
    Ok(xml_tags(xml, name).first().map(|v| xml_unescape(v)).transpose().map_err(|e| e.message)?)
}

/// A key's value in a listing requested with `encoding-type=url`. Some servers (MinIO, Silo)
/// write a space as `+` and a plus as `%2B`.
fn url_field(xml: &str, name: &str) -> Res<Option<String>> {
    Ok(field(xml, name)?.map(|v| percent_decode_str(&v.replace('+', " ")).decode_utf8_lossy().into_owned()))
}

struct Entry {
    key: String,
    /// `None` when the bucket is listed without versions.
    version: Option<String>,
    etag: String,
    delete_marker: bool,
}

/// The `<Version>` and `<DeleteMarker>` entries of a listing, in document order: newest first
/// for each key.
fn entries(xml: &str, versioned: bool) -> Res<Vec<Entry>> {
    let mut out = Vec::new();
    let mut rest = xml;
    let tags: &[(&str, bool)] = if versioned { &[("Version", false), ("DeleteMarker", true)] } else { &[("Contents", false)] };
    while let Some((i, name, marker)) = tags.iter().filter_map(|(t, m)| rest.find(&format!("<{t}>")).map(|i| (i, *t, *m))).min_by_key(|(i, _, _)| *i) {
        let close = format!("</{name}>");
        let end = i + rest[i..].find(&close).ok_or("truncated listing")?;
        let item = &rest[i..end];
        out.push(Entry {
            key: url_field(item, "Key")?.ok_or("listing entry without a key")?,
            version: if versioned { field(item, "VersionId")? } else { None },
            etag: field(item, "ETag")?.unwrap_or_default().trim_matches('"').to_owned(),
            delete_marker: marker,
        });
        rest = &rest[end..];
    }
    Ok(out)
}

/// Headers of a GET response that a PUT of the same object must repeat.
fn object_headers(src: &HeaderMap) -> HeaderMap {
    const KEEP: &[&str] = &[
        "content-type",
        "cache-control",
        "content-disposition",
        "content-encoding",
        "content-language",
        "expires",
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-object-lock-mode",
        "x-amz-object-lock-retain-until-date",
        "x-amz-object-lock-legal-hold",
    ];
    let mut h = HeaderMap::new();
    for (name, value) in src {
        if KEEP.contains(&name.as_str()) || name.as_str().starts_with("x-amz-meta-") {
            h.append(name.clone(), value.clone());
        }
    }
    // Some servers name a hold that is off, which objelith does not.
    if h.get("x-amz-object-lock-legal-hold").is_some_and(|v| v != "ON") {
        h.remove("x-amz-object-lock-legal-hold");
    }
    // An expired retention date cannot be set again; the copy is unlocked, as the original now is.
    let expired = h.get("x-amz-object-lock-retain-until-date").and_then(|v| v.to_str().ok()).and_then(parse_iso8601_ms).is_some_and(|t| t <= unix_ms());
    if expired {
        h.remove("x-amz-object-lock-mode");
        h.remove("x-amz-object-lock-retain-until-date");
    }
    h
}

#[derive(Default)]
struct Stats {
    objects: AtomicU64,
    bytes: AtomicU64,
    skipped: AtomicU64,
    failed: AtomicU64,
}

/// What a worker copies: the versions of one key, newest first.
type Job = (String, Vec<Entry>);

struct Worker {
    src: Conn,
    dst: Conn,
}

impl Worker {
    async fn copy_key(&mut self, bucket: &str, mut versions: Vec<Entry>, stats: &Stats) {
        // A versioned key resumes after the history the target already has, so a rerun does
        // not copy its versions again.
        if versions.first().is_some_and(|e| e.version.is_some()) {
            match self.copied(bucket, &versions).await {
                Ok(n) => {
                    stats.skipped.fetch_add(n as u64, Relaxed);
                    versions.truncate(versions.len() - n);
                }
                Err(err) => {
                    stats.failed.fetch_add(versions.len() as u64, Relaxed);
                    return eprintln!("objelith import: {bucket}/{}: {err}", versions[0].key);
                }
            }
        }
        self.copy_oldest_first_until_failure(bucket, versions, stats).await;
    }

    async fn copy_oldest_first_until_failure(&mut self, bucket: &str, versions: Vec<Entry>, stats: &Stats) {
        let total = versions.len();
        for (i, e) in versions.into_iter().rev().enumerate() {
            let result = if e.delete_marker {
                self.dst.send(Method::DELETE, bucket, &e.key, &[], HeaderMap::new(), empty()).await.map(drop)
            } else {
                self.copy_version(bucket, &e, stats).await
            };
            if let Err(err) = result {
                let left = total - i;
                stats.failed.fetch_add(left as u64, Relaxed);
                return eprintln!("objelith import: {bucket}/{} (version {}): {err}; {} newer versions not copied, to keep the history in order", e.key, e.version.as_deref().unwrap_or("-"), left - 1);
            }
        }
    }

    /// How many of a versioned key's oldest versions (`versions` is newest first) the target
    /// already has, in the same order: delete markers, and versions with the same ETag.
    async fn copied(&mut self, bucket: &str, versions: &[Entry]) -> Res<usize> {
        let key = &versions[0].key;
        let mut have = Vec::new();
        let mut markers = Vec::new();
        loop {
            let mut q = vec![("versions", String::new()), ("prefix", key.clone()), ("encoding-type", "url".to_owned())];
            q.extend(markers);
            let page = self.dst.text(Method::GET, bucket, "", &q).await?;
            let listed = entries(&page, true)?;
            let listed_beyond_key = listed.last().is_some_and(|e| e.key != *key);
            have.extend(listed.into_iter().filter(|e| e.key == *key));
            match next_markers(&page, true)? {
                Some(m) if !listed_beyond_key => markers = m,
                _ => break,
            }
        }
        let same = |a: &Entry, b: &Entry| a.delete_marker == b.delete_marker && (a.delete_marker || a.etag == b.etag);
        let n = versions.iter().rev().zip(have.iter().rev()).take_while(|(a, b)| same(a, b)).count();
        if n < have.len() {
            return Err(format!("the target's {} versions differ from the source's oldest after the first {n}; not copied, as that would reorder its history", have.len()).into());
        }
        for (a, b) in versions.iter().rev().zip(have.iter().rev()).filter(|(a, _)| !a.delete_marker) {
            let (Some(va), Some(vb)) = (&a.version, &b.version) else { continue };
            if !self.same_object(bucket, key, &a.etag, Some(va), Some(vb)).await? {
                return Err(format!("version {va} differs from the target's copy {vb} in metadata or tags; not copied again, as that would reorder its history").into());
            }
        }
        Ok(n)
    }

    /// Whether the target's `key` is the source's: the same ETag, stored headers and tags. Only
    /// an object whose ETag matches costs requests to the source.
    async fn same_object(&mut self, bucket: &str, key: &str, etag: &str, src_version: Option<&str>, dst_version: Option<&str>) -> Res<bool> {
        let version = |v: Option<&str>| -> Vec<(&str, String)> { v.map(|v| ("versionId", v.to_owned())).into_iter().collect() };
        let (src_q, dst_q) = (version(src_version), version(dst_version));
        let dst = match self.dst.send(Method::HEAD, bucket, key, &dst_q, HeaderMap::new(), empty()).await {
            Ok(r) => r,
            Err(err) if status_of(err.as_ref()) == Some(StatusCode::NOT_FOUND) => return Ok(false),
            Err(err) => return Err(err),
        };
        if dst.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).map(|v| v.trim_matches('"')) != Some(etag) {
            return Ok(false);
        }
        let src = self.src.send(Method::HEAD, bucket, key, &src_q, HeaderMap::new(), empty()).await?;
        let kept = |h: &HeaderMap| {
            let tags = h.get("x-amz-tagging-count").and_then(|v| v.to_str().ok()).unwrap_or("0").to_owned();
            let mut kept: Vec<(String, Vec<u8>)> = object_headers(h).iter().map(|(k, v)| (k.to_string(), v.as_bytes().to_vec())).collect();
            kept.sort();
            (kept, tags)
        };
        let (a, b) = (kept(src.headers()), kept(dst.headers()));
        if a != b {
            return Ok(false);
        }
        if a.1 == "0" {
            return Ok(true);
        }
        // Tagged: the same number of tags may still be other tags.
        let tagging = |mut q: Vec<(&'static str, String)>| {
            q.push(("tagging", String::new()));
            q
        };
        let (src_tags, dst_tags) = (self.src.text(Method::GET, bucket, key, &tagging(src_q)).await?, self.dst.text(Method::GET, bucket, key, &tagging(dst_q)).await?);
        let set = |xml: &str| -> Res<Vec<(Option<String>, Option<String>)>> {
            let mut v = xml_tags(xml, "Tag").into_iter().map(|t| Ok((field(t, "Key")?, field(t, "Value")?))).collect::<Res<Vec<_>>>()?;
            v.sort();
            Ok(v)
        };
        Ok(set(&src_tags)? == set(&dst_tags)?)
    }

    async fn copy_version(&mut self, bucket: &str, e: &Entry, stats: &Stats) -> Res<()> {
        let key = e.key.as_str();
        // Unversioned buckets resume: an object the same in ETag, metadata and tags was copied before.
        if e.version.is_none() && self.same_object(bucket, key, &e.etag, None, None).await? {
            stats.skipped.fetch_add(1, Relaxed);
            return Ok(());
        }
        let mut query: Vec<(&str, String)> = e.version.iter().map(|v| ("versionId", v.clone())).collect();
        // A multipart object, even of one part, is copied in its parts, which keeps its ETag.
        let parts = e.etag.rsplit_once('-').and_then(|(_, n)| n.parse::<u32>().ok()).filter(|&n| n >= 1);
        let mut part_query = query.clone();
        if parts.is_some() {
            part_query.push(("partNumber", "1".into()));
        }
        let first = self.src.send(Method::GET, bucket, key, &part_query, HeaderMap::new(), empty()).await?;
        let mut headers = object_headers(first.headers());
        if first.headers().get("x-amz-tagging-count").and_then(|v| v.to_str().ok()).is_some_and(|n| n != "0") {
            query.push(("tagging", String::new()));
            // On a connection of its own: this one is busy until the object's body is read.
            let xml = Conn::new(&self.src.server).text(Method::GET, bucket, key, &query).await?;
            query.pop();
            let enc = |s: &str| utf8_percent_encode(s, STRICT).to_string();
            let mut tags = Vec::new();
            for t in xml_tags(&xml, "Tag") {
                tags.push(format!("{}={}", enc(&field(t, "Key")?.unwrap_or_default()), enc(&field(t, "Value")?.unwrap_or_default())));
            }
            headers.insert("x-amz-tagging", tags.join("&").parse()?);
        }
        // A server that ignores partNumber sends the whole object, which is copied in one PUT.
        let count = first.headers().get("x-amz-mp-parts-count").and_then(|v| v.to_str().ok()?.parse::<u32>().ok());
        // An empty part comes whole, as it has no range.
        let is_part = first.status() == StatusCode::PARTIAL_CONTENT || first.headers().get(header::CONTENT_LENGTH).is_some_and(|l| l == "0");
        let size = match (is_part, count) {
            (true, Some(n)) if n >= 1 => self.copy_parts(bucket, key, &query, first, n, headers).await?,
            _ => {
                let len = first.headers().get(header::CONTENT_LENGTH).cloned().ok_or("GET response without Content-Length")?;
                headers.insert(header::CONTENT_LENGTH, len.clone());
                self.dst.send(Method::PUT, bucket, key, &[], headers, Body::boxed(first.into_body().map_err(std::io::Error::other).boxed_unsync())).await?;
                len.to_str()?.parse()?
            }
        };
        stats.objects.fetch_add(1, Relaxed);
        stats.bytes.fetch_add(size, Relaxed);
        Ok(())
    }

    /// Copies an object part by part; `first` is the source's response for part 1.
    async fn copy_parts(&mut self, bucket: &str, key: &str, query: &[(&str, String)], first: Response<Incoming>, parts: u32, headers: HeaderMap) -> Res<u64> {
        let created = self.dst.text_with(Method::POST, bucket, key, &[("uploads", String::new())], headers).await?;
        let id = field(&created, "UploadId")?.ok_or("CreateMultipartUpload returned no UploadId")?;
        let result = self.upload_parts(bucket, key, query, first, parts, &id).await;
        if result.is_err()
            && let Err(e) = self.dst.send(Method::DELETE, bucket, key, &[("uploadId", id.clone())], HeaderMap::new(), empty()).await
        {
            eprintln!("objelith import: aborting upload {id} of {bucket}/{key}: {e}");
        }
        result
    }

    async fn upload_parts(&mut self, bucket: &str, key: &str, query: &[(&str, String)], first: Response<Incoming>, parts: u32, id: &str) -> Res<u64> {
        let (mut res, mut size, mut done) = (Some(first), 0, String::from("<CompleteMultipartUpload>"));
        for n in 1..=parts {
            let part = match res.take() {
                Some(r) => r,
                None => {
                    let mut q = query.to_vec();
                    q.push(("partNumber", n.to_string()));
                    self.src.send(Method::GET, bucket, key, &q, HeaderMap::new(), empty()).await?
                }
            };
            let len = part.headers().get(header::CONTENT_LENGTH).cloned().ok_or("GET response without Content-Length")?;
            size += len.to_str()?.parse::<u64>()?;
            let mut h = HeaderMap::new();
            h.insert(header::CONTENT_LENGTH, len);
            let up = self.dst.send(Method::PUT, bucket, key, &[("partNumber", n.to_string()), ("uploadId", id.to_owned())], h, Body::boxed(part.into_body().map_err(std::io::Error::other).boxed_unsync())).await?;
            let etag = up.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).ok_or("UploadPart returned no ETag")?.to_owned();
            done += &format!("<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        done += "</CompleteMultipartUpload>";
        let mut h = HeaderMap::new();
        h.insert(header::CONTENT_LENGTH, done.len().into());
        let res = self.dst.send(Method::POST, bucket, key, &[("uploadId", id.to_owned())], h, full(done)).await?;
        // CompleteMultipartUpload can fail after a 200, in its body.
        let body = String::from_utf8_lossy(&res.into_body().collect().await?.to_bytes()).into_owned();
        if body.contains("<Error>") {
            return Err(format!("CompleteMultipartUpload failed: {body}").into());
        }
        Ok(size)
    }
}

/// Bucket configuration copied after the objects, in this order. Versioning comes last: it is
/// enabled during the copy whenever the source has a versioning status.
const CONFIGS: &[&str] = &["encryption", "cors", "tagging", "acl", "object-lock", "lifecycle", "publicAccessBlock", "policy", "versioning"];

async fn import_bucket(src: &Arc<Server>, dst: &Arc<Server>, bucket: &str, jobs: usize) -> Res<bool> {
    let (mut s, mut d) = (Conn::new(src), Conn::new(dst));
    let config = async |s: &mut Conn, sub: &str| match s.text(Method::GET, bucket, "", &[(sub, String::new())]).await {
        Ok(body) => Ok(Some(body)),
        Err(e) if matches!(status_of(e.as_ref()), Some(StatusCode::NOT_FOUND | StatusCode::NOT_IMPLEMENTED)) => Ok(None),
        Err(e) => Err(e),
    };
    let lock = config(&mut s, "object-lock").await?.is_some_and(|c| c.contains("Enabled"));
    let versioning = config(&mut s, "versioning").await?.unwrap_or_default();
    let versioned = versioning.contains("<Status>");

    let mut h = HeaderMap::new();
    if lock {
        h.insert("x-amz-bucket-object-lock-enabled", header::HeaderValue::from_static("true"));
    }
    match d.send(Method::PUT, bucket, "", &[], h, empty()).await {
        Ok(_) => {}
        Err(e) if e.downcast_ref::<Failed>().is_some_and(|f| f.code == "BucketAlreadyOwnedByYou") => {}
        Err(e) => return Err(e),
    }
    if versioned {
        let body = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        d.send(Method::PUT, bucket, "", &[("versioning", String::new())], HeaderMap::new(), full(body)).await?;
    }

    let stats = Arc::new(Stats::default());
    let (tx, rx) = tokio::sync::mpsc::channel::<Job>(jobs * 4);
    let rx = Arc::new(Mutex::new(rx));
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..jobs {
        let (rx, stats, bucket) = (rx.clone(), stats.clone(), bucket.to_owned());
        let mut w = Worker { src: Conn::new(src), dst: Conn::new(dst) };
        workers.spawn(async move {
            loop {
                let job = rx.lock().await.recv().await;
                let Some((_, versions)) = job else { break };
                w.copy_key(&bucket, versions, &stats).await;
            }
        });
    }
    let listed = list(&mut s, bucket, versioned, &tx).await;
    drop(tx);
    while let Some(r) = workers.join_next().await {
        r?;
    }
    listed?;

    let mut config_failed = false;
    for sub in CONFIGS {
        let Some(body) = config(&mut s, sub).await? else { continue };
        // Only an object lock configuration with a default retention is worth setting.
        // Nor is an ACL without public grants: MinIO and Silo return an owner-only placeholder.
        let private_acl = *sub == "acl" && !body.contains("/AllUsers") && !body.contains("/AuthenticatedUsers");
        if (*sub == "object-lock" && !body.contains("<Rule>")) || (*sub == "versioning" && !versioned) || private_acl {
            continue;
        }
        let mut h = HeaderMap::new();
        h.insert("content-md5", B64.encode(Md5::digest(body.as_bytes())).parse()?);
        h.insert(header::CONTENT_LENGTH, body.len().into());
        if let Err(e) = d.send(Method::PUT, bucket, "", &[(sub, String::new())], h, full(body)).await {
            config_failed = true;
            eprintln!("objelith import: {bucket}: copying the {sub} configuration: {e}");
        }
    }
    let n = |a: &AtomicU64| a.load(Relaxed);
    println!(
        "{bucket}: {} versions copied ({} bytes), {} already present, {} failed",
        n(&stats.objects),
        n(&stats.bytes),
        n(&stats.skipped),
        n(&stats.failed)
    );
    Ok(n(&stats.failed) == 0 && !config_failed)
}

fn next_markers(page: &str, versioned: bool) -> Res<Option<Vec<(&'static str, String)>>> {
    if field(page, "IsTruncated")?.as_deref() != Some("true") {
        return Ok(None);
    }
    Ok(Some(if versioned {
        let key = url_field(page, "NextKeyMarker")?.ok_or("truncated listing without NextKeyMarker")?;
        let mut m = vec![("key-marker", key)];
        m.extend(field(page, "NextVersionIdMarker")?.map(|v| ("version-id-marker", v)));
        m
    } else {
        vec![("continuation-token", field(page, "NextContinuationToken")?.ok_or("truncated listing without NextContinuationToken")?)]
    }))
}

async fn list(s: &mut Conn, bucket: &str, versioned: bool, tx: &tokio::sync::mpsc::Sender<Job>) -> Res<()> {
    let mut group: Option<Job> = None;
    let mut markers: Vec<(&str, String)> = Vec::new();
    loop {
        let mut q = vec![("encoding-type", "url".to_owned())];
        q.push(if versioned { ("versions", String::new()) } else { ("list-type", "2".to_owned()) });
        q.extend(markers.iter().cloned());
        let page = s.text(Method::GET, bucket, "", &q).await?;
        for e in entries(&page, versioned)? {
            match &mut group {
                Some((key, versions)) if *key == e.key => versions.push(e),
                _ => {
                    if let Some(done) = group.replace((e.key.clone(), vec![])) {
                        tx.send(done).await?;
                    }
                    group.as_mut().expect("just set").1.push(e);
                }
            }
        }
        match next_markers(&page, versioned)? {
            Some(m) => markers = m,
            None => break,
        }
    }
    if let Some(done) = group {
        tx.send(done).await?;
    }
    Ok(())
}

/// The names of a server's buckets.
pub(crate) async fn bucket_names(server: &Arc<Server>) -> Res<Vec<String>> {
    let xml = Conn::new(server).text(Method::GET, "", "", &[]).await?;
    Ok(xml_tags(&xml, "Name").into_iter().map(|n| xml_unescape(n).map_err(|e| e.message)).collect::<Result<Vec<_>, _>>()?)
}

pub async fn run(args: &[String]) -> Res<()> {
    let [source, target, buckets @ ..] = args else {
        return Err("usage: objelith import <source-url> <target-url> [bucket...]\n\
             The source's credentials come from OBJELITH_SOURCE_ACCESS_KEY and OBJELITH_SOURCE_SECRET_KEY, \
             the target's from OBJELITH_ACCESS_KEY and OBJELITH_SECRET_KEY. \
             OBJELITH_REGION (default us-east-1) and OBJELITH_IMPORT_JOBS (default 16) are optional."
            .into());
    };
    let var = |n: &str| std::env::var(n).map_err(|_| format!("{n} must be set"));
    let region = std::env::var("OBJELITH_REGION").unwrap_or_else(|_| "us-east-1".into());
    let jobs: usize = std::env::var("OBJELITH_IMPORT_JOBS").as_deref().unwrap_or("16").parse()?;
    let src = Arc::new(Server::new(source, Credentials { access_key: var("OBJELITH_SOURCE_ACCESS_KEY")?, secret_key: var("OBJELITH_SOURCE_SECRET_KEY")? }, &region)?);
    let dst = Arc::new(Server::new(target, Credentials { access_key: var("OBJELITH_ACCESS_KEY")?, secret_key: var("OBJELITH_SECRET_KEY")? }, &region)?);
    let buckets = if buckets.is_empty() {
        bucket_names(&src).await?
    } else {
        buckets.to_vec()
    };
    let mut ok = true;
    for b in &buckets {
        match import_bucket(&src, &dst, b, jobs.max(1)).await {
            Ok(clean) => ok &= clean,
            Err(e) => {
                ok = false;
                eprintln!("objelith import: {b}: {e}");
            }
        }
    }
    if ok { Ok(()) } else { Err("some objects or configurations were not copied; see above".into()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_keeps_document_order() {
        let xml = "<ListVersionsResult><Version><Key>a+b</Key><VersionId>2</VersionId><ETag>&quot;e2-3&quot;</ETag></Version>\
                   <DeleteMarker><Key>a%20b</Key><VersionId>1</VersionId></DeleteMarker>\
                   <Version><Key>a%20b</Key><VersionId>0</VersionId><ETag>\"e0\"</ETag></Version></ListVersionsResult>";
        let e = entries(xml, true).unwrap();
        let got: Vec<_> = e.iter().map(|e| (e.key.as_str(), e.version.as_deref(), e.etag.as_str(), e.delete_marker)).collect();
        assert_eq!(got, [("a b", Some("2"), "e2-3", false), ("a b", Some("1"), "", true), ("a b", Some("0"), "e0", false)]);
    }

    #[test]
    fn only_headers_the_target_keeps_are_compared() {
        let kept = |pairs: &[(&'static str, &'static str)]| {
            let h = object_headers(&pairs.iter().map(|(k, v)| (header::HeaderName::from_static(k), header::HeaderValue::from_static(v))).collect());
            h.keys().map(|k| k.to_string()).collect::<Vec<_>>()
        };
        assert_eq!(kept(&[("content-type", "a/b"), ("x-amz-object-lock-legal-hold", "OFF"), ("x-amz-website-redirect-location", "/x")]), ["content-type"]);
        assert_eq!(kept(&[("x-amz-object-lock-legal-hold", "ON")]), ["x-amz-object-lock-legal-hold"]);
    }
}
