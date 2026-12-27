//! Server access logging (PutBucketLogging): each request to a bucket that logs leaves a record,
//! a line in AWS's server access log format. Records gather per source bucket on the node that
//! served the request, and go into the target bucket as one object every
//! `OBJELITH_ACCESS_LOG_SECS` (default 300), or sooner once 1 MiB has gathered, named as AWS
//! names log objects. Delivery is best effort, as on AWS: a crash loses the records gathered
//! (stopping with SIGTERM or SIGINT delivers them first, within 5 s), and records the target
//! refuses, because its policy no longer allows delivery or the write fails, are dropped,
//! counted in `objelith_access_log_dropped_total`, and logged once per outage; so are records
//! beyond 64 MiB waiting in memory.

use std::{
    collections::{BTreeMap, HashSet},
    net::IpAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Request, StatusCode, header};
use percent_encoding::{percent_decode_str, utf8_percent_encode};

use crate::{
    access, auth,
    notify::{Origin, Source},
    policy::{self, Effect},
    s3::{S3Error, State, XMLNS, civil_from_days, region, tag, unix_ms, xml_tags, xml_unescape},
    store::Logging,
};

pub static DROPPED: AtomicU64 = AtomicU64::new(0);

/// A batch this big goes out at the next tick rather than at the end of its interval.
const MAX_BATCH: usize = 1 << 20;
const MAX_BUFFERED: usize = 64 << 20;

struct Batch {
    started: Instant,
    /// The source bucket's owner, as the first record saw it.
    owner: String,
    /// Unix ms of the first record, for EventTime partitions.
    first: i64,
    records: u64,
    lines: String,
}

struct Batches {
    /// By source bucket and its configuration, without `changed`.
    by_source: BTreeMap<(String, Logging), Batch>,
    /// Bytes of the records waiting here or being delivered.
    bytes: usize,
    /// Whether the last record found `bytes` at the cap, so a full buffer is logged once.
    full: bool,
}

static BATCHES: Mutex<Batches> = Mutex::new(Batches { by_source: BTreeMap::new(), bytes: 0, full: false });

impl Batches {
    /// Adds a record's line to its batch, unless that would hold more than `cap` bytes.
    fn add(&mut self, key: (String, Logging), r: &Record, line: &str, cap: usize) -> bool {
        if self.bytes + line.len() + 1 > cap {
            if !std::mem::replace(&mut self.full, true) {
                warn!("server access log records fill their {cap}-byte buffer, so new ones are dropped until deliveries catch up; drops are counted");
            }
            return false;
        }
        self.full = false;
        self.bytes += line.len() + 1;
        let b = self.by_source.entry(key).or_insert_with(|| Batch { started: Instant::now(), owner: r.owner.clone(), first: r.time, records: 0, lines: String::new() });
        b.lines.push_str(line);
        b.lines.push('\n');
        b.records += 1;
        true
    }
}

/// Returns the delivering task: it ends once the server is stopping and it delivered every batch.
pub fn start(st: Arc<State>) -> Result<tokio::task::JoinHandle<()>, String> {
    let secs = match crate::settings::var("OBJELITH_ACCESS_LOG_SECS") {
        Some(v) => v.parse::<u64>().ok().filter(|s| *s > 0).ok_or_else(|| format!("OBJELITH_ACCESS_LOG_SECS: {v:?} is not a positive number of seconds"))?,
        None => 300,
    };
    Ok(tokio::spawn(deliver_loop(st, Duration::from_secs(secs))))
}

async fn deliver_loop(st: Arc<State>, every: Duration) {
    // Sources whose records were last refused, so each outage is logged once.
    let mut refused = HashSet::new();
    let mut stop = crate::stopping();
    loop {
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(1).min(every)) => {}
            _ = stop.wait_for(|s| *s) => {}
        }
        let stopping = *stop.borrow();
        let due = {
            let mut batches = BATCHES.lock().expect("log batches lock poisoned");
            let (due, keep): (BTreeMap<_, _>, _) = std::mem::take(&mut batches.by_source).into_iter().partition(|(_, b)| stopping || b.started.elapsed() >= every || b.lines.len() >= MAX_BATCH);
            batches.by_source = keep;
            due
        };
        // One delivery at a time, so a slow target delays the others; deliver per
        // target in parallel if many buckets log.
        for ((source, config), batch) in due {
            let (records, bytes) = (batch.records, batch.lines.len());
            let delivered = deliver(&st, &source, &config, batch).await;
            BATCHES.lock().expect("log batches lock poisoned").bytes -= bytes;
            match delivered {
                Ok(()) => {
                    refused.remove(&source);
                }
                Err(e) => {
                    DROPPED.fetch_add(records, Ordering::Relaxed);
                    if refused.insert(source.clone()) {
                        warn!("dropping server access logs of bucket {source} for {}: {} ({}); further drops are only counted", config.target, e.message, e.code);
                    }
                }
            }
        }
        if stopping {
            return;
        }
    }
}

pub fn record(config: Logging, r: &Record) {
    let (config, line) = (Logging { changed: 0, ..config }, r.line());
    if !BATCHES.lock().expect("log batches lock poisoned").add((r.bucket.clone(), config), r, &line, MAX_BUFFERED) {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

async fn deliver(st: &State, source: &str, config: &Logging, batch: Batch) -> Result<(), S3Error> {
    let account = allowed(st, source, &batch.owner, config)?;
    let now = unix_ms();
    let unique = uuid::Uuid::new_v4().simple().to_string()[..16].to_ascii_uppercase();
    let key = key_name(config, &account, source, if config.partitioned == Some(true) { batch.first } else { now }, now, &unique);
    let h = HeaderMap::from_iter([(header::CONTENT_TYPE, header::HeaderValue::from_static("text/plain"))]);
    let body = Full::new(Bytes::from(batch.lines)).map_err(|never| match never {}).boxed_unsync();
    let origin = Origin { request_id: String::new(), ip: None, principal: policy::LOG_DELIVERY.to_owned(), source: Source::Client };
    crate::s3::put_object(st, config.target.clone(), key, &h, auth::Payload::new(body, auth::Mode::Unsigned, &h)?, "s3:ObjectCreated:Put", &origin).await.map(drop)
}

/// A log object's key, as AWS names them: `[prefix]YYYY-MM-DD-hh-mm-ss-UNIQUE` (SimplePrefix),
/// or `[prefix]account/region/bucket/YYYY/MM/DD/YYYY-MM-DD-hh-mm-ss-UNIQUE`
/// (PartitionedPrefix), dated `date` (unix ms) in the partition and `now` in the name.
fn key_name(config: &Logging, account: &str, source: &str, date: i64, now: i64, unique: &str) -> String {
    let (y, m, d) = civil_from_days(now.div_euclid(86_400_000));
    let t = now.rem_euclid(86_400_000) / 1000;
    let name = format!("{y:04}-{m:02}-{d:02}-{:02}-{:02}-{:02}-{unique}", t / 3600, t / 60 % 60, t % 60);
    match config.partitioned {
        None => format!("{}{name}", config.prefix),
        Some(_) => {
            let (y, m, d) = civil_from_days(date.div_euclid(86_400_000));
            let region = region().unwrap_or_else(|| "us-east-1".into());
            format!("{}{account}/{region}/{source}/{y:04}/{m:02}/{d:02}/{name}", config.prefix)
        }
    }
}

/// Refuses logging `source` (owned by `owner`) to `config`'s target unless the target is the
/// same account's and lets the logging service write there: its policy allows the service
/// `s3:PutObject` on the prefix for this source bucket and account, or, with no policy saying
/// either way, its ACL grants the LogDelivery group WRITE. Returns the source's account.
pub fn allowed(st: &State, source: &str, owner: &str, config: &Logging) -> Result<String, S3Error> {
    let target = st.store.bucket(&config.target).map_err(|e| if e.code == "NoSuchBucket" { invalid_target("The target bucket for logging does not exist") } else { e })?;
    let users = st.users();
    let account = users.account(owner);
    if users.account(&target.owner) != account {
        return Err(invalid_target("The owner for the bucket to be logged and the target bucket must be the same."));
    }
    let source_arn = format!("arn:aws:s3:::{source}");
    let r = policy::Request {
        action: "s3:PutObject",
        resource: format!("arn:aws:s3:::{}/{}", config.target, config.prefix),
        user: Some(policy::LOG_DELIVERY),
        headers: &HeaderMap::new(),
        query: &[],
        ip: None,
        tags: None,
        source: Some((&source_arn, account)),
        at_best: false,
    };
    match target.policy.as_ref().map_or(Effect::None, |p| p.evaluate(&r)) {
        Effect::Allow => Ok(account.to_owned()),
        Effect::None if access::grants_log_delivery(target.acl.as_ref()) => Ok(account.to_owned()),
        _ => Err(S3Error::new(StatusCode::FORBIDDEN, "AccessDenied", "The target bucket's policy does not allow the logging service (logging.s3.amazonaws.com) s3:PutObject for this source bucket")),
    }
}

fn invalid_target(message: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidTargetBucketForLogging", message)
}

/// A PutBucketLogging body: the configuration, or none to turn logging off. TargetGrants are
/// accepted and ignored: the target bucket's owner owns the log objects.
pub fn parse(body: &str, now: i64) -> Result<Option<Logging>, S3Error> {
    if !body.contains("<BucketLoggingStatus") {
        return Err(S3Error::malformed_xml());
    }
    let Some(enabled) = xml_tags(body, "LoggingEnabled").first().copied() else { return Ok(None) };
    let field = |name| xml_tags(enabled, name).first().map(|v| xml_unescape(v.trim())).transpose();
    let target = field("TargetBucket")?.filter(|t| !t.is_empty()).ok_or_else(S3Error::malformed_xml)?;
    // An empty prefix may come as `<TargetPrefix/>`.
    let prefix = field("TargetPrefix")?.unwrap_or_default();
    let partitioned = match xml_tags(enabled, "TargetObjectKeyFormat").first() {
        Some(f) if f.contains("<PartitionedPrefix") => match xml_tags(f, "PartitionDateSource").first().map(|s| s.trim()) {
            None | Some("DeliveryTime") => Some(false),
            Some("EventTime") => Some(true),
            Some(_) => return Err(S3Error::malformed_xml()),
        },
        Some(f) if !f.contains("<SimplePrefix") => return Err(S3Error::malformed_xml()),
        _ => None,
    };
    Ok(Some(Logging { target, prefix, partitioned, changed: now }))
}

pub fn render(config: Option<&Logging>) -> String {
    let mut x = format!(r#"<?xml version="1.0" encoding="UTF-8"?><BucketLoggingStatus{XMLNS}>"#);
    if let Some(c) = config {
        x.push_str("<LoggingEnabled>");
        tag(&mut x, "TargetBucket", &c.target);
        tag(&mut x, "TargetPrefix", &c.prefix);
        x.push_str("<TargetObjectKeyFormat>");
        match c.partitioned {
            None => x.push_str("<SimplePrefix></SimplePrefix>"),
            Some(event) => {
                x.push_str("<PartitionedPrefix>");
                tag(&mut x, "PartitionDateSource", if event { "EventTime" } else { "DeliveryTime" });
                x.push_str("</PartitionedPrefix>");
            }
        }
        x.push_str("</TargetObjectKeyFormat></LoggingEnabled>");
    }
    x + "</BucketLoggingStatus>"
}

/// One request's record: begun when the request arrives, finished as its response ends.
#[derive(Default)]
pub struct Record {
    pub owner: String,
    pub bucket: String,
    /// Unix ms the request arrived.
    pub time: i64,
    pub ip: Option<IpAddr>,
    pub requester: Option<String>,
    pub request_id: String,
    pub operation: String,
    pub key: Option<String>,
    /// `METHOD /path?query HTTP/x`, as received.
    pub uri: String,
    pub status: u16,
    pub error: Option<&'static str>,
    pub sent: u64,
    pub object_size: Option<u64>,
    pub total_ms: u128,
    pub turnaround_ms: u128,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub version_id: Option<String>,
    /// (signature version, how it was sent), for signed requests.
    pub signed: Option<(&'static str, &'static str)>,
    pub host: Option<String>,
    pub acl_required: bool,
}

impl Record {
    /// What a request shows when it arrives, at `bucket` (owned by `owner`); `site` for a website request.
    pub fn begin<B>(req: &Request<B>, bucket: &str, owner: String, site: bool, request_id: &str) -> Record {
        let h = req.headers();
        let header = |name| h.get(name).and_then(|v: &header::HeaderValue| v.to_str().ok()).map(str::to_owned);
        let path = req.uri().path();
        let key = path.trim_start_matches('/').split_once('/').map(|(_, k)| percent_decode_str(k).decode_utf8_lossy().into_owned()).filter(|k| !k.is_empty());
        let query = req.uri().query().unwrap_or("");
        let authorization = header(header::AUTHORIZATION).unwrap_or_default();
        let has = |param: &str| query.split('&').any(|p| p.split('=').next() == Some(param));
        let signed = match () {
            _ if authorization.starts_with("AWS4-") => Some(("SigV4", "AuthHeader")),
            _ if authorization.starts_with("AWS ") => Some(("SigV2", "AuthHeader")),
            _ if has("X-Amz-Algorithm") => Some(("SigV4", "QueryString")),
            _ if has("AWSAccessKeyId") => Some(("SigV2", "QueryString")),
            _ => None,
        };
        let version = match req.version() {
            hyper::Version::HTTP_10 => "HTTP/1.0",
            hyper::Version::HTTP_2 => "HTTP/2.0",
            _ => "HTTP/1.1",
        };
        // A write's object size is its body's; a read's is its response's, set when that starts.
        let size = |name| header(name).and_then(|v| v.parse::<u64>().ok());
        let object_size = (key.is_some() && req.method() == hyper::Method::PUT).then(|| size(header::HeaderName::from_static("x-amz-decoded-content-length")).or(size(header::CONTENT_LENGTH))).flatten();
        Record {
            object_size,
            owner,
            bucket: bucket.to_owned(),
            time: unix_ms(),
            ip: req.extensions().get::<std::net::SocketAddr>().map(|a| a.ip()),
            request_id: request_id.to_owned(),
            operation: operation(req.method(), key.is_some(), query, site),
            key,
            uri: format!("{} {} {version}", req.method(), req.uri().path_and_query().map_or(path, |p| p.as_str())),
            referer: header(header::REFERER),
            user_agent: header(header::USER_AGENT),
            signed,
            host: header(header::HOST),
            ..Record::default()
        }
    }

    /// The record as a log line, without its newline: space-separated fields, `-` for none, and
    /// those that may hold spaces quoted.
    pub fn line(&self) -> String {
        let or_dash = |v: Option<&str>| v.filter(|v| !v.is_empty()).unwrap_or("-").to_owned();
        let number = |v: Option<u64>| v.map_or("-".to_owned(), |n| n.to_string());
        // A client's text may hold quotes and backslashes; brackets would read as the time's.
        let quoted = |v: Option<&str>| format!("\"{}\"", v.unwrap_or("-").replace('\\', "\\\\").replace('"', "\\\"").replace(['[', ']'], ""));
        let (y, m, d) = civil_from_days(self.time.div_euclid(86_400_000));
        let t = self.time.rem_euclid(86_400_000) / 1000;
        let month = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][(m - 1) as usize];
        let key = self.key.as_deref().map(|k| utf8_percent_encode(k, auth::PATH).to_string());
        [
            or_dash(Some(self.owner.as_str())),
            self.bucket.clone(),
            format!("[{d:02}/{month}/{y:04}:{:02}:{:02}:{:02} +0000]", t / 3600, t / 60 % 60, t % 60),
            or_dash(self.ip.map(|ip| ip.to_string()).as_deref()),
            or_dash(self.requester.as_deref()),
            self.request_id.clone(),
            self.operation.clone(),
            or_dash(key.as_deref()),
            quoted(Some(&self.uri)),
            self.status.to_string(),
            or_dash(self.error),
            number(Some(self.sent).filter(|n| *n > 0)),
            number(self.object_size),
            self.total_ms.to_string(),
            self.turnaround_ms.to_string(),
            quoted(self.referer.as_deref()),
            quoted(self.user_agent.as_deref()),
            or_dash(self.version_id.as_deref()),
            "-".into(), // host id
            or_dash(self.signed.map(|s| s.0)),
            "-".into(), // cipher suite
            or_dash(self.signed.map(|s| s.1)),
            or_dash(self.host.as_deref()),
            "-".into(), // TLS version
            "-".into(), // access point ARN
            (if self.acl_required { "Yes" } else { "-" }).into(),
        ]
        .join(" ")
    }
}

/// AWS's name for a request's operation: `REST.<METHOD>.<resource>`, the resource being the
/// object, the bucket or the subresource the query names.
// A multi-object delete is one MULTI_OBJECT_DELETE record, without AWS's
// BATCH.DELETE.OBJECT record per key; add those from delete_objects if someone audits by key.
fn operation(method: &hyper::Method, object: bool, query: &str, site: bool) -> String {
    if site {
        return format!("WEBSITE.{method}.OBJECT");
    }
    let params: Vec<&str> = query.split('&').filter_map(|p| p.split('=').next()).filter(|p| !p.is_empty()).collect();
    let has = |p: &str| params.contains(&p);
    let resource = match () {
        _ if has("uploadId") && has("partNumber") => "PART".to_owned(),
        _ if has("uploadId") => "UPLOAD".to_owned(),
        _ if has("uploads") => "UPLOADS".to_owned(),
        _ if has("delete") && !object => "MULTI_OBJECT_DELETE".to_owned(),
        _ if has("logging") => "LOGGING_STATUS".to_owned(),
        _ if has("policy") => "BUCKETPOLICY".to_owned(),
        _ if has("versions") => "BUCKETVERSIONS".to_owned(),
        _ => {
            const SUBRESOURCES: &[&str] = &[
                "acl", "attributes", "cors", "encryption", "legal-hold", "lifecycle", "location", "notification", "object-lock", "ownershipControls", "policyStatus",
                "publicAccessBlock", "replication", "restore", "retention", "select", "tagging", "torrent", "versioning", "website",
            ];
            match params.iter().find(|p| SUBRESOURCES.contains(p)) {
                Some(p) => p.to_ascii_uppercase().replace('-', "_"),
                None if object => "OBJECT".to_owned(),
                None => "BUCKET".to_owned(),
            }
        }
    };
    format!("REST.{method}.{resource}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(prefix: &str, partitioned: Option<bool>) -> Logging {
        Logging { target: "logs".into(), prefix: prefix.into(), partitioned, changed: 0 }
    }

    /// Splits a line as AWS's format is read: spaces between fields, brackets and quotes
    /// around those with spaces, backslash escapes inside quotes.
    fn fields(line: &str) -> Vec<String> {
        let (mut out, mut cur, mut quoted, mut chars) = (Vec::new(), String::new(), false, line.chars());
        while let Some(c) = chars.next() {
            match c {
                '"' | '[' | ']' => quoted = !quoted,
                '\\' if quoted => cur.extend(chars.next()),
                ' ' if !quoted => out.push(std::mem::take(&mut cur)),
                c => cur.push(c),
            }
        }
        out.push(cur);
        out
    }

    #[test]
    fn a_record_has_awss_26_fields() {
        let req = Request::builder()
            .method("GET")
            .uri("/src/a%20b/c?versionId=v1")
            .header(header::AUTHORIZATION, "AWS4-HMAC-SHA256 Credential=k/20240515/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=0")
            .header(header::USER_AGENT, r#"agent "quoted" [x]"#)
            .header(header::HOST, "s3.local")
            .body(())
            .unwrap();
        let mut r = Record::begin(&req, "src", "objelith".into(), false, "REQ1");
        r.time = 1_715_776_799_000; // 2024-05-15 12:39:59 UTC
        (r.status, r.sent, r.object_size, r.total_ms, r.turnaround_ms, r.requester) = (200, 5, Some(5), 12, 3, Some("objelith".into()));
        let f = fields(&r.line());
        assert_eq!(f.len(), 26, "{f:?}");
        assert_eq!(f[..8], ["objelith", "src", "15/May/2024:12:39:59 +0000", "-", "objelith", "REQ1", "REST.GET.OBJECT", "a%20b/c"]);
        assert_eq!(f[8], "GET /src/a%20b/c?versionId=v1 HTTP/1.1");
        assert_eq!(f[9..15], ["200", "-", "5", "5", "12", "3"]);
        assert_eq!(f[16], r#"agent "quoted" x"#);
        assert_eq!(f[19..], ["SigV4", "-", "AuthHeader", "s3.local", "-", "-", "-"]);

        r.acl_required = true;
        r.error = Some("NoSuchKey");
        r.sent = 0;
        let f = fields(&r.line());
        assert_eq!((f[10].as_str(), f[11].as_str(), f[25].as_str()), ("NoSuchKey", "-", "Yes"));
    }

    #[test]
    fn records_beyond_the_buffer_cap_are_dropped() {
        let mut b = Batches { by_source: BTreeMap::new(), bytes: 0, full: false };
        let r = Record { bucket: "src".into(), ..Record::default() };
        let key = || ("src".to_owned(), config("log/", None));
        assert!(b.add(key(), &r, "123456789", 25) && b.add(key(), &r, "123456789", 25), "two 10-byte lines fit in 25");
        assert!(!b.add(key(), &r, "123456789", 25) && b.full, "a third does not");
        assert_eq!((b.bytes, b.by_source[&key()].records), (20, 2));
        b.bytes -= 20; // delivered
        assert!(b.add(key(), &r, "1", 25) && !b.full, "room again once deliveries catch up");
    }

    #[test]
    fn operations_are_named_as_aws_names_them() {
        let op = |m: &str, object, q| operation(&m.parse().unwrap(), object, q, false);
        assert_eq!(op("PUT", true, ""), "REST.PUT.OBJECT");
        assert_eq!(op("GET", false, "list-type=2"), "REST.GET.BUCKET");
        assert_eq!(op("POST", true, "uploads"), "REST.POST.UPLOADS");
        assert_eq!(op("PUT", true, "partNumber=1&uploadId=x"), "REST.PUT.PART");
        assert_eq!(op("POST", true, "uploadId=x"), "REST.POST.UPLOAD");
        assert_eq!(op("POST", false, "delete"), "REST.POST.MULTI_OBJECT_DELETE");
        assert_eq!(op("PUT", false, "logging"), "REST.PUT.LOGGING_STATUS");
        assert_eq!(op("GET", true, "legal-hold"), "REST.GET.LEGAL_HOLD");
        assert_eq!(operation(&hyper::Method::GET, true, "", true), "WEBSITE.GET.OBJECT");
    }

    #[test]
    fn log_objects_are_named_as_aws_names_them() {
        let (date, now) = (1_715_644_800_000, 1_715_776_799_000); // 2024-05-14 00:00, 2024-05-15 12:39:59
        assert_eq!(key_name(&config("log/", None), "acct", "src", date, now, "ABC"), "log/2024-05-15-12-39-59-ABC");
        assert_eq!(key_name(&config("", None), "acct", "src", date, now, "ABC"), "2024-05-15-12-39-59-ABC");
        assert_eq!(key_name(&config("log/", Some(true)), "acct", "src", date, now, "ABC"), "log/acct/us-east-1/src/2024/05/14/2024-05-15-12-39-59-ABC");
    }

    #[test]
    fn configurations_parse_as_aws_reads_them() {
        let body = |inner: &str| format!("<BucketLoggingStatus{XMLNS}><LoggingEnabled><TargetBucket>logs</TargetBucket><TargetPrefix>log/</TargetPrefix>{inner}</LoggingEnabled></BucketLoggingStatus>");
        assert_eq!(parse(&body(""), 7).unwrap(), Some(Logging { changed: 7, ..config("log/", None) }));
        assert_eq!(parse(&body("<TargetObjectKeyFormat><SimplePrefix/></TargetObjectKeyFormat>"), 0).unwrap(), Some(config("log/", None)));
        let partitioned = |source: &str| body(&format!("<TargetObjectKeyFormat><PartitionedPrefix><PartitionDateSource>{source}</PartitionDateSource></PartitionedPrefix></TargetObjectKeyFormat>"));
        assert_eq!(parse(&partitioned("EventTime"), 0).unwrap(), Some(config("log/", Some(true))));
        assert_eq!(parse(&partitioned("DeliveryTime"), 0).unwrap(), Some(config("log/", Some(false))));
        assert_eq!(parse(&partitioned("kaboom"), 0).unwrap_err().code, "MalformedXML");
        assert_eq!(parse(&body("<TargetGrants><Grant><Permission>READ</Permission></Grant></TargetGrants>"), 0).unwrap(), Some(config("log/", None)), "grants are ignored");
        assert_eq!(parse(&format!("<BucketLoggingStatus{XMLNS}/>"), 0).unwrap(), None);
        assert_eq!(parse("<LoggingEnabled/>", 0).unwrap_err().code, "MalformedXML");
        assert_eq!(parse("<BucketLoggingStatus><LoggingEnabled><TargetPrefix>p</TargetPrefix></LoggingEnabled></BucketLoggingStatus>", 0).unwrap_err().code, "MalformedXML");
        for c in [config("log/", None), config("", Some(true)), config("x/", Some(false))] {
            assert_eq!(parse(&render(Some(&c)), 0).unwrap(), Some(c));
        }
        assert_eq!(parse(&render(None), 0).unwrap(), None);
    }
}
