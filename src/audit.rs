//! Request records: the audit log and the live trace.
//!
//! The live trace streams each request's record, as a JSON line, to every root client following
//! `GET /_admin/v1/trace` (`objelith admin trace`), from when it connects until it goes away.
//! Records are built only while an audit log is on or a trace client is connected.
//!
//! The audit log: one JSON record per S3 request, sent to a webhook, a bucket, or both.
//! - `OBJELITH_AUDIT_WEBHOOK_ENDPOINT` (and optionally `OBJELITH_AUDIT_WEBHOOK_AUTH_TOKEN`, sent
//!   as a bearer token): posted in batches, as a JSON array of up to 100 records at least once a
//!   second.
//! - `OBJELITH_AUDIT_BUCKET`: written into that bucket, which must exist, as JSON lines: each node
//!   writes an object of the records it gathered every `OBJELITH_AUDIT_BUCKET_SECS` (default 60),
//!   or sooner once 1 MiB has gathered, at `YYYY/MM/DD/hh/YYYY-MM-DDThhmmssZ-<unique>.ndjson`,
//!   dated in UTC when its first record came. The console's Audit page reads them. The bucket's
//!   lifecycle rules set how long they are kept, and its object lock keeps them from being
//!   changed.
//!
//! Delivery is best effort, so that auditing costs a request nothing: records wait in memory, at
//! most 10,000 of them for each destination, while it is slow or down; records that find the queue
//! full, and objects the bucket refuses, are dropped and counted in
//! `objelith_audit_dropped_total`. A crash loses the records queued; stopping with SIGTERM or
//! SIGINT writes those for the bucket first, within 5 s.

use std::{
    io,
    pin::Pin,
    sync::{
        Arc, LazyLock, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Frame;
use tokio::sync::{broadcast, mpsc};

use http_body_util::Full;
use hyper::{HeaderMap, header};

use crate::{
    auth,
    notify::{Origin, Sender, Webhook, post},
    s3::{Body, State, civil_from_days, unix_ms},
};

const QUEUE: usize = 10_000;
const BATCH: usize = 100;

static TX: OnceLock<mpsc::Sender<serde_json::Value>> = OnceLock::new();
static TO_BUCKET: OnceLock<mpsc::Sender<serde_json::Value>> = OnceLock::new();

pub static DROPPED: AtomicU64 = AtomicU64::new(0);

/// Returns the task writing into the audit bucket, if there is one: it ends once the server is
/// stopping and it wrote the records gathered.
pub fn start(st: Arc<State>) -> Result<Vec<tokio::task::JoinHandle<()>>, String> {
    let mut writers = Vec::new();
    if let Some(hook) = Webhook::from_vars(|n| std::env::var(n).ok(), "AUDIT_WEBHOOK", "")? {
        let (tx, rx) = mpsc::channel(QUEUE);
        TX.set(tx).expect("started once");
        tokio::spawn(deliver(hook, rx));
    }
    if let Some(bucket) = crate::settings::var("OBJELITH_AUDIT_BUCKET") {
        let secs = match crate::settings::var("OBJELITH_AUDIT_BUCKET_SECS") {
            Some(v) => v.parse::<u64>().ok().filter(|s| *s > 0).ok_or_else(|| format!("OBJELITH_AUDIT_BUCKET_SECS: {v:?} is not a positive number of seconds"))?,
            None => 60,
        };
        let (tx, rx) = mpsc::channel(QUEUE);
        TO_BUCKET.set(tx).expect("started once");
        writers.push(tokio::spawn(store(st, bucket, Duration::from_secs(secs), rx)));
    }
    Ok(writers)
}

static TRACE: LazyLock<broadcast::Sender<Arc<serde_json::Value>>> = LazyLock::new(|| broadcast::channel(1024).0);

pub fn wanted() -> bool {
    TX.get().is_some() || TO_BUCKET.get().is_some() || TRACE.receiver_count() > 0
}

pub fn record(r: serde_json::Value) {
    for tx in [TX.get(), TO_BUCKET.get()].into_iter().flatten() {
        if tx.try_send(r.clone()).is_err() {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
    if TRACE.receiver_count() > 0 {
        // An error only says the last client just left.
        drop(TRACE.send(Arc::new(r)));
    }
}

/// The live trace as JSON lines, until the client goes away.
pub fn trace() -> Body {
    follow(Vec::new(), TRACE.subscribe(), |_| true)
}

/// `past`, then the records `records` receives that `keep` keeps, as JSON lines, until the
/// client goes away. A client too slow to keep up gets `{"skipped": n}` in place of the n
/// records it missed.
pub fn follow(past: Vec<Arc<serde_json::Value>>, mut records: broadcast::Receiver<Arc<serde_json::Value>>, keep: impl Fn(&serde_json::Value) -> bool + Send + 'static) -> Body {
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    tokio::spawn(async move {
        for v in past {
            if tx.send(Bytes::from(format!("{v}\n"))).await.is_err() {
                return;
            }
        }
        loop {
            let line = tokio::select! {
                r = records.recv() => match r {
                    Ok(v) if !keep(&v) => continue,
                    Ok(v) => format!("{v}\n"),
                    Err(broadcast::error::RecvError::Lagged(n)) => format!("{{\"skipped\":{n}}}\n"),
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                // Gone while no requests came: stop following, so records stop being built.
                () = tx.closed() => return,
            };
            if tx.send(Bytes::from(line)).await.is_err() {
                return;
            }
        }
    });
    lines(rx)
}

/// A body of the chunks `rx` receives, until its senders are gone.
pub fn lines(rx: mpsc::Receiver<Bytes>) -> Body {
    Lines(rx).boxed_unsync()
}

struct Lines(mpsc::Receiver<Bytes>);

impl hyper::body::Body for Lines {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        self.0.poll_recv(cx).map(|line| line.map(|l| Ok(Frame::data(l))))
    }
}

async fn deliver(hook: Webhook, mut rx: mpsc::Receiver<serde_json::Value>) {
    let mut conn: Option<Sender> = None;
    let mut batch = Vec::with_capacity(BATCH);
    let mut backoff = Duration::from_millis(100);
    loop {
        // A failed batch is sent again before anything newer.
        if batch.is_empty() {
            if rx.recv_many(&mut batch, BATCH).await == 0 {
                return;
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            loop {
                let room = BATCH - batch.len();
                if room == 0 || !matches!(tokio::time::timeout_at(deadline, rx.recv_many(&mut batch, room)).await, Ok(n) if n > 0) {
                    break;
                }
            }
        }
        let body = serde_json::to_vec(&batch).expect("JSON values serialize");
        match post(&mut conn, &hook, body).await {
            Ok(()) => {
                batch.clear();
                backoff = Duration::from_millis(100);
            }
            Err(e) => {
                conn = None;
                warn!("audit webhook: {e}; retrying in {backoff:?}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

/// Writes the records `rx` receives into `bucket`, an object of those gathered over `every`.
async fn store(st: Arc<State>, bucket: String, every: Duration, mut rx: mpsc::Receiver<serde_json::Value>) {
    // Whether the last object was refused, so each outage is logged once.
    let mut refused = false;
    let mut stop = crate::stopping();
    // Once stopping, only what is already queued, without waiting.
    let next = async |rx: &mut mpsc::Receiver<serde_json::Value>, stop: &mut tokio::sync::watch::Receiver<bool>, deadline: Option<tokio::time::Instant>| {
        if *stop.borrow() {
            return rx.try_recv().ok();
        }
        tokio::select! {
            r = async { match deadline { Some(d) => tokio::time::timeout_at(d, rx.recv()).await.ok().flatten(), None => rx.recv().await } } => r,
            _ = stop.wait_for(|s| *s) => rx.try_recv().ok(),
        }
    };
    while let Some(first) = next(&mut rx, &mut stop, None).await {
        let started = unix_ms();
        let deadline = tokio::time::Instant::now() + every;
        let (mut lines, mut records) = (format!("{first}\n"), 1);
        while lines.len() < 1 << 20 {
            let Some(r) = next(&mut rx, &mut stop, Some(deadline)).await else { break };
            lines.push_str(&format!("{r}\n"));
            records += 1;
        }
        let (y, m, d) = civil_from_days(started.div_euclid(86_400_000));
        let t = started.rem_euclid(86_400_000) / 1000;
        let (hh, mm, ss) = (t / 3600, t / 60 % 60, t % 60);
        let unique = &uuid::Uuid::new_v4().simple().to_string()[..16];
        let key = format!("{y:04}/{m:02}/{d:02}/{hh:02}/{y:04}-{m:02}-{d:02}T{hh:02}{mm:02}{ss:02}Z-{unique}.ndjson");
        let h = HeaderMap::from_iter([(header::CONTENT_TYPE, header::HeaderValue::from_static("application/x-ndjson"))]);
        let body = Full::new(Bytes::from(lines)).map_err(|never| match never {}).boxed_unsync();
        let origin = Origin { request_id: String::new(), ip: None, principal: "objelith:audit".to_owned(), replica: false };
        let put = match auth::Payload::new(body, auth::Mode::Unsigned, &h) {
            Ok(payload) => crate::s3::put_object(&st, bucket.clone(), key, &h, payload, "s3:ObjectCreated:Put", &origin).await.map(drop),
            Err(e) => Err(e),
        };
        match put {
            Ok(()) => refused = false,
            Err(e) => {
                DROPPED.fetch_add(records, Ordering::Relaxed);
                if !std::mem::replace(&mut refused, true) {
                    warn!("dropping audit records: bucket {bucket} refused them: {} ({}); further drops are only counted", e.message, e.code);
                }
            }
        }
    }
}

/// The access key a request claims, signed or not: from a SigV4 or SigV2 `Authorization` header
/// or presigned URL.
pub fn access_key(authorization: Option<&str>, query: &str) -> Option<String> {
    if let Some(a) = authorization {
        if let Some(rest) = a.split_once("Credential=").map(|(_, r)| r) {
            return rest.split('/').next().map(str::to_owned);
        }
        if let Some(rest) = a.strip_prefix("AWS ") {
            return rest.split(':').next().map(str::to_owned);
        }
    }
    query.split('&').find_map(|p| {
        let (k, v) = p.split_once('=')?;
        let v = percent_encoding::percent_decode_str(v).decode_utf8().ok()?;
        match k {
            "X-Amz-Credential" => v.split('/').next().map(str::to_owned),
            "AWSAccessKeyId" => Some(v.into_owned()),
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claimed_access_keys() {
        let v4 = "AWS4-HMAC-SHA256 Credential=AKIA1/20261207/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=ab";
        assert_eq!(access_key(Some(v4), "").as_deref(), Some("AKIA1"));
        assert_eq!(access_key(Some("AWS AKIA2:c2ln"), "").as_deref(), Some("AKIA2"));
        assert_eq!(access_key(None, "X-Amz-Algorithm=x&X-Amz-Credential=AKIA3%2F20261207%2Fus-east-1%2Fs3%2Faws4_request").as_deref(), Some("AKIA3"));
        assert_eq!(access_key(None, "AWSAccessKeyId=AKIA4&Expires=1").as_deref(), Some("AKIA4"));
        assert_eq!(access_key(None, "list-type=2"), None);
    }
}
