//! Request records: the audit log and the live trace.
//!
//! The live trace streams each request's record, as a JSON line, to every root client following
//! `GET /_admin/v1/trace` (`objelith admin trace`), from when it connects until it goes away.
//! Records are built only while an audit webhook is set or a trace client is connected.
//!
//! The audit log: one JSON record per S3 request, posted to a webhook in batches, as a JSON array
//! of up to 100 records at least once a second. Set `OBJELITH_AUDIT_WEBHOOK_ENDPOINT` (and
//! optionally `OBJELITH_AUDIT_WEBHOOK_AUTH_TOKEN`, sent as a bearer token) to turn it on.
//!
//! Delivery is best effort, so that auditing costs a request nothing: records wait in memory, at
//! most 10,000 of them, while the webhook is slow or down, and are retried in order; records that
//! find the queue full are dropped and counted in `objelith_audit_dropped_total`. A restart loses
//! the records queued.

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

use crate::{
    notify::{Sender, Webhook, post},
    s3::Body,
};

const QUEUE: usize = 10_000;
const BATCH: usize = 100;

static TX: OnceLock<mpsc::Sender<serde_json::Value>> = OnceLock::new();

pub static DROPPED: AtomicU64 = AtomicU64::new(0);

pub fn start() -> Result<(), String> {
    let Some(hook) = Webhook::from_env("AUDIT_WEBHOOK", "")? else { return Ok(()) };
    let (tx, rx) = mpsc::channel(QUEUE);
    TX.set(tx).expect("started once");
    tokio::spawn(deliver(hook, rx));
    Ok(())
}

static TRACE: LazyLock<broadcast::Sender<Arc<serde_json::Value>>> = LazyLock::new(|| broadcast::channel(1024).0);

pub fn wanted() -> bool {
    TX.get().is_some() || TRACE.receiver_count() > 0
}

pub fn record(r: serde_json::Value) {
    let tracing = TRACE.receiver_count() > 0;
    let Some(tx) = TX.get() else {
        if tracing {
            // An error only says the last client just left.
            drop(TRACE.send(Arc::new(r)));
        }
        return;
    };
    if tracing {
        drop(TRACE.send(Arc::new(r.clone())));
    }
    if tx.try_send(r).is_err() {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}

/// The live trace as JSON lines, until the client goes away. A client too slow to keep up gets
/// `{"skipped": n}` in place of the n records it missed.
pub fn trace() -> Body {
    let mut records = TRACE.subscribe();
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    tokio::spawn(async move {
        loop {
            let line = tokio::select! {
                r = records.recv() => match r {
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
                eprintln!("objelith: audit webhook: {e}; retrying in {backoff:?}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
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
