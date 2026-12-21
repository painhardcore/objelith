//! The server's own messages: `info!` for news, `warn!` for problems. Each goes to stderr as
//! before, problems marked `warning:`, and the last [`KEEP`] stay in memory for
//! `GET /_admin/v1/logs`, the console's Logs page and `objelith admin logs`, which show the
//! whole cluster's.

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};

use crate::cluster::Peer;

const KEEP: usize = 1000;

static RECENT: Mutex<VecDeque<Arc<Value>>> = Mutex::new(VecDeque::new());
static LIVE: LazyLock<broadcast::Sender<Arc<Value>>> = LazyLock::new(|| broadcast::channel(1024).0);

/// Logs news: `info!("node {n} is back")`.
macro_rules! info {
    ($($arg:tt)*) => { $crate::log::line(false, format!($($arg)*)) };
}

/// Logs a problem: `warn!("disk {d} is offline: {e}")`.
macro_rules! warn {
    ($($arg:tt)*) => { $crate::log::line(true, format!($($arg)*)) };
}

pub fn line(problem: bool, text: String) {
    eprintln!("objelith: {}{text}", if problem { "warning: " } else { "" });
    let v = Arc::new(json!({"time": crate::s3::iso8601(crate::s3::unix_ms()), "level": if problem { "warning" } else { "info" }, "text": text}));
    let mut recent = RECENT.lock().expect("log lock poisoned");
    if recent.len() == KEEP {
        recent.pop_front();
    }
    recent.push_back(v.clone());
    // Sent under the lock, so a follower starting now gets each line once. An error only says
    // no one follows.
    drop(LIVE.send(v));
}

pub fn recent() -> Vec<Value> {
    RECENT.lock().expect("log lock poisoned").iter().map(|v| (**v).clone()).collect()
}

/// This node's kept messages, then new ones as they come, as JSON lines, until the client goes
/// away: `GET /_node/v1/logs`, for the node asked for the cluster's.
pub fn here() -> crate::s3::Body {
    let recent = RECENT.lock().expect("log lock poisoned");
    let live = LIVE.subscribe();
    let past = recent.iter().cloned().collect();
    drop(recent);
    crate::audit::follow(past, live, |_| true)
}

/// The lines of `here` and those each of `peers` streams from `uri`, marked with its `node`. A node
/// that cannot be followed says so in a line of its own.
pub fn follow_nodes(here: crate::s3::Body, uri: &'static str, peers: Vec<Arc<Peer>>) -> crate::s3::Body {
    if peers.is_empty() {
        return here;
    }
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    tokio::spawn(forward(here, None, tx.clone()));
    for peer in peers {
        let tx = tx.clone();
        tokio::spawn(async move {
            let base = peer.base.clone();
            match peer.request(Method::GET, uri, HeaderMap::new(), crate::s3::empty()).await {
                Ok(res) if res.status().is_success() => forward(res.into_body(), Some(base), tx).await,
                Ok(res) => unreachable_node(&tx, &base, &format!("it answered {}", res.status())).await,
                Err(e) => unreachable_node(&tx, &base, &e.to_string()).await,
            }
        });
    }
    crate::audit::lines(rx)
}

async fn unreachable_node(tx: &mpsc::Sender<Bytes>, node: &str, why: &str) {
    let v = json!({"time": crate::s3::iso8601(crate::s3::unix_ms()), "level": "warning", "node": node, "text": format!("cannot follow this node: {why}")});
    drop(tx.send(Bytes::from(format!("{v}\n"))).await);
}

/// Passes `body`'s JSON lines to `tx`, marked with `node` if given, until either side ends.
async fn forward<B: hyper::body::Body<Data = Bytes>>(body: B, node: Option<String>, tx: mpsc::Sender<Bytes>) {
    let mut body = std::pin::pin!(body);
    let mut rest = Vec::new();
    loop {
        let frame = tokio::select! {
            f = body.frame() => f,
            () = tx.closed() => return,
        };
        let Some(Ok(frame)) = frame else { return };
        let Ok(data) = frame.into_data() else { continue };
        rest.extend_from_slice(&data);
        while let Some(end) = rest.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = rest.drain(..=end).collect();
            if line == b"\n" {
                continue;
            }
            let line = match (&node, serde_json::from_slice::<Value>(&line)) {
                (Some(n), Ok(mut v)) if v.is_object() => {
                    v["node"] = n.as_str().into();
                    Bytes::from(format!("{v}\n"))
                }
                _ => Bytes::from(line),
            };
            if tx.send(line).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn followers_get_kept_lines_then_new_ones() {
        warn!("kept {}", 1);
        let mut body = super::follow_nodes(super::here(), "", Vec::new());
        info!("new");
        let mut seen = Vec::new();
        // Other tests log too: read until both lines came, in order.
        while !seen.iter().any(|(t, _)| t == "new") {
            let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
            let v: serde_json::Value = serde_json::from_slice(&frame).unwrap();
            seen.push((v["text"].as_str().unwrap().to_owned(), v["level"].as_str().unwrap().to_owned()));
        }
        let kept = seen.iter().position(|(t, _)| t == "kept 1").expect("the kept line comes first");
        assert_eq!(seen[kept].1, "warning");
        assert_eq!(seen.last().unwrap().1, "info");
        assert!(kept < seen.len() - 1);
    }
}
