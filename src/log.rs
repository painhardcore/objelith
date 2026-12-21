//! The server's own messages: `info!` for news, `warn!` for problems. Each goes to stderr as
//! before, problems marked `warning:`, and the last [`KEEP`] stay in memory for
//! `GET /_admin/v1/logs`, the console's Logs page and `objelith admin logs`, which show the
//! whole cluster's.

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method};
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc};

use crate::cluster::Peer;

const KEEP: usize = 1000;
const FOLLOW_AGAIN: Duration = Duration::from_secs(1);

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
pub fn here(newer_than: Option<&str>) -> crate::s3::Body {
    let recent = RECENT.lock().expect("log lock poisoned");
    let live = LIVE.subscribe();
    let past = recent.iter().filter(|v| v["time"].as_str() > newer_than).cloned().collect();
    drop(recent);
    crate::audit::follow(past, live, |_| true)
}

/// The lines of `here` and those each of `peers` streams from `path`, marked with its `node`. A node
/// that cannot be followed says so in a line of its own.
pub fn follow_nodes(here: crate::s3::Body, path: &'static str, peers: Vec<Arc<Peer>>) -> crate::s3::Body {
    if peers.is_empty() {
        return here;
    }
    let (tx, rx) = mpsc::channel::<Bytes>(64);
    tokio::spawn(forward(here, None, tx.clone()));
    for peer in peers {
        let tx = tx.clone();
        tokio::spawn(async move {
            let (mut last_time, mut outage_reported) = (String::new(), false);
            while !tx.is_closed() {
                let why = match peer.request(Method::GET, &format!("{path}?after={last_time}"), HeaderMap::new(), crate::s3::empty()).await {
                    Ok(res) if res.status().is_success() => {
                        outage_reported = false;
                        last_time = forward(res.into_body(), Some(peer.base.clone()), tx.clone()).await.unwrap_or(last_time);
                        "it ended the stream".to_owned()
                    }
                    Ok(res) => format!("it answered {}", res.status()),
                    Err(e) => e.to_string(),
                };
                if !outage_reported {
                    report_unfollowed(&tx, &peer.base, &why).await;
                    outage_reported = true;
                }
                tokio::select! {
                    () = tokio::time::sleep(FOLLOW_AGAIN) => {}
                    () = tx.closed() => {}
                }
            }
        });
    }
    crate::audit::lines(rx)
}

async fn report_unfollowed(tx: &mpsc::Sender<Bytes>, node: &str, why: &str) {
    let v = json!({"time": crate::s3::iso8601(crate::s3::unix_ms()), "level": "warning", "node": node, "text": format!("cannot follow this node: {why}")});
    drop(tx.send(Bytes::from(format!("{v}\n"))).await);
}

/// Passes `body`'s JSON lines to `tx`, marked with `node` if given, until either side ends.
async fn forward<B: hyper::body::Body<Data = Bytes>>(body: B, node: Option<String>, tx: mpsc::Sender<Bytes>) -> Option<String> {
    let mut last_time = None;
    let mut body = std::pin::pin!(body);
    let mut rest = Vec::new();
    loop {
        let frame = tokio::select! {
            f = body.frame() => f,
            () = tx.closed() => return last_time,
        };
        let Some(Ok(frame)) = frame else { return last_time };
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
                    last_time = v["time"].as_str().map(str::to_owned).or(last_time);
                    Bytes::from(format!("{v}\n"))
                }
                _ => Bytes::from(line),
            };
            if tx.send(line).await.is_err() {
                return last_time;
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
        let mut body = super::follow_nodes(super::here(None), "", Vec::new());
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

    #[tokio::test]
    async fn a_follower_that_reconnects_skips_the_lines_it_had() {
        info!("had");
        let had = super::recent().iter().rev().find(|v| v["text"] == "had").unwrap()["time"].as_str().unwrap().to_owned();
        std::thread::sleep(std::time::Duration::from_millis(2));
        info!("missed");
        let mut body = super::here(Some(&had));
        loop {
            let v: serde_json::Value = serde_json::from_slice(&body.frame().await.unwrap().unwrap().into_data().unwrap()).unwrap();
            assert_ne!(v["text"], "had");
            if v["text"] == "missed" {
                break;
            }
        }
    }
}
