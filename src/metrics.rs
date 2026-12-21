//! Prometheus metrics, served at `/_metrics` (an underscore cannot start a bucket name, so the
//! path never shadows a bucket) in the text exposition format. With `OBJELITH_METRICS_TOKEN`
//! set, scrapers must send it as a bearer token.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Write,
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Upper bounds of the request latency histogram, in seconds.
const BOUNDS: [f64; 12] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0];

pub static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::default);

/// How often each node samples the console's graphs, and how many samples it keeps: the three
/// minutes a graph shows, so a graph opened later starts full, as the log does.
const EVERY: Duration = Duration::from_secs(3);
const KEEP: usize = 60;

/// One sample: rates over the 3 seconds before it, and the latency histogram of the requests in them.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Point {
    requests: f64,
    received: f64,
    sent: f64,
    client_errors: f64,
    server_errors: f64,
    count: u64,
    buckets: [u64; BOUNDS.len()],
}

static HISTORY: Mutex<VecDeque<Point>> = Mutex::new(VecDeque::new());

/// S3 request counters, the console's own admin requests left out.
#[derive(Clone, Copy, Default)]
struct Totals {
    requests: u64,
    client_errors: u64,
    server_errors: u64,
    buckets: [u64; BOUNDS.len()],
    received: u64,
    sent: u64,
}

#[derive(Default)]
struct Latency {
    codes: BTreeMap<u16, u64>,
    sum: f64,
    /// Requests at or under each bound; the count covers the rest.
    buckets: [u64; BOUNDS.len()],
}

#[derive(Default)]
pub struct Metrics {
    /// By (API, method).
    requests: Mutex<BTreeMap<(&'static str, &'static str), Latency>>,
    pub received_bytes: AtomicU64,
    pub sent_bytes: AtomicU64,
    pub commit_batches: AtomicU64,
    pub commit_ops: AtomicU64,
    pub shards_rebuilt: AtomicU64,
    pub blobs_beyond_repair: AtomicU64,
    pub scrubs: AtomicU64,
}

impl Metrics {
    /// Counts a request answered with `code` after `took` (to the response head).
    pub fn request(&self, api: &'static str, method: &'static str, code: u16, took: Duration) {
        let secs = took.as_secs_f64();
        let mut all = self.requests.lock().expect("metrics lock");
        let l = all.entry((api, method)).or_default();
        *l.codes.entry(code).or_default() += 1;
        l.sum += secs;
        for (i, b) in BOUNDS.iter().enumerate() {
            if secs <= *b {
                l.buckets[i] += 1;
            }
        }
    }

    fn totals(&self) -> Totals {
        let mut t = Totals { received: self.received_bytes.load(Ordering::Relaxed), sent: self.sent_bytes.load(Ordering::Relaxed), ..Totals::default() };
        for (_, l) in self.requests.lock().expect("metrics lock").iter().filter(|((api, _), _)| *api != "Admin") {
            for (code, n) in &l.codes {
                t.requests += n;
                match code / 100 {
                    4 => t.client_errors += n,
                    5 => t.server_errors += n,
                    _ => {}
                }
            }
            for (sum, n) in t.buckets.iter_mut().zip(l.buckets) {
                *sum += n;
            }
        }
        t
    }

    /// The exposition text. `gauges` are (name, help, labels, value) for state read elsewhere.
    pub fn render(&self, gauges: &[(&str, &str, String, f64)]) -> String {
        let mut out = String::new();
        let counter = |out: &mut String, name: &str, help: &str, v: &AtomicU64| {
            let _ = write!(out, "# HELP objelith_{name} {help}\n# TYPE objelith_{name} counter\nobjelith_{name} {}\n", v.load(Ordering::Relaxed));
        };
        counter(&mut out, "received_bytes_total", "Request body bytes, by Content-Length.", &self.received_bytes);
        counter(&mut out, "sent_bytes_total", "Response body bytes, by Content-Length.", &self.sent_bytes);
        counter(&mut out, "commit_batches_total", "Batches of metadata changes committed: on a single node, one log fsync per disk each.", &self.commit_batches);
        counter(&mut out, "commit_ops_total", "Metadata changes committed.", &self.commit_ops);
        counter(&mut out, "shards_rebuilt_total", "Erasure-coded shards rebuilt by healing and scrubbing.", &self.shards_rebuilt);
        counter(&mut out, "blobs_beyond_repair_total", "Blobs healing or scrubbing found too damaged to rebuild.", &self.blobs_beyond_repair);
        counter(&mut out, "scrubs_total", "Completed scrubs.", &self.scrubs);
        counter(&mut out, "read_events_dropped_total", "Records of reads (s3:ObjectAccessed) dropped: 100,000 were already waiting, or queueing them failed.", &crate::notify::READS_DROPPED);
        counter(&mut out, "requests_rate_limited_total", "S3 requests answered 503 SlowDown by a rate limit.", &crate::rate::LIMITED);
        counter(&mut out, "requests_throttled_total", "S3 requests answered 503 SlowDown by the OBJELITH_MAX_REQUESTS limit.", &crate::s3::THROTTLED);
        counter(&mut out, "audit_dropped_total", "Audit records dropped: their webhook or bucket fell 10,000 records behind, or the bucket refused them.", &crate::audit::DROPPED);
        counter(&mut out, "access_log_dropped_total", "Server access log records dropped: their target bucket refused them, or 64 MiB were already waiting.", &crate::logging::DROPPED);
        // A family's samples go together under one HELP and TYPE, or Prometheus refuses the
        // page; the gauges interleave families, as each pool's shards and each bucket's usage do.
        let mut families: Vec<(&str, &str)> = Vec::new();
        for (name, help, ..) in gauges {
            if !families.iter().any(|(n, _)| n == name) {
                families.push((name, help));
            }
        }
        for (family, help) in families {
            let _ = write!(out, "# HELP objelith_{family} {help}\n# TYPE objelith_{family} gauge\n");
            for (_, _, labels, value) in gauges.iter().filter(|g| g.0 == family) {
                let _ = writeln!(out, "objelith_{family}{labels} {value}");
            }
        }
        let all = self.requests.lock().expect("metrics lock");
        out += "# HELP objelith_requests_total S3 requests by API, method and status code.\n# TYPE objelith_requests_total counter\n";
        for ((api, method), l) in all.iter() {
            for (code, n) in &l.codes {
                let _ = writeln!(out, "objelith_requests_total{{api=\"{api}\",method=\"{method}\",code=\"{code}\"}} {n}");
            }
        }
        out += "# HELP objelith_request_duration_seconds Time to the response head.\n# TYPE objelith_request_duration_seconds histogram\n";
        for ((api, method), l) in all.iter() {
            let labels = format!("api=\"{api}\",method=\"{method}\"");
            let count: u64 = l.codes.values().sum();
            for (b, n) in BOUNDS.iter().zip(l.buckets) {
                let _ = writeln!(out, "objelith_request_duration_seconds_bucket{{{labels},le=\"{b}\"}} {n}");
            }
            let _ = writeln!(out, "objelith_request_duration_seconds_bucket{{{labels},le=\"+Inf\"}} {count}");
            let _ = writeln!(out, "objelith_request_duration_seconds_sum{{{labels}}} {}", l.sum);
            let _ = writeln!(out, "objelith_request_duration_seconds_count{{{labels}}} {count}");
        }
        out
    }
}

/// Samples the graphs' numbers every 3 seconds, for as long as the server runs.
pub async fn sample() {
    let mut tick = tokio::time::interval(EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    let (mut before, mut at) = (METRICS.totals(), Instant::now());
    loop {
        tick.tick().await;
        let (now, now_at) = (METRICS.totals(), Instant::now());
        let secs = (now_at - at).as_secs_f64();
        let rate = |f: fn(&Totals) -> u64| (f(&now) - f(&before)) as f64 / secs;
        let point = Point {
            requests: rate(|t| t.requests),
            received: rate(|t| t.received),
            sent: rate(|t| t.sent),
            client_errors: rate(|t| t.client_errors),
            server_errors: rate(|t| t.server_errors),
            count: now.requests - before.requests,
            buckets: std::array::from_fn(|i| now.buckets[i] - before.buckets[i]),
        };
        let mut history = HISTORY.lock().expect("history lock");
        if history.len() == KEEP {
            history.pop_front();
        }
        history.push_back(point);
        drop(history);
        (before, at) = (now, now_at);
    }
}

/// The samples kept, oldest first.
pub fn history() -> Vec<Point> {
    HISTORY.lock().expect("history lock").iter().cloned().collect()
}

pub fn sum_from_newest(nodes: Vec<Vec<Point>>) -> Vec<Point> {
    let mut all = vec![Point::default(); nodes.iter().map(Vec::len).max().unwrap_or(0)];
    for node in nodes {
        for (a, p) in all.iter_mut().rev().zip(node.into_iter().rev()) {
            a.requests += p.requests;
            a.received += p.received;
            a.sent += p.sent;
            a.client_errors += p.client_errors;
            a.server_errors += p.server_errors;
            a.count += p.count;
            for (sum, n) in a.buckets.iter_mut().zip(p.buckets) {
                *sum += n;
            }
        }
    }
    all
}

pub fn graph_lines(points: &[Point]) -> Value {
    let series = |f: fn(&Point) -> Option<f64>| points.iter().map(f).collect::<Vec<_>>();
    json!({
        "requests": series(|p| Some(p.requests)),
        "received": series(|p| Some(p.received)),
        "sent": series(|p| Some(p.sent)),
        "client_errors": series(|p| Some(p.client_errors)),
        "server_errors": series(|p| Some(p.server_errors)),
        "p50": series(|p| quantile(0.5, &p.buckets, p.count)),
        "p99": series(|p| quantile(0.99, &p.buckets, p.count)),
    })
}

/// The `q` quantile of `count` requests from their histogram buckets, interpolated within the
/// bucket it falls in, as Prometheus's histogram_quantile does; none without requests.
fn quantile(q: f64, buckets: &[u64], count: u64) -> Option<f64> {
    if count == 0 {
        return None;
    }
    let rank = q * count as f64;
    let (mut lower, mut below) = (0.0, 0.0);
    for (le, n) in BOUNDS.iter().zip(buckets) {
        let n = *n as f64;
        if n >= rank {
            return Some(lower + (le - lower) * ((rank - below) / (n - below).max(1e-9)));
        }
        (lower, below) = (*le, n);
    }
    Some(lower)
}

pub fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_counters_and_histograms() {
        let m = Metrics::default();
        m.request("GetObject", "GET", 200, Duration::from_millis(3));
        m.request("GetObject", "GET", 404, Duration::from_secs(20));
        m.received_bytes.fetch_add(5, Ordering::Relaxed);
        let text = m.render(&[("disk_online", "Whether a disk is online.", format!("{{disk=\"{}\"}}", escape_label("/d\"1")), 1.0)]);
        for line in [
            "objelith_received_bytes_total 5",
            r#"objelith_disk_online{disk="/d\"1"} 1"#,
            r#"objelith_requests_total{api="GetObject",method="GET",code="404"} 1"#,
            r#"objelith_request_duration_seconds_bucket{api="GetObject",method="GET",le="0.0025"} 0"#,
            r#"objelith_request_duration_seconds_bucket{api="GetObject",method="GET",le="0.005"} 1"#,
            r#"objelith_request_duration_seconds_bucket{api="GetObject",method="GET",le="+Inf"} 2"#,
            r#"objelith_request_duration_seconds_count{api="GetObject",method="GET"} 2"#,
        ] {
            assert!(text.lines().any(|l| l == line), "missing {line} in\n{text}");
        }
    }

    #[test]
    fn sums_nodes_from_their_newest_sample() {
        let point = |requests: f64, count, bucket: usize| Point { requests, count, buckets: std::array::from_fn(|i| if i >= bucket { count } else { 0 }), ..Point::default() };
        let (idle, nine_under_1_ms, one_over_1_s) = (point(5.0, 0, 0), point(3.0, 9, 0), point(1.0, 1, 10));
        let all = sum_from_newest(vec![vec![idle, nine_under_1_ms], vec![one_over_1_s]]);
        let s = graph_lines(&all);
        assert_eq!(s["requests"], json!([5.0, 4.0]));
        assert_eq!(s["p50"][0], Value::Null);
        assert!(s["p50"][1].as_f64().unwrap() < 0.001 && s["p99"][1].as_f64().unwrap() > 1.0, "{s}");
        assert!(sum_from_newest(Vec::new()).is_empty());
    }

    #[test]
    fn interpolates_quantiles_within_buckets() {
        let mut b = [0; BOUNDS.len()];
        assert_eq!(quantile(0.5, &b, 0), None);
        // 10 requests: 4 under 1 ms, all 10 under 2.5 ms.
        b[0] = 4;
        b[1..].fill(10);
        assert_eq!(quantile(0.2, &b, 10), Some(0.0005));
        assert!((quantile(0.7, &b, 10).unwrap() - 0.00175).abs() < 1e-12);
        // Past the last bound, the last bound is the best answer.
        assert_eq!(quantile(0.99, &[0; BOUNDS.len()], 3), Some(10.0));
    }

    #[test]
    fn keeps_each_gauge_family_together() {
        let g = |name, bucket: &str| (name, "Help.", format!("{{bucket=\"{bucket}\"}}"), 1.0);
        let text = Metrics::default().render(&[g("bucket_bytes", "a"), g("bucket_objects", "a"), g("bucket_bytes", "b"), g("bucket_objects", "b")]);
        assert_eq!(text.matches("# TYPE objelith_bucket_bytes gauge").count(), 1);
        let bytes: Vec<_> = text.lines().skip_while(|l| !l.starts_with("# TYPE objelith_bucket_bytes")).skip(1).take(2).collect();
        assert_eq!(bytes, [r#"objelith_bucket_bytes{bucket="a"} 1"#, r#"objelith_bucket_bytes{bucket="b"} 1"#]);
    }
}
