//! Prometheus metrics, served at `/_metrics` (an underscore cannot start a bucket name, so the
//! path never shadows a bucket) in the text exposition format. With `OBJELITH_METRICS_TOKEN`
//! set, scrapers must send it as a bearer token.

use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{
        LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

/// Upper bounds of the request latency histogram, in seconds.
const BOUNDS: [f64; 12] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0];

pub static METRICS: LazyLock<Metrics> = LazyLock::new(Metrics::default);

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
    fn keeps_each_gauge_family_together() {
        let g = |name, bucket: &str| (name, "Help.", format!("{{bucket=\"{bucket}\"}}"), 1.0);
        let text = Metrics::default().render(&[g("bucket_bytes", "a"), g("bucket_objects", "a"), g("bucket_bytes", "b"), g("bucket_objects", "b")]);
        assert_eq!(text.matches("# TYPE objelith_bucket_bytes gauge").count(), 1);
        let bytes: Vec<_> = text.lines().skip_while(|l| !l.starts_with("# TYPE objelith_bucket_bytes")).skip(1).take(2).collect();
        assert_eq!(bytes, [r#"objelith_bucket_bytes{bucket="a"} 1"#, r#"objelith_bucket_bytes{bucket="b"} 1"#]);
    }
}
