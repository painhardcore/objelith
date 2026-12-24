//! `objelith bench`: built-in SigV4 S3 benchmark tool shipping inside the single binary for all
//! supported platforms. Reuses `import`'s HTTP/1.1 keep-alive SigV4 client with zero extra
//! dependencies.

use std::{
    error::Error,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, header};

use crate::{
    auth::Credentials,
    import::{Conn, Server, empty, full},
};

type Res<T> = Result<T, Box<dyn Error + Send + Sync>>;

const USAGE: &str = "usage: objelith bench <endpoint> [--op all|put|get|head|list|mixed] [--bucket <name>] [--size <bytes|4k|64k|1m|8m>] [--objects <n>] [--concurrency <n>] [--duration <secs|5s>] [--warmup <secs|1s>] [--region <name>] [--access-key <key>] [--secret-key <key>] [--cleanup]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    All,
    Put,
    Get,
    Head,
    List,
    Mixed,
}

impl Op {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "all" => Ok(Op::All),
            "put" => Ok(Op::Put),
            "get" => Ok(Op::Get),
            "head" => Ok(Op::Head),
            "list" => Ok(Op::List),
            "mixed" => Ok(Op::Mixed),
            other => Err(format!("unknown --op '{other}' (expected all, put, get, head, list, or mixed)")),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Op::All => "all",
            Op::Put => "put",
            Op::Get => "get",
            Op::Head => "head",
            Op::List => "list",
            Op::Mixed => "mixed",
        }
    }
}

struct Config {
    endpoint: String,
    op: Op,
    bucket: String,
    prefix: String,
    size: usize,
    objects: usize,
    concurrency: usize,
    duration: Duration,
    warmup: Duration,
    region: String,
    access_key: String,
    secret_key: String,
    cleanup: bool,
}

fn parse_size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty size".into());
    }
    let lower = s.to_ascii_lowercase();
    let (num, mult): (&str, usize) = if let Some(n) = lower.strip_suffix("gib").or_else(|| lower.strip_suffix('g')) {
        (n, 1 << 30)
    } else if let Some(n) = lower.strip_suffix("mib").or_else(|| lower.strip_suffix('m')) {
        (n, 1 << 20)
    } else if let Some(n) = lower.strip_suffix("kib").or_else(|| lower.strip_suffix('k')) {
        (n, 1 << 10)
    } else if let Some(n) = lower.strip_suffix('b') {
        (n, 1)
    } else {
        (lower.as_str(), 1)
    };
    let n: usize = num.trim().parse().map_err(|_| format!("invalid size '{s}'"))?;
    n.checked_mul(mult).ok_or_else(|| format!("size '{s}' overflows"))
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    if let Some(ms) = s.strip_suffix("ms") {
        let v: u64 = ms.trim().parse().map_err(|_| format!("invalid duration '{s}'"))?;
        Ok(Duration::from_millis(v))
    } else if let Some(secs) = s.strip_suffix('s') {
        let v: u64 = secs.trim().parse().map_err(|_| format!("invalid duration '{s}'"))?;
        Ok(Duration::from_secs(v))
    } else if let Some(mins) = s.strip_suffix('m') {
        let v: u64 = mins.trim().parse().map_err(|_| format!("invalid duration '{s}'"))?;
        Ok(Duration::from_secs(v.saturating_mul(60)))
    } else {
        let v: u64 = s.parse().map_err(|_| format!("invalid duration '{s}'"))?;
        Ok(Duration::from_secs(v))
    }
}

fn parse_args(args: &[String]) -> Result<Config, String> {
    if args.is_empty() || args.iter().any(|a| a == "-h" || a == "--help") {
        return Err(USAGE.into());
    }
    let mut cfg = Config {
        endpoint: String::new(),
        op: Op::All,
        bucket: "objelith-bench".into(),
        prefix: "bench-".into(),
        size: 64 << 10,
        objects: 128,
        concurrency: 16,
        duration: Duration::from_secs(5),
        warmup: Duration::from_secs(1),
        region: std::env::var("OBJELITH_REGION").unwrap_or_else(|_| "us-east-1".into()),
        access_key: std::env::var("OBJELITH_ACCESS_KEY").unwrap_or_default(),
        secret_key: std::env::var("OBJELITH_SECRET_KEY").unwrap_or_default(),
        cleanup: false,
    };
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        let next = |i: &mut usize, flag: &str| -> Result<&str, String> {
            *i += 1;
            args.get(*i).map(String::as_str).ok_or_else(|| format!("{flag} requires a value"))
        };
        match a {
            "--op" => cfg.op = Op::parse(next(&mut i, "--op")?)?,
            "--bucket" => cfg.bucket = next(&mut i, "--bucket")?.to_owned(),
            "--prefix" => cfg.prefix = next(&mut i, "--prefix")?.to_owned(),
            "--size" => cfg.size = parse_size(next(&mut i, "--size")?)?,
            "--objects" => cfg.objects = next(&mut i, "--objects")?.parse().map_err(|_| "invalid --objects")?,
            "--concurrency" | "-c" => cfg.concurrency = next(&mut i, "--concurrency")?.parse().map_err(|_| "invalid --concurrency")?,
            "--duration" | "-d" => cfg.duration = parse_duration(next(&mut i, "--duration")?)?,
            "--warmup" => cfg.warmup = parse_duration(next(&mut i, "--warmup")?)?,
            "--region" => cfg.region = next(&mut i, "--region")?.to_owned(),
            "--access-key" => cfg.access_key = next(&mut i, "--access-key")?.to_owned(),
            "--secret-key" => cfg.secret_key = next(&mut i, "--secret-key")?.to_owned(),
            "--cleanup" => cfg.cleanup = true,
            _ if a.starts_with('-') => return Err(format!("unknown flag '{a}'\n{USAGE}")),
            _ if cfg.endpoint.is_empty() => cfg.endpoint = a.to_owned(),
            _ => return Err(format!("unexpected argument '{a}'\n{USAGE}")),
        }
        i += 1;
    }
    if cfg.endpoint.is_empty() {
        return Err(USAGE.into());
    }
    if cfg.access_key.is_empty() || cfg.secret_key.is_empty() {
        return Err("set OBJELITH_ACCESS_KEY and OBJELITH_SECRET_KEY or pass --access-key and --secret-key".into());
    }
    if cfg.objects == 0 || cfg.concurrency == 0 {
        return Err("--objects and --concurrency must be at least 1".into());
    }
    Ok(cfg)
}

fn payload_bytes(size: usize) -> Bytes {
    let mut buf = vec![0u8; size];
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    for chunk in buf.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let bytes = state.to_le_bytes();
        chunk.copy_from_slice(&bytes[..chunk.len()]);
    }
    Bytes::from(buf)
}

fn percentile(sorted: &[u64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)] as f64 / 1000.0
}

/// Creates `bucket` unless it exists; whether it did.
async fn ensure_bucket(server: &Arc<Server>, bucket: &str) -> Res<bool> {
    let mut conn = Conn::new(server);
    // Some servers answer 200 to creating a bucket the caller already owns.
    if conn.send(Method::HEAD, bucket, "", &[], HeaderMap::new(), empty()).await.is_ok() {
        return Ok(false);
    }
    match conn.send(Method::PUT, bucket, "", &[], HeaderMap::new(), empty()).await {
        Ok(res) => {
            res.into_body().collect().await?;
            Ok(true)
        }
        Err(e) if e.to_string().contains("409") || e.to_string().contains("BucketAlreadyOwnedByYou") => Ok(false),
        Err(e) => Err(e),
    }
}

async fn populate(server: &Arc<Server>, cfg: &Config, payload: &Bytes) -> Res<()> {
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(cfg.concurrency);
    for _ in 0..cfg.concurrency.min(cfg.objects) {
        let (server, next, bucket, prefix, payload, total) = (server.clone(), next.clone(), cfg.bucket.clone(), cfg.prefix.clone(), payload.clone(), cfg.objects as u64);
        tasks.push(tokio::spawn(async move {
            let mut conn = Conn::new(&server);
            loop {
                let i = next.fetch_add(1, Relaxed);
                if i >= total {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(());
                }
                let key = format!("{prefix}{i:06}");
                let mut h = HeaderMap::new();
                h.insert(header::CONTENT_LENGTH, payload.len().into());
                let res = conn.send(Method::PUT, &bucket, &key, &[], h, full(payload.clone())).await?;
                let _ = res.into_body().collect().await?;
            }
        }));
    }
    for t in tasks {
        t.await??;
    }
    Ok(())
}

/// Deletes the benchmark's objects, and its bucket if this run created it.
async fn cleanup(server: &Arc<Server>, cfg: &Config, created: bool) -> Res<()> {
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(cfg.concurrency);
    for _ in 0..cfg.concurrency.min(cfg.objects) {
        let (server, next, bucket, prefix, total) = (server.clone(), next.clone(), cfg.bucket.clone(), cfg.prefix.clone(), cfg.objects as u64);
        tasks.push(tokio::spawn(async move {
            let mut conn = Conn::new(&server);
            loop {
                let i = next.fetch_add(1, Relaxed);
                if i >= total {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(());
                }
                let key = format!("{prefix}{i:06}");
                conn.send(Method::DELETE, &bucket, &key, &[], HeaderMap::new(), empty()).await?.into_body().collect().await?;
            }
        }));
    }
    for t in tasks {
        t.await??;
    }
    if created {
        Conn::new(server).send(Method::DELETE, &cfg.bucket, "", &[], HeaderMap::new(), empty()).await?;
    }
    Ok(())
}

async fn run_one(server: &Arc<Server>, cfg: &Config, op: Op, payload: &Bytes) -> Res<u64> {
    let total_ops = Arc::new(AtomicU64::new(0));
    let total_bytes = Arc::new(AtomicU64::new(0));
    let total_errs = Arc::new(AtomicU64::new(0));
    let first_err = Arc::new(OnceLock::new());
    let keys: Arc<Vec<String>> = Arc::new((0..cfg.objects).map(|i| format!("{}{i:06}", cfg.prefix)).collect());

    let mut tasks = Vec::with_capacity(cfg.concurrency);
    let from = Instant::now() + cfg.warmup;
    let until = from + cfg.duration;
    for worker in 0..cfg.concurrency {
        let (server, total_ops, total_bytes, total_errs, first_err, keys, bucket, prefix, payload) = (
            server.clone(),
            total_ops.clone(),
            total_bytes.clone(),
            total_errs.clone(),
            first_err.clone(),
            keys.clone(),
            cfg.bucket.clone(),
            cfg.prefix.clone(),
            payload.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let mut conn = Conn::new(&server);
            let mut lats = Vec::<u64>::with_capacity(4096);
            let mut seq: u64 = worker as u64 * 1_000_003;
            while Instant::now() < until {
                let idx = (seq as usize) % keys.len();
                let key = &keys[idx];
                let step = match op {
                    Op::Mixed => match seq % 10 {
                        0..=6 => Op::Get,
                        7..=8 => Op::Put,
                        _ => Op::Head,
                    },
                    other => other,
                };
                seq = seq.wrapping_add(1);
                let t0 = Instant::now();
                let res: Res<u64> = async {
                    match step {
                        Op::Get => {
                            let res = conn.send(Method::GET, &bucket, key, &[], HeaderMap::new(), empty()).await?;
                            Ok(res.into_body().collect().await?.to_bytes().len() as u64)
                        }
                        Op::Head => {
                            let res = conn.send(Method::HEAD, &bucket, key, &[], HeaderMap::new(), empty()).await?;
                            let _ = res.into_body().collect().await?;
                            Ok(0)
                        }
                        Op::Put => {
                            let mut h = HeaderMap::new();
                            h.insert(header::CONTENT_LENGTH, payload.len().into());
                            let res = conn.send(Method::PUT, &bucket, key, &[], h, full(payload.clone())).await?;
                            let _ = res.into_body().collect().await?;
                            Ok(payload.len() as u64)
                        }
                        Op::List => {
                            let q = [("list-type", "2".to_owned()), ("prefix", prefix.clone()), ("max-keys", "1000".to_owned())];
                            let res = conn.send(Method::GET, &bucket, "", &q, HeaderMap::new(), empty()).await?;
                            Ok(res.into_body().collect().await?.to_bytes().len() as u64)
                        }
                        Op::All | Op::Mixed => unreachable!(),
                    }
                }
                .await;
                let done = Instant::now();
                if done >= from {
                    match res {
                        // Still under way at the deadline, so not part of what was measured.
                        Ok(_) if done > until => {}
                        Ok(bytes) => {
                            total_ops.fetch_add(1, Relaxed);
                            total_bytes.fetch_add(bytes, Relaxed);
                            if lats.len() < 100_000 {
                                lats.push((done - t0).as_micros() as u64);
                            }
                        }
                        Err(e) => {
                            total_errs.fetch_add(1, Relaxed);
                            first_err.get_or_init(|| e.to_string());
                        }
                    }
                }
            }
            lats
        }));
    }

    let mut all_lats = Vec::new();
    for t in tasks {
        all_lats.extend(t.await?);
    }
    all_lats.sort_unstable();
    let ops = total_ops.load(Relaxed);
    let bytes = total_bytes.load(Relaxed);
    let errs = total_errs.load(Relaxed);
    let elapsed = cfg.duration.as_secs_f64();
    let ops_sec = ops as f64 / elapsed;
    let mib_sec = (bytes as f64 / (1024.0 * 1024.0)) / elapsed;
    let reported_size = if op == Op::List { 0 } else { cfg.size };
    println!(
        "op={:<5} size={:<8} c={:<3} ops={:>9.1}/s mib={:>8.2}/s errs={:<4} p50={:>7.3}ms p95={:>7.3}ms p99={:>7.3}ms n={}",
        op.name(),
        reported_size,
        cfg.concurrency,
        ops_sec,
        mib_sec,
        errs,
        percentile(&all_lats, 0.50),
        percentile(&all_lats, 0.95),
        percentile(&all_lats, 0.99),
        ops,
    );
    if let Some(e) = first_err.get() {
        eprintln!("op={}: the first of {errs} failed requests: {e}", op.name());
    }
    Ok(errs)
}

pub async fn run(args: &[String]) -> Res<()> {
    let cfg = parse_args(args).map_err(|e| -> Box<dyn Error + Send + Sync> { e.into() })?;
    let creds = Credentials { access_key: cfg.access_key.clone(), secret_key: cfg.secret_key.clone() };
    let server = Arc::new(Server::new(&cfg.endpoint, creds, &cfg.region)?);
    let payload = payload_bytes(cfg.size);

    let created = ensure_bucket(&server, &cfg.bucket).await?;
    if !matches!(cfg.op, Op::Put) {
        populate(&server, &cfg, &payload).await?;
    }

    let single = [cfg.op];
    let ops: &[Op] = match cfg.op {
        Op::All => &[Op::Head, Op::Get, Op::Put, Op::List, Op::Mixed],
        _ => &single,
    };
    let mut errs = 0u64;
    for &op in ops {
        errs += run_one(&server, &cfg, op, &payload).await?;
    }
    if cfg.cleanup {
        cleanup(&server, &cfg, created).await?;
    }
    if errs > 0 {
        return Err(format!("benchmark completed with {errs} failed requests").into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_sizes_and_durations() {
        assert_eq!(parse_size("4096").unwrap(), 4096);
        assert_eq!(parse_size("64k").unwrap(), 65_536);
        assert_eq!(parse_size("1MiB").unwrap(), 1_048_576);
        assert_eq!(parse_size("8M").unwrap(), 8_388_608);
        assert_eq!(parse_size("1G").unwrap(), 1_073_741_824);
        assert!(parse_size("").is_err());
        assert!(parse_size("abc").is_err());

        assert_eq!(parse_duration("5").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        assert!(parse_duration("bad").is_err());

        assert_eq!(percentile(&[], 0.50), 0.0);
        assert_eq!(percentile(&[1000, 2000, 3000, 4000, 5000], 0.50), 3.0);
        assert_eq!(percentile(&[1000, 2000, 3000, 4000, 5000], 0.99), 5.0);
    }

    #[test]
    fn parses_cli_flags() {
        let args: Vec<String> = [
            "http://127.0.0.1:9000",
            "--op", "mixed",
            "--bucket", "b1",
            "--size", "128k",
            "--objects", "32",
            "--concurrency", "4",
            "--duration", "2s",
            "--warmup", "500ms",
            "--access-key", "ak",
            "--secret-key", "sk",
            "--cleanup",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let cfg = parse_args(&args).unwrap();
        assert_eq!(cfg.endpoint, "http://127.0.0.1:9000");
        assert_eq!(cfg.op, Op::Mixed);
        assert_eq!(cfg.bucket, "b1");
        assert_eq!(cfg.size, 128 << 10);
        assert_eq!(cfg.objects, 32);
        assert_eq!(cfg.concurrency, 4);
        assert_eq!(cfg.duration, Duration::from_secs(2));
        assert_eq!(cfg.warmup, Duration::from_millis(500));
        assert!(cfg.cleanup);
    }
}
