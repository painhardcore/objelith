//! CPU profiles of this node: samples every thread's stack 99 times a second for a while, then
//! reports the functions that held the CPU and a flame graph of the stacks: none without samples.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use hyper::StatusCode;
use serde_json::{Value, json};

use crate::s3::S3Error;

const HZ: i32 = 99;

/// Profiles for `seconds`; one profile runs at a time.
pub fn record(seconds: u64) -> Result<Value, S3Error> {
    let guard = pprof::ProfilerGuardBuilder::default()
        .frequency(HZ)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()
        .map_err(|_| S3Error::new(StatusCode::CONFLICT, "ProfileRunning", "Another CPU profile is running on this node: wait for it to end"))?;
    std::thread::sleep(Duration::from_secs(seconds));
    let report = guard.report().build().map_err(|e| S3Error::internal(format!("building the CPU profile: {e}")))?;
    drop(guard);
    // Self: samples whose innermost frame is the function. Total: samples it is anywhere in.
    let (mut own, mut total, mut samples) = (HashMap::<String, i64>::new(), HashMap::<String, i64>::new(), 0i64);
    for (frames, n) in &report.data {
        let n = *n as i64;
        samples += n;
        let names: Vec<String> = frames.frames.iter().flatten().map(|s| short(&s.name())).collect();
        if let Some(leaf) = names.first() {
            *own.entry(leaf.clone()).or_default() += n;
        }
        for name in names.iter().collect::<HashSet<_>>() {
            *total.entry(name.clone()).or_default() += n;
        }
    }
    let mut top: Vec<_> = own.into_iter().collect();
    top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let top: Vec<Value> = top.into_iter().take(40).map(|(f, n)| json!({"function": f, "self": n, "total": total[&f]})).collect();
    let flamegraph = if samples > 0 {
        let mut svg = Vec::new();
        report.flamegraph(&mut svg).map_err(|e| S3Error::internal(format!("drawing the flame graph: {e}")))?;
        Some(String::from_utf8(svg).map_err(|e| S3Error::internal(format!("the flame graph is not UTF-8: {e}")))?)
    } else {
        None
    };
    Ok(json!({"seconds": seconds, "hz": HZ, "samples": samples, "top": top, "flamegraph": flamegraph}))
}

/// A demangled name without its hash suffix (`::h0123456789abcdef`).
fn short(name: &str) -> String {
    match name.rsplit_once("::h") {
        Some((head, hash)) if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) => head.to_owned(),
        _ => name.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_profile_samples_a_busy_thread() {
        use std::sync::atomic::{AtomicBool, Ordering};
        static STOP: AtomicBool = AtomicBool::new(false);
        // Arithmetic only: samples in the clock's vdso code are dropped.
        let busy = std::thread::spawn(|| {
            let mut x = 0u64;
            while !STOP.load(Ordering::Relaxed) {
                for _ in 0..10_000 {
                    x = std::hint::black_box(x.wrapping_mul(6364136223846793005).wrapping_add(1));
                }
            }
            x
        });
        let p = record(1).unwrap();
        STOP.store(true, Ordering::Relaxed);
        busy.join().unwrap();
        assert!(p["samples"].as_i64().unwrap() > 20, "{}", p["samples"]);
        assert!(p["flamegraph"].as_str().unwrap().contains("<svg"));
        assert_eq!(short("objelith::store::Store::get::h0123456789abcdef"), "objelith::store::Store::get");
    }
}
