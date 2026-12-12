//! Rate limits on buckets, access keys and unsigned clients: requests a second, of every kind or
//! of one (reads are GET and HEAD, writes the rest; listings and deletes count again on their
//! own), and bytes read and written a second. Each node counts the requests it serves. A request
//! over any limit gets 503 SlowDown with a Retry-After. Bytes count when known: an upload's
//! before it runs, a download's once answered, so a large transfer leaves a debt that later
//! requests wait out.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

use hyper::StatusCode;
use serde::{Deserialize, Serialize};

use crate::s3::S3Error;

/// Limits besides the request rate, each a second.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub struct Limits {
    #[serde(default)]
    pub reads: Option<u32>,
    #[serde(default)]
    pub writes: Option<u32>,
    #[serde(default)]
    pub lists: Option<u32>,
    #[serde(default)]
    pub deletes: Option<u32>,
    #[serde(default)]
    pub read_bytes: Option<u64>,
    #[serde(default)]
    pub write_bytes: Option<u64>,
}

/// What a request is, as the limits count it.
pub struct Op {
    pub read: bool,
    pub list: bool,
    pub delete: bool,
    /// The bytes an upload sends.
    pub bytes_in: u64,
}

/// Requests answered 503 SlowDown by a rate limit.
pub static LIMITED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
struct Allowance {
    left: f64,
    at: Instant,
    rate: f64,
}

impl Allowance {
    fn refill(slot: &mut Option<Allowance>, rate: f64, now: Instant) -> &mut Allowance {
        let a = slot.get_or_insert(Allowance { left: rate, at: now, rate });
        a.left = (a.left + now.duration_since(a.at).as_secs_f64() * rate).min(rate);
        (a.at, a.rate) = (now, rate);
        a
    }

    fn full(&self, now: Instant) -> bool {
        self.left + now.duration_since(self.at).as_secs_f64() * self.rate >= self.rate
    }
}

/// What a request takes from one limit, and what must be left for it to pass: a whole turn for a
/// count, only no debt for bytes, as one transfer may be more than a second's worth.
#[derive(Clone, Copy)]
struct Charge {
    rate: f64,
    cost: f64,
    need: f64,
}

/// The allowance slots, in the order `admit` counts them.
const READ_BYTES: usize = 5;

static LEFT: LazyLock<Mutex<HashMap<String, [Option<Allowance>; 7]>>> = LazyLock::new(Default::default);

const EVICT_FULL_PAST: usize = 100_000;

/// A default request rate, from the general setting `name`.
pub fn default(name: &str) -> Option<u32> {
    crate::settings::var(name)?.parse::<f64>().ok().map(|n| n.ceil() as u32)
}

/// Lets a request through `subject`'s limits, charging them, or says when to retry.
pub fn admit(subject: &str, requests: Option<u32>, l: &Limits, op: &Op) -> Result<(), S3Error> {
    let count = |rate: Option<u32>, applies: bool| rate.filter(|_| applies).map(|r| Charge { rate: f64::from(r), cost: 1.0, need: 1.0 });
    let bytes = |rate: Option<u64>, applies: bool, n: u64| rate.filter(|_| applies).map(|r| Charge { rate: r as f64, cost: n as f64, need: 0.0 });
    let counted = [
        count(requests, true),
        count(l.reads, op.read),
        count(l.writes, !op.read),
        count(l.lists, op.list),
        count(l.deletes, op.delete),
        bytes(l.read_bytes, op.read, 0),
        bytes(l.write_bytes, !op.read, op.bytes_in),
    ];
    if counted.iter().all(Option::is_none) {
        return Ok(());
    }
    let now = Instant::now();
    let mut subjects = LEFT.lock().expect("rate limit lock");
    if !subjects.contains_key(subject) {
        if subjects.len() > EVICT_FULL_PAST {
            subjects.retain(|_, slots| slots.iter().flatten().any(|a| !a.full(now)));
        }
        subjects.insert(subject.to_owned(), [None; 7]);
    }
    let slots = subjects.get_mut(subject).expect("inserted above");
    let mut wait = 0f64;
    for (slot, c) in slots.iter_mut().zip(counted) {
        let Some(c) = c else { continue };
        let a = Allowance::refill(slot, c.rate, now);
        if a.left < c.need {
            wait = wait.max((c.need - a.left) / c.rate);
        }
    }
    if wait > 0.0 {
        LIMITED.fetch_add(1, Ordering::Relaxed);
        return Err(S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "SlowDown", "Please reduce your request rate.").with_header("retry-after", format!("{}", wait.ceil().max(1.0))));
    }
    for (slot, c) in slots.iter_mut().zip(counted) {
        if let (Some(a), Some(c)) = (slot, c) {
            a.left -= c.cost;
        }
    }
    Ok(())
}

/// Charges a download's `bytes` to `subject`'s read limit, once its length is known.
pub fn charge_read(subject: &str, l: &Limits, bytes: u64) {
    let Some(rate) = l.read_bytes else { return };
    let now = Instant::now();
    let mut subjects = LEFT.lock().expect("rate limit lock");
    if let Some(slots) = subjects.get_mut(subject) {
        Allowance::refill(&mut slots[READ_BYTES], rate as f64, now).left -= bytes as f64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(read: bool, bytes_in: u64) -> Op {
        Op { read, list: false, delete: false, bytes_in }
    }

    #[test]
    fn reads_and_writes_count_apart() {
        let l = Limits { reads: Some(2), writes: Some(1), ..Default::default() };
        assert!(admit("t1", None, &l, &op(true, 0)).is_ok());
        assert!(admit("t1", None, &l, &op(true, 0)).is_ok());
        assert_eq!(admit("t1", None, &l, &op(true, 0)).unwrap_err().code, "SlowDown");
        assert!(admit("t1", None, &l, &op(false, 0)).is_ok());
        assert!(admit("t1", None, &l, &op(false, 0)).is_err());
    }

    #[test]
    fn bytes_leave_a_debt_to_wait_out() {
        let l = Limits { write_bytes: Some(1000), read_bytes: Some(1000), ..Default::default() };
        assert!(admit("t2", None, &l, &op(false, 5000)).is_ok());
        let e = admit("t2", None, &l, &op(false, 1)).unwrap_err();
        assert_eq!(e.code, "SlowDown");
        assert!(admit("t2", None, &l, &op(true, 0)).is_ok());
        charge_read("t2", &l, 3000);
        assert!(admit("t2", None, &l, &op(true, 0)).is_err());
    }
}
