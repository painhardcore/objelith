//! Rate limits on buckets, access keys and unsigned clients: requests a second, of every kind or
//! of one (reads are GET and HEAD, writes the rest; listings and deletes count again on their
//! own), and bytes read and written a second. A request over any limit gets 503 SlowDown with a
//! Retry-After. In a cluster each node keeps every allowance and, every 100 ms, tells the other
//! nodes what it charged, so a limit holds across the nodes however clients spread over them,
//! within what a node admits in 100 ms. Bytes count when known: an upload's
//! before it runs, a download's once answered, so a large transfer leaves a debt that later
//! requests wait out.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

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

/// What a node charged each allowance of a subject, with the allowance's rate.
type Charges = [Option<(f64, f64)>; 7];

#[derive(Default)]
struct Allowances {
    left: HashMap<String, Slots>,
    /// Charges the other nodes have yet to hear of; `None` on a single node.
    untold: Option<HashMap<String, Charges>>,
}

static LEFT: LazyLock<Mutex<Allowances>> = LazyLock::new(Default::default);

const TELL_EVERY: Duration = Duration::from_millis(100);

const EVICT_FULL_PAST: usize = 100_000;

type Slots = [Option<Allowance>; 7];

fn slots<'a>(left: &'a mut HashMap<String, Slots>, subject: &str, now: Instant) -> &'a mut Slots {
    if !left.contains_key(subject) {
        if left.len() > EVICT_FULL_PAST {
            left.retain(|_, slots| slots.iter().flatten().any(|a| !a.full(now)));
        }
        left.insert(subject.to_owned(), [None; 7]);
    }
    left.get_mut(subject).expect("inserted above")
}

/// A default request rate, from the general setting `name`.
pub fn default(name: &str) -> Option<u32> {
    if let Some(cached) = crate::settings::cached_rate(name) {
        return cached;
    }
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
    let mut all = LEFT.lock().expect("rate limit lock");
    let Allowances { left, untold } = &mut *all;
    let slots = slots(left, subject, now);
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
    if let Some(untold) = untold {
        let charges = counted.map(|c| c.map(|c| (c.rate, c.cost)));
        match untold.get_mut(subject) {
            Some(told) => told.iter_mut().zip(charges).for_each(|(t, c)| add(t, c)),
            None => drop(untold.insert(subject.to_owned(), charges)),
        }
    }
    Ok(())
}

fn add(to: &mut Option<(f64, f64)>, charge: Option<(f64, f64)>) {
    if let Some((rate, cost)) = charge {
        to.get_or_insert((rate, 0.0)).1 += cost;
    }
}

/// Charges a download's `bytes` to `subject`'s read limit, once its length is known.
pub fn charge_read(subject: &str, l: &Limits, bytes: u64) {
    let Some(rate) = l.read_bytes else { return };
    let now = Instant::now();
    let mut all = LEFT.lock().expect("rate limit lock");
    let Allowances { left, untold } = &mut *all;
    if let Some(slots) = left.get_mut(subject) {
        Allowance::refill(&mut slots[READ_BYTES], rate as f64, now).left -= bytes as f64;
    }
    if let Some(untold) = untold {
        add(&mut untold.entry(subject.to_owned()).or_insert([None; 7])[READ_BYTES], Some((rate as f64, bytes as f64)));
    }
}

/// Charges what another node admitted.
pub fn charged_elsewhere(charges: HashMap<String, Charges>) {
    let now = Instant::now();
    let mut all = LEFT.lock().expect("rate limit lock");
    for (subject, charges) in charges {
        for (slot, (rate, cost)) in slots(&mut all.left, &subject, now).iter_mut().zip(charges).filter_map(|(s, c)| Some((s, c?))) {
            Allowance::refill(slot, rate, now).left -= cost;
        }
    }
}

/// Tells the other nodes of `node`'s cluster what this node charged, every [`TELL_EVERY`]. A
/// node still answering an earlier report misses this one.
pub async fn tell(node: std::sync::Arc<crate::cluster::Node>) {
    LEFT.lock().expect("rate limit lock").untold = Some(HashMap::new());
    let peers: Vec<_> = node.peers.iter().flatten().map(|p| (p.clone(), std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)))).collect();
    let failing = std::sync::Arc::new(Mutex::new(std::collections::HashSet::new()));
    let mut every = tokio::time::interval(TELL_EVERY);
    loop {
        every.tick().await;
        let charges = std::mem::take(LEFT.lock().expect("rate limit lock").untold.as_mut().expect("set above"));
        if charges.is_empty() {
            continue;
        }
        let body = crate::codec::encode(&charges);
        for (peer, busy) in &peers {
            if busy.swap(true, Ordering::Relaxed) {
                continue;
            }
            let (peer, busy, body, failing) = (peer.clone(), busy.clone(), body.clone(), failing.clone());
            tokio::spawn(async move {
                let sent = tokio::time::timeout(Duration::from_secs(1), peer.post("/_node/v1/rate", Default::default(), body)).await;
                let err = match sent {
                    Ok(Ok(r)) if r.status().is_success() => None,
                    Ok(Ok(r)) => Some(format!("it answered {}", r.status())),
                    Ok(Err(e)) => Some(e.to_string()),
                    Err(_) => Some("timed out".to_owned()),
                };
                let mut f = failing.lock().expect("failing peers lock");
                match err {
                    Some(e) if f.insert(peer.base.clone()) => warn!("rate limits: cannot tell node {} what this node admitted: {e}", peer.base),
                    None if f.remove(&peer.base) => info!("rate limits: node {} hears this node's charges again", peer.base),
                    _ => {}
                }
                busy.store(false, Ordering::Relaxed);
            });
        }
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
    fn what_other_nodes_charge_does_not_pile_up() {
        let paid: Charges = [Some((1.0, 0.0)), None, None, None, None, None, None];
        charged_elsewhere((0..2 * EVICT_FULL_PAST).map(|i| (format!("ip/{i}"), paid)).collect());
        assert!(LEFT.lock().unwrap().left.len() <= EVICT_FULL_PAST + 1);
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
