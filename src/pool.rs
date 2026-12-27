//! Bounded, LIFO buffer pools that shed buffers left unused across an idle interval.
//!
//! Taking and returning a buffer does no syscalls: each pool tracks the lowest idle depth seen
//! since the previous sweep (`min_idle`), and [`reap`] drops that many least-recently-used buffers
//! outside the pool lock. On glibc Linux, dropping at least one buffer also runs `malloc_trim(0)`
//! so freed arena pages return to the OS.

use std::{sync::Mutex, time::Duration};

const TRIM_EVERY: Duration = Duration::from_secs(4);

pub(crate) struct BufPool {
    max: usize,
    state: Mutex<State>,
}

struct State {
    bufs: Vec<Vec<u8>>,
    /// Lowest `bufs.len()` seen since the last [`BufPool::trim`]: that many buffers sat untouched
    /// for the entire interval.
    min_idle: usize,
}

impl BufPool {
    pub(crate) const fn new(max: usize) -> Self {
        BufPool { max, state: Mutex::new(State { bufs: Vec::new(), min_idle: 0 }) }
    }

    /// Takes the most recently returned buffer (LIFO for cache warmth), if any.
    pub(crate) fn take(&self) -> Option<Vec<u8>> {
        let mut s = self.state.lock().expect("buffer pool lock");
        let v = s.bufs.pop()?;
        let len = s.bufs.len();
        if len < s.min_idle {
            s.min_idle = len;
        }
        Some(v)
    }

    /// Takes the most recently returned buffer with capacity at least `min_cap`, cleared.
    pub(crate) fn take_with_cap(&self, min_cap: usize) -> Option<Vec<u8>> {
        let mut s = self.state.lock().expect("buffer pool lock");
        let pos = s.bufs.iter().rposition(|v| v.capacity() >= min_cap)?;
        let mut v = s.bufs.swap_remove(pos);
        let len = s.bufs.len();
        if len < s.min_idle {
            s.min_idle = len;
        }
        drop(s);
        v.clear();
        Some(v)
    }

    /// Returns a buffer to the pool unless it is already at capacity.
    pub(crate) fn put(&self, buf: Vec<u8>) {
        if let Ok(mut s) = self.state.lock()
            && s.bufs.len() < self.max
        {
            s.bufs.push(buf);
        }
    }

    /// Drops buffers untouched since the previous call, releasing their memory outside the lock.
    /// Returns how many buffers were dropped.
    pub(crate) fn trim(&self) -> usize {
        let stale: Vec<Vec<u8>> = {
            let mut s = self.state.lock().expect("buffer pool lock");
            let drop_n = s.min_idle.min(s.bufs.len());
            let stale = if drop_n > 0 { s.bufs.drain(..drop_n).collect() } else { Vec::new() };
            s.min_idle = s.bufs.len();
            stale
        };
        let n = stale.len();
        drop(stale);
        n
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.state.lock().expect("buffer pool lock").bufs.len()
    }
}

/// Trims every global buffer pool and, if anything was freed, nudges glibc to return empty arena
/// pages to the OS.
pub(crate) fn trim_all() -> usize {
    let mut dropped = 0;
    dropped += crate::segment::trim_pools();
    dropped += crate::erasure::trim_pools();
    dropped += crate::s3::trim_pools();
    dropped += crate::compress::trim_pools();
    if dropped > 0 {
        release_to_os();
    }
    dropped
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn release_to_os() {
    unsafe extern "C" {
        fn malloc_trim(pad: libc::size_t) -> libc::c_int;
    }
    // SAFETY: `malloc_trim(0)` is thread-safe in glibc and releases free heap pages to the OS.
    unsafe {
        malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn release_to_os() {}

/// Periodically trims idle buffers from all static pools.
pub(crate) async fn reap() {
    let mut interval = tokio::time::interval(TRIM_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        interval.tick().await;
        trim_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_only_buffers_unused_for_whole_interval() {
        let pool = BufPool::new(8);
        for i in 0..4u8 {
            pool.put(vec![i; 16]);
        }
        // First sweep arms `min_idle = 4` and drops nothing yet.
        assert_eq!(pool.trim(), 0);
        assert_eq!(pool.len(), 4);

        // One active take+put touches 1 buffer; the other 3 stay untouched for the whole interval.
        let hot = pool.take().unwrap();
        assert_eq!(hot[0], 3, "LIFO hands back the most recently returned buffer");
        pool.put(hot);
        assert_eq!(pool.trim(), 3);
        assert_eq!(pool.len(), 1);
        assert_eq!(pool.take().unwrap()[0], 3, "the hot buffer was kept, cold ones were drained");

        // Next full idle interval drops the remaining buffer.
        pool.put(vec![9; 16]);
        assert_eq!(pool.trim(), 0);
        assert_eq!(pool.trim(), 1);
        assert_eq!(pool.len(), 0);
    }

    #[test]
    fn take_with_cap_clears_and_tracks_low_water() {
        let pool = BufPool::new(4);
        pool.put(vec![1; 64]);
        pool.put(vec![2; 128]);
        assert_eq!(pool.trim(), 0);

        let b = pool.take_with_cap(100).unwrap();
        assert!(b.is_empty() && b.capacity() >= 128);
        pool.put(b);
        assert_eq!(pool.trim(), 1);
        assert_eq!(pool.len(), 1);
    }
}
