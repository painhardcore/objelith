//! Threads kept between short blocking jobs. They are separate from tokio's blocking pool, whose
//! threads wait on these jobs.

use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

/// Runs the work and returns what hands over its result, called once the thread is idle again.
type Job = Box<dyn FnOnce() -> Box<dyn FnOnce()> + Send>;

const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

struct Idle {
    id: u64,
    next_job: mpsc::Sender<Job>,
}

static IDLE: Mutex<Vec<Idle>> = Mutex::new(Vec::new());
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// Runs `f` on an idle thread, or on a new one if none is. The receiver gets its result; it
/// reports a disconnect if `f` panicked.
pub fn run<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (tx, rx) = mpsc::sync_channel(1);
    let job: Job = Box::new(move || {
        let out = f();
        Box::new(move || drop(tx.send(out)))
    });
    let idle = IDLE.lock().expect("idle threads lock").pop();
    match idle {
        Some(t) => t.next_job.send(job).expect("a listed thread waits for its job"),
        None => start(job),
    }
    rx
}

fn start(first: Job) {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let (tx, rx) = mpsc::channel::<Job>();
    let keep = move || {
        let mut job = first;
        loop {
            let deliver = job();
            // Listed before the result goes out, so the caller's next job finds this thread.
            IDLE.lock().expect("idle threads lock").push(Idle { id, next_job: tx.clone() });
            deliver();
            job = match rx.recv_timeout(IDLE_TIMEOUT) {
                Ok(j) => j,
                Err(_) if unlist(id) => return,
                Err(_) => rx.recv().expect("this thread holds a sender"),
            };
        }
    };
    thread::Builder::new().name("blocking".into()).spawn(keep).expect("spawn a blocking thread");
}

/// Takes thread `id` off the idle list; false if a caller took it first and is sending it a job.
fn unlist(id: u64) -> bool {
    let mut idle = IDLE.lock().expect("idle threads lock");
    let at = idle.iter().position(|t| t.id == id);
    at.map(|at| idle.swap_remove(at)).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_threads() {
        // Other tests share the pool and may take or list idle threads meanwhile, so this checks
        // that threads are reused, not which one.
        let used: std::collections::HashSet<_> = (0..20).map(|_| run(|| thread::current().id()).recv().unwrap()).collect();
        assert!(used.len() < 20, "idle threads take the next jobs");
        let parallel: Vec<_> = (0..8).map(|i| run(move || i * 2)).collect();
        assert_eq!(parallel.into_iter().map(|r| r.recv().unwrap()).collect::<Vec<_>>(), (0..8).map(|i| i * 2).collect::<Vec<_>>());
        assert!(run(|| panic!("job panics")).recv().is_err(), "a panic disconnects the result");
        assert_eq!(run(|| 7).recv().unwrap(), 7, "the pool works after a panic");
    }
}
