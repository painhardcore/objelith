//! The cluster driver: runs a node's Raft core (`raft.rs`) so that every node applies the same
//! metadata log. A Raft entry carries one batch of the store's log records (ops, and the bodies
//! of small objects), with the node that proposed it. Every node applies committed entries
//! through the store's [`Applier`], which is deterministic, so the proposing node takes its
//! results from its own apply. A node that does not lead forwards its batches to the leader.
//!
//! The Raft log and hard state live in `<first local disk>/raft/`. The store's own log records
//! which entry it applied last (`Op::Applied`), so a restarted node continues after it.
//!
//! A follower that falls behind the log the leader keeps gets a snapshot: a copy of the
//! leader's metadata (`meta.redb` and `segments/`), taken from one read transaction while writes
//! go on. It saves it as `raft/snapshot/` and restarts itself; at startup, [`install_snapshot`]
//! puts it on every local disk.

use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{HeaderMap, Request, Response, StatusCode, body::Incoming};
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use tokio::sync::oneshot;

use crate::{
    codec,
    checksum::Crc32c,
    cluster::{Chunk, Node, reply},
    erasure::Disks,
    raft::{self, Entry, HardState, Id, Msg, Raft},
    s3::{Body, S3Error},
    store::{self, Applier, Pending},
};

const TICK: Duration = Duration::from_millis(100);
pub const HELD_UP_AFTER: Duration = TICK.saturating_mul(raft::ELECTION);
/// How long a batch may wait for its entry to commit before the writes fail with an unknown
/// outcome.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(30);
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_OPS: usize = 1024;
const MAX_INPUTS: usize = 1024;
const MAX_BYTES: usize = 16 << 20;
/// Default MiB of applied entries kept in memory for followers that fall behind
/// (`OBJELITH_RAFT_KEEP_MIB`); compaction keeps half.
const KEEP_MIB: usize = 64;
const SNAPSHOT_KEEP_FACTOR: usize = 8;
const SNAPSHOT_RETRY: Duration = Duration::from_secs(10);
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
/// How long after sending an append that a quorum answered the leader answers reads alone.
/// A follower that got it votes for no one else for ELECTION of its ticks, which come at least
/// TICK apart, though the first may come at once: (ELECTION - 1) × TICK, with a margin.
const LEASE: Duration = TICK.saturating_mul(raft::ELECTION - 1).saturating_mul(2).checked_div(3).expect("nonzero");

/// How long a node that stops waits for another to lead. Elections by timeout take longer, so
/// waiting on would not help.
const HAND_OVER_TIMEOUT: Duration = Duration::from_secs(1);

pub static LAST_APPLIED_INDEX: AtomicU64 = AtomicU64::new(0);

pub enum Input {
    Job(Pending),
    Tick,
    Msg(Id, Msg),
    /// A follower's batch, for the leader to propose; the reply says whether it did.
    Propose(Vec<u8>, oneshot::Sender<bool>),
    /// The leader refused a forwarded batch, or could not be reached: it will never commit.
    Refused(u64),
    /// A read, to answer once this node has applied what the leader had committed.
    ReadIndex(oneshot::Sender<Result<(), S3Error>>),
    /// The leader's answer to this node's read index request.
    LeaderIndex(Option<u64>),
    /// Another node asks this one, as leader, for its read index.
    AskIndex(oneshot::Sender<Option<u64>>),
    /// This node stops: hand leadership over if it leads, and answer once another node leads.
    HandOver(oneshot::Sender<()>),
    CompactionWritten(io::Result<()>),
    /// A snapshot transfer to a node ended: through which entry, if it succeeded.
    SnapshotSent(Id, Option<u64>),
    /// The applier thread finished applying through `index` (and durably checkpointed through
    /// `durable_through`).
    Applied { index: u64, durable_through: u64 },
    /// The applier thread lost its quorum of metadata disks and stopped.
    ApplyFailed(String),
}

enum ApplyWork {
    Local(Vec<Pending>),
    Committed {
        last_index: u64,
        last_term: u64,
        batches: Vec<Batch>,
        mine: Vec<Option<Vec<Pending>>>,
    },
}

/// A Raft entry's data: a batch of log records, each with the length of the op it ends in.
#[derive(Serialize, Deserialize)]
struct Batch {
    origin: u32,
    id: u64,
    records: Vec<(u32, ByteBuf)>,
}

fn no_leader() -> S3Error {
    S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "the cluster has no leader at the moment; retry")
}

/// Starts the driver of `node`, which takes the store's jobs from `queue` and its messages from
/// the other nodes; `tx` feeds `queue`. Sets `leads` while this node leads.
pub fn start(node: Arc<Node>, ap: Applier, tx: mpsc::Sender<Input>, queue: mpsc::Receiver<Input>, leads: Arc<AtomicBool>, last_ran: Arc<Mutex<Instant>>) -> io::Result<()> {
    let dir = raft_dir(&ap.disks)?;
    fs::create_dir_all(&dir)?;
    let (log, hard, entries) = Log::open(&dir)?;
    let (applied, applied_term) = ap.raft_applied().map_err(|e| io::Error::other(e.message))?;
    // A node that applied entries saved a term at least theirs. Starting over from term 0
    // would forget the vote it cast in its last term, and a second vote there can elect two
    // leaders.
    if hard.term < applied_term {
        return Err(io::Error::other(format!(
            "{}: the Raft state is missing (term {}), but this node applied entries up to term {applied_term}: restore the directory (if a pool was removed, start the node once more with that pool listed, so the state moves off it), or start the node with empty disks so it rejoins as a new one",
            dir.display(),
            hard.term
        )));
    }
    let kept: VecDeque<(u64, usize)> = entries.iter().filter(|e| e.index <= applied).map(|e| (e.index, e.data.len())).collect();
    let entries: Vec<Entry> = entries.into_iter().filter(|e| e.index > applied).collect();
    if entries.first().is_some_and(|e| e.index != applied + 1) {
        return Err(io::Error::other(format!("{}: the Raft log starts after entry {}, the last this node applied", dir.display(), applied + 1)));
    }
    let keep = std::env::var("OBJELITH_RAFT_KEEP_MIB").ok().map(|v| v.parse::<usize>()).transpose().map_err(|e| io::Error::other(format!("OBJELITH_RAFT_KEEP_MIB: {e}")))?.unwrap_or(KEEP_MIB) << 20;
    check_voters(&dir, &node)?;
    let seed = uuid::Uuid::new_v4().as_u128() as u64;
    let raft = Raft::new(node.id, node.peers.len(), node.voters, hard, applied, applied_term, entries, seed);
    let rt = tokio::runtime::Handle::current();
    let outboxes = node
        .peers
        .iter()
        .map(|peer| {
            peer.as_ref().map(|p| {
                let (out, rx) = tokio::sync::mpsc::channel(1024);
                rt.spawn(send_loop(p.clone(), node.id, rx, ap.disks.clone(), leads.clone()));
                out
            })
        })
        .collect();
    node.raft_dir.set(dir.clone()).map_err(|_| io::Error::other("the Raft driver started twice"))?;
    node.raft.set(tx.clone()).map_err(|_| io::Error::other("the Raft driver started twice"))?;
    let ticker = tx.clone();
    std::thread::Builder::new().name("raft-tick".into()).spawn(move || {
        while ticker.send(Input::Tick).is_ok() {
            std::thread::sleep(TICK);
        }
    })?;
    LAST_APPLIED_INDEX.store(applied, Ordering::Relaxed);
    let snapshotter = ap.snapshotter();
    let (apply_tx, apply_rx) = mpsc::channel();
    let apply_reply = tx.clone();
    std::thread::Builder::new().name("applier".into()).spawn(move || run_applier(ap, apply_rx, apply_reply, applied))?;
    let driver = Driver { raft, log, apply_tx, snapshotter, node, outboxes, sent: VecDeque::new(), inflight: HashMap::new(), next_batch: random_start(), kept, keep, dir, snapshots: HashMap::new(), recovering: BTreeSet::new(), applied, durable_applied: applied, reads: Vec::new(), asked: None, catching_up: Vec::new(), confirming: Vec::new(), handing_over: None, tx, rt, leads, last_ran };
    std::thread::Builder::new().name("raft".into()).spawn(move || driver.run(queue))?;
    Ok(())
}

/// Applies committed Raft entries, local compaction ops, and periodic checkpoints on a dedicated
/// thread so disk flushes never block Raft heartbeats, proposals, or `ReadIndex` barriers.
fn run_applier(mut ap: Applier, rx: mpsc::Receiver<ApplyWork>, tx: mpsc::Sender<Input>, mut last_applied: u64) {
    let mut durable_through = last_applied;
    loop {
        match rx.recv_timeout(ap.next_checkpoint_wait()) {
            Ok(ApplyWork::Local(local)) => {
                // Relocations stay unsynced until the periodic checkpoint or Op::Retire, which
                // makes them durable before the old segment is removed.
                let retire = local.iter().any(|j| j.retire);
                let outcome = ap.apply_batch(&local, retire, retire);
                if let Some(e) = store::deliver(local, outcome) {
                    let _ = tx.send(Input::ApplyFailed(e.message));
                    return;
                }
                if ap.all_durable() && last_applied > durable_through {
                    durable_through = last_applied;
                    let _ = tx.send(Input::Applied { index: last_applied, durable_through });
                }
            }
            Ok(ApplyWork::Committed { last_index, last_term, batches, mine }) => {
                let count = batches.iter().map(|b| b.records.len()).sum();
                // First, so replay can tell a torn apply from a whole one.
                let (entry, entry_op) = store::entry_record(last_index, last_term, count);
                let mut records: Vec<&[u8]> = vec![&entry];
                let mut ops: Vec<&[u8]> = vec![&entry[entry.len() - entry_op..]];
                for b in &batches {
                    for (op_len, r) in &b.records {
                        records.push(r);
                        ops.push(&r[r.len() - *op_len as usize..]);
                    }
                }
                // The Raft log holds the entries until the store has checkpointed them.
                let mut results = match ap.apply(&records, &ops, false, false) {
                    Ok(r) => r.into_iter().skip(1),
                    Err(e) => {
                        let _ = tx.send(Input::ApplyFailed(e.message));
                        return;
                    }
                };
                for (b, jobs) in batches.into_iter().zip(mine) {
                    let batch_results: Vec<_> = results.by_ref().take(b.records.len()).collect();
                    if let Some(jobs) = jobs {
                        for (job, r) in jobs.into_iter().zip(batch_results) {
                            job.reply(r);
                        }
                    }
                }
                last_applied = last_index;
                LAST_APPLIED_INDEX.store(last_index, Ordering::Relaxed);
                if ap.all_durable() {
                    durable_through = last_applied;
                }
                let _ = tx.send(Input::Applied { index: last_applied, durable_through });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Err(e) = ap.checkpoint_if_due() {
                    let _ = tx.send(Input::ApplyFailed(e.message));
                    return;
                }
                if ap.all_durable() && last_applied > durable_through {
                    durable_through = last_applied;
                    let _ = tx.send(Input::Applied { index: last_applied, durable_through });
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = ap.idle();
                return;
            }
        }
    }
}

fn local_raft_dirs(disks: &Disks) -> impl Iterator<Item = PathBuf> + '_ {
    (0..disks.len()).filter_map(|d| disks.local(d)).map(|p| p.join("raft"))
}

/// This node's Raft state directory, on its home disk (see [`Disks::raft_home`]). State kept on
/// another local disk, such as one of a pool being emptied, moves there first; a copy left by
/// a move that crashed goes.
fn raft_dir(disks: &Disks) -> io::Result<PathBuf> {
    let home = disks.raft_home().expect("a node has a local disk").join("raft");
    let elsewhere: Vec<PathBuf> = local_raft_dirs(disks).filter(|r| *r != home && r.exists()).collect();
    if let Some(from) = elsewhere.first().filter(|_| !home.exists()) {
        let moving = home.with_file_name("raft.moving");
        if moving.exists() {
            fs::remove_dir_all(&moving)?;
        }
        copy_dir(from, &moving)?;
        fs::rename(&moving, &home)?;
        File::open(home.parent().expect("a disk path"))?.sync_all()?;
        info!("moved the Raft state from {} to {}", from.display(), home.display());
    }
    for old in elsewhere {
        fs::remove_dir_all(&old)?;
    }
    Ok(home)
}

fn copy_dir(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir(to)?;
    for e in fs::read_dir(from)? {
        let e = e?;
        let target = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            copy_dir(&e.path(), &target)?;
        } else {
            fs::copy(e.path(), &target)?;
            File::open(&target)?.sync_all()?;
        }
    }
    File::open(to)?.sync_all()
}

/// Batch ids start anywhere: an entry this node proposed before a restart may commit after it,
/// and must not be taken for a new batch's (the origin answers batches by id).
fn random_start() -> u64 {
    uuid::Uuid::new_v4().as_u64_pair().0
}

/// Refuses to start with other voting nodes than the node had: a changed quorum could elect a
/// leader that lacks committed entries.
fn check_voters(dir: &Path, node: &Node) -> io::Result<()> {
    let voters_by_id = node.peers[..node.voters].iter().map(|p| p.as_ref().map_or("this node", |p| p.base.as_str())).collect::<Vec<_>>().join("\n");
    let path = dir.join("voters");
    let save = || -> io::Result<()> {
        let tmp = dir.join("voters.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(voters_by_id.as_bytes())?;
        f.sync_all()?;
        fs::rename(&tmp, &path)?;
        File::open(dir)?.sync_all()
    };
    let count_only_format = node.voters.to_string();
    match fs::read_to_string(&path) {
        Ok(v) if v == voters_by_id => Ok(()),
        Ok(v) if v.trim() == count_only_format => save(),
        Ok(v) => Err(io::Error::other(format!(
            "this node ran with the voting nodes [{}], now [{}] (OBJELITH_VOTERS, or the first pool's nodes, in endpoint order); the voters and their order cannot change",
            v.replace('\n', ", "),
            voters_by_id.replace('\n', ", ")
        ))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => save(),
        Err(e) => Err(e),
    }
}

/// Sends a peer this node's messages, in order, as many per request as are waiting. A message
/// that cannot be sent is dropped: Raft sends again what matters. When the peer is back after
/// being unreachable and this node leads, has the healer check every blob, which also sweeps
/// the peer's disks for orphans: writes and deletes through other nodes may have missed them.
async fn send_loop(peer: Arc<crate::cluster::Peer>, from: Id, mut rx: tokio::sync::mpsc::Receiver<Msg>, disks: Arc<Disks>, leads: Arc<AtomicBool>) {
    let mut down = false;
    while let Some(first) = rx.recv().await {
        let mut bytes = first.bytes();
        let mut msgs = vec![first];
        while msgs.len() < 64
            && bytes < MAX_BYTES
            && let Ok(m) = rx.try_recv()
        {
            bytes += m.bytes();
            msgs.push(m);
        }
        let body = codec::encode(&msgs);
        let mut h = HeaderMap::new();
        h.insert("x-objelith-node", from.into());
        let res = tokio::time::timeout(SEND_TIMEOUT, peer.post("/_node/v1/raft", h, body)).await;
        let err = match res {
            Ok(Ok(_)) => None,
            Ok(Err(e)) => Some(e.to_string()),
            Err(_) => Some("timed out".to_owned()),
        };
        peer.reachable.store(err.is_none(), Ordering::Relaxed);
        match err {
            Some(e) if !down => {
                warn!("node {} is unreachable: {e}", peer.base);
                down = true;
            }
            None if down => {
                info!("node {} is back", peer.base);
                down = false;
                if leads.load(Ordering::Relaxed) {
                    disks.recheck();
                }
            }
            _ => {}
        }
    }
}

async fn answers_raft(peer: &crate::cluster::Peer, from: Id) -> bool {
    let mut h = HeaderMap::new();
    h.insert("x-objelith-node", from.into());
    let empty = codec::encode(&Vec::<Msg>::new());
    matches!(tokio::time::timeout(SEND_TIMEOUT, peer.post("/_node/v1/raft", h, empty)).await, Ok(Ok(_)))
}

/// Has another node lead before this one stops, so the others need not wait to find out that it
/// is gone.
pub async fn hand_over(node: &Node) {
    let Some(raft) = node.raft.get().filter(|_| node.voters > 1) else { return };
    let (tx, rx) = oneshot::channel();
    if raft.send(Input::HandOver(tx)).is_ok() && tokio::time::timeout(HAND_OVER_TIMEOUT, rx).await.is_err() {
        warn!("stopping while no other node leads");
    }
}

/// Answers the other nodes' Raft requests: `/_node/v1/raft` delivers messages, with the sender
/// in `x-objelith-node`; `/_node/v1/propose` asks the leader to propose a batch, and
/// `/_node/v1/read-index` for its read index (as decimal text).
pub async fn handle(node: &Node, req: Request<Incoming>) -> io::Result<Response<Body>> {
    let Some(raft) = node.raft.get().cloned() else { return Ok(reply(StatusCode::SERVICE_UNAVAILABLE, "the Raft driver is not running")) };
    let path = req.uri().path().to_owned();
    let from = req.headers().get("x-objelith-node").and_then(|v| v.to_str().ok()?.parse::<Id>().ok());
    let stopped = || io::Error::other("the Raft driver stopped");
    if path == "/_node/v1/snapshot" {
        let dir = node.raft_dir.get().expect("set before the driver").clone();
        static RECEIVED: tokio::sync::Mutex<bool> = tokio::sync::Mutex::const_new(false);
        let Ok(mut received) = RECEIVED.try_lock() else { return Ok(reply(StatusCode::SERVICE_UNAVAILABLE, "already receiving a snapshot")) };
        if *received {
            return Ok(reply(StatusCode::SERVICE_UNAVAILABLE, "restarting to install a received snapshot"));
        }
        receive_snapshot(&dir, req.into_body()).await?;
        *received = true;
        info!("received a metadata snapshot; restarting to install it");
        // Once the leader has the answer.
        tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            warn!("cannot restart: {}", crate::exec_self());
            std::process::exit(1);
        });
        return Ok(reply(StatusCode::OK, ""));
    }
    let body = req.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
    if path == "/_node/v1/raft" {
        let from = from.filter(|&f| f < node.peers.len() && f != node.id).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad x-objelith-node"))?;
        let msgs: Vec<Msg> = codec::decode(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        for m in msgs {
            raft.send(Input::Msg(from, m)).map_err(|_| stopped())?;
        }
        return Ok(reply(StatusCode::NO_CONTENT, ""));
    }
    if path == "/_node/v1/read-index" {
        let (tx, rx) = oneshot::channel();
        raft.send(Input::AskIndex(tx)).map_err(|_| stopped())?;
        return Ok(match rx.await {
            Ok(Some(i)) => reply(StatusCode::OK, i.to_string()),
            _ => reply(StatusCode::SERVICE_UNAVAILABLE, "not the leader"),
        });
    }
    let (tx, rx) = oneshot::channel();
    raft.send(Input::Propose(body.to_vec(), tx)).map_err(|_| stopped())?;
    Ok(match rx.await {
        Ok(true) => reply(StatusCode::OK, ""),
        _ => reply(StatusCode::SERVICE_UNAVAILABLE, "not the leader"),
    })
}

/// Sends a snapshot directory's files as records of name length (u16), name, data length (u64)
/// and data, little-endian, then ends the stream.
async fn stream_dir(dir: &Path, out: tokio::sync::mpsc::Sender<Chunk>) -> io::Result<()> {
    use tokio::io::AsyncReadExt;
    let gone = || io::Error::other("the snapshot upload ended early");
    let mut names = vec!["meta.redb".to_owned()];
    for e in fs::read_dir(dir.join("segments"))? {
        names.push(format!("segments/{}", e?.file_name().to_string_lossy()));
    }
    for name in names {
        let mut f = tokio::fs::File::open(dir.join(&name)).await?;
        let len = f.metadata().await?.len();
        let mut head = Vec::new();
        head.extend_from_slice(&(name.len() as u16).to_le_bytes());
        head.extend_from_slice(name.as_bytes());
        head.extend_from_slice(&len.to_le_bytes());
        out.send(Chunk::Data(Bytes::from(head))).await.map_err(|_| gone())?;
        let mut left = len;
        while left > 0 {
            let mut buf = vec![0; left.min(1 << 20) as usize];
            f.read_exact(&mut buf).await?;
            left -= buf.len() as u64;
            out.send(Chunk::Data(Bytes::from(buf))).await.map_err(|_| gone())?;
        }
    }
    out.send(Chunk::End).await.map_err(|_| gone())
}

async fn clear(dir: &Path) -> io::Result<()> {
    match tokio::fs::remove_dir_all(dir).await {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

async fn receive_snapshot(raft: &Path, body: Incoming) -> io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let tmp = raft.join("snapshot.tmp");
    clear(&tmp).await?;
    tokio::fs::create_dir_all(tmp.join("segments")).await?;
    let bad = |m: &str| io::Error::new(io::ErrorKind::InvalidData, format!("snapshot: {m}"));
    let (mut body, mut buf) = (body, Vec::<u8>::new());
    // The file being written and the bytes it still needs.
    let mut file: Option<(tokio::fs::File, u64)> = None;
    let mut done = false;
    while !done {
        match body.frame().await {
            Some(f) => {
                if let Ok(d) = f.map_err(io::Error::other)?.into_data() {
                    buf.extend_from_slice(&d);
                }
            }
            None => done = true,
        }
        loop {
            match &mut file {
                Some((f, left)) => {
                    let n = (*left).min(buf.len() as u64) as usize;
                    f.write_all(&buf[..n]).await?;
                    buf.drain(..n);
                    *left -= n as u64;
                    if *left > 0 {
                        break;
                    }
                    f.sync_all().await?;
                    file = None;
                }
                None => {
                    let Some(name_len) = buf.get(..2).map(|b| u16::from_le_bytes([b[0], b[1]]) as usize) else { break };
                    let Some(len) = buf.get(2 + name_len..10 + name_len).map(|b| u64::from_le_bytes(b.try_into().expect("8 bytes"))) else { break };
                    let name = std::str::from_utf8(&buf[2..2 + name_len]).map_err(|_| bad("bad file name"))?.to_owned();
                    let ok = name == "meta.redb" || name.strip_prefix("segments/").is_some_and(|n| !n.is_empty() && !n.contains('/') && !n.starts_with('.'));
                    if !ok {
                        return Err(bad(&format!("unexpected file {name}")));
                    }
                    buf.drain(..10 + name_len);
                    file = Some((tokio::fs::File::create(tmp.join(&name)).await?, len));
                }
            }
        }
    }
    if file.is_some() || !buf.is_empty() || tokio::fs::metadata(tmp.join("meta.redb")).await.is_err() {
        return Err(bad("incomplete"));
    }
    tokio::fs::File::open(tmp.join("segments")).await?.sync_all().await?;
    let dest = raft.join("snapshot");
    clear(&dest).await?;
    tokio::fs::rename(&tmp, &dest).await?;
    tokio::fs::File::open(raft).await?.sync_all().await
}

/// Installs a snapshot this node received before it restarted: copies it to every local disk,
/// and keeps of the Raft log only what follows it. A snapshot this node is already past (it
/// arrived late, or the node caught up before restarting) is dropped instead.
pub fn install_snapshot(disks: &crate::erasure::Disks) -> io::Result<()> {
    let Some(raft) = local_raft_dirs(disks).find(|r| r.join("snapshot").exists()) else { return Ok(()) };
    let snap = raft.join("snapshot");
    let (index, term) = store::Applier::snapshot_at(&snap).map_err(|e| io::Error::other(e.message))?;
    let installed = trim_log(&raft, index, term)?;
    if installed {
        for d in (0..disks.len()).filter(|&d| disks.is_online(d)) {
            if let Some(dir) = disks.local(d) {
                store::copy_meta(&snap, dir)?;
            }
        }
        // It missed many writes, so its disks may lack shards.
        disks.recheck();
    }
    // Only now: a crash before this point installs the snapshot again at the next start.
    fs::remove_dir_all(&snap)?;
    File::open(&raft)?.sync_all()?;
    match installed {
        true => info!("installed the metadata snapshot from the leader, through entry {index}"),
        false => info!("dropped a metadata snapshot through entry {index}: this node is past it"),
    }
    Ok(())
}

/// Readies the Raft log in `raft` for a snapshot through entry `index` in `term`: false, and
/// the log untouched, if the log starts past it, so the node applied more than the snapshot
/// holds. Otherwise the log keeps the entries after it if they continue it, and none if they
/// don't. Entries the node acknowledged after the snapshot stay: the leader counted them.
fn trim_log(raft: &Path, index: u64, term: u64) -> io::Result<bool> {
    let (mut log, hard, entries) = Log::open(raft)?;
    let first = entries.first().map_or(index + 1, |e| e.index);
    if first > index + 1 {
        return Ok(false);
    }
    if hard.term < term {
        log.save_hard(HardState { term, vote: None })?;
    }
    if first == index + 1 || entries.iter().any(|e| e.index == index && e.term == term) {
        log.compact(index)?;
    } else {
        log.file.set_len(0)?;
        log.file.sync_all()?;
    }
    Ok(true)
}

#[derive(Default)]
struct BatchTicks(u32);

impl BatchTicks {
    const MAX: u32 = raft::HEARTBEAT;

    fn tick(&mut self, raft: &mut Raft) {
        if self.0 < Self::MAX {
            self.0 += 1;
            raft.tick();
        }
    }

    fn any(&self) -> bool {
        self.0 > 0
    }
}

type ReadReply = oneshot::Sender<Result<(), S3Error>>;

type GiveIndex = Box<dyn FnOnce(Option<u64>) + Send>;

struct Confirming {
    first_append_after: u64,
    since: Instant,
    to: GiveIndex,
}

struct CatchUp {
    index: u64,
    since: Instant,
    reply: ReadReply,
}

struct InFlight {
    since: Instant,
    term: u64,
    jobs: Vec<Pending>,
}

struct Driver {
    raft: Raft,
    log: Log,
    apply_tx: mpsc::Sender<ApplyWork>,
    snapshotter: store::Snapshotter,
    node: Arc<Node>,
    /// Per node, the queue of its outgoing messages; `None` for this one.
    outboxes: Vec<Option<tokio::sync::mpsc::Sender<Msg>>>,
    /// The appends sent in the last LEASE, by `seq`, with when.
    sent: VecDeque<(u64, Instant)>,
    /// This node's batches, proposed or forwarded, waiting for their entry: by batch id.
    inflight: HashMap<u64, InFlight>,
    next_batch: u64,
    /// Applied entries still kept for followers, oldest first, with their sizes.
    kept: VecDeque<(u64, usize)>,
    /// Bytes of applied entries to keep.
    keep: usize,
    dir: PathBuf,
    /// Snapshot transfers per follower: `None` while one runs, else when the last one failed.
    snapshots: HashMap<Id, Option<Instant>>,
    recovering: BTreeSet<Id>,
    applied: u64,
    /// Highest Raft index durably checkpointed in `meta.redb`; safe to drop from the Raft log.
    durable_applied: u64,
    /// Reads waiting for a read index request to start, and those whose request is out.
    reads: Vec<ReadReply>,
    asked: Option<Vec<ReadReply>>,
    catching_up: Vec<CatchUp>,
    confirming: Vec<Confirming>,
    handing_over: Option<oneshot::Sender<()>>,
    tx: mpsc::Sender<Input>,
    rt: tokio::runtime::Handle,
    leads: Arc<AtomicBool>,
    last_ran: Arc<Mutex<Instant>>,
}

/// However the driver ends, this node no longer leads nor knows who does: its leader's work stops,
/// and `/_health` says so.
impl Drop for Driver {
    fn drop(&mut self) {
        self.leads.store(false, Ordering::Relaxed);
        self.node.peers.iter().flatten().for_each(|p| p.leads.store(false, Ordering::Relaxed));
    }
}

impl Driver {
    fn run(mut self, queue: mpsc::Receiver<Input>) {
        loop {
            let Ok(first) = queue.recv() else { return };
            *self.last_ran.lock().expect("last_ran lock") = Instant::now();
            let (mut jobs, mut local) = (Vec::new(), Vec::new());
            let mut input = Some(first);
            let (mut taken, mut ticks, mut applied_advanced) = (0, BatchTicks::default(), false);
            while let Some(i) = input.take() {
                taken += 1;
                match i {
                    Input::Tick => ticks.tick(&mut self.raft),
                    Input::Msg(from, m) => self.raft.step(from, m),
                    Input::Job(j) if j.local => local.push(j),
                    Input::Job(j) => jobs.push(j),
                    Input::Propose(data, reply) => {
                        let _ = reply.send(self.raft.propose(Bytes::from(data)).is_some());
                    }
                    Input::Refused(id) => {
                        if let Some(b) = self.inflight.remove(&id) {
                            b.jobs.into_iter().for_each(|j| j.reply(Err(no_leader())));
                        }
                    }
                    Input::ReadIndex(r) => self.reads.push(r),
                    Input::AskIndex(r) => self.give_read_index(Box::new(move |i| {
                        let _ = r.send(i);
                    })),
                    Input::HandOver(done) => self.handing_over = Some(done),
                    Input::CompactionWritten(written) => {
                        if let Err(e) = written.and_then(|()| self.log.finish_compaction()) {
                            return warn!("the metadata log failed, writes stop until restart: {e}");
                        }
                    }
                    Input::SnapshotSent(p, through) => match through {
                        Some(index) => {
                            info!("sent node {} a metadata snapshot through entry {index}", self.base(p));
                            self.raft.snapshot_sent(p, index);
                            self.snapshots.remove(&p);
                        }
                        None => {
                            self.snapshots.insert(p, Some(Instant::now()));
                            self.recovering.remove(&p);
                        }
                    },
                    Input::LeaderIndex(index) => {
                        let asked = self.asked.take().unwrap_or_default();
                        match index {
                            Some(index) => self.catching_up.extend(asked.into_iter().map(|reply| CatchUp { index, since: Instant::now(), reply })),
                            None => asked.into_iter().for_each(|r| drop(r.send(Err(no_leader())))),
                        }
                    }
                    Input::Applied { index, durable_through } => {
                        self.applied = self.applied.max(index);
                        self.durable_applied = self.durable_applied.max(durable_through);
                        applied_advanced = true;
                    }
                    Input::ApplyFailed(msg) => {
                        return warn!("write failed, writes stop until restart: {msg}");
                    }
                }
                if taken < MAX_INPUTS {
                    input = queue.try_recv().ok();
                }
            }
            if !local.is_empty() && self.apply_tx.send(ApplyWork::Local(local)).is_err() {
                return warn!("the applier thread stopped, writes stop until restart");
            }
            if !jobs.is_empty() {
                self.propose(jobs);
            }
            if self.handing_over.is_some() && self.raft.hand_over() {
                info!("handing leadership over");
            }
            if let Err(e) = self.ready() {
                return warn!("the metadata log failed, writes stop until restart: {e}");
            }
            if self.raft.settled_leader().is_some_and(|l| l != self.node.id)
                && let Some(done) = self.handing_over.take()
            {
                let _ = done.send(());
            }
            if ticks.any() {
                self.expire();
            }
            if (ticks.any() || applied_advanced)
                && let Err(e) = self.compact()
            {
                return warn!("the metadata log failed, writes stop until restart: {e}");
            }
            self.confirm_reads();
            self.serve_reads();
        }
    }

    /// The read index, on a leader whose lease holds: a quorum answered an append it sent less
    /// than LEASE ago, so no other node can lead yet.
    fn leased_index(&mut self) -> Option<u64> {
        let (index, seq) = self.raft.read_index()?;
        if self.node.voters == 1 {
            return Some(index);
        }
        let i = self.sent.partition_point(|(s, _)| *s < seq);
        self.sent.drain(..i); // the lease only moves forward
        self.sent.front().is_some_and(|(s, at)| *s == seq && at.elapsed() < LEASE).then_some(index)
    }

    fn give_read_index(&mut self, to: GiveIndex) {
        match self.leased_index() {
            Some(i) => to(Some(i)),
            None if self.raft.read_index().is_some() => self.confirming.push(Confirming { first_append_after: self.raft.last_append_seq() + 1, since: Instant::now(), to }),
            None => to(None),
        }
    }

    fn confirm_reads(&mut self) {
        let read = self.raft.read_index();
        for c in std::mem::take(&mut self.confirming) {
            match read {
                Some((index, answered)) if answered >= c.first_append_after => (c.to)(Some(index)),
                Some(_) if c.since.elapsed() < HELD_UP_AFTER => self.confirming.push(c),
                _ => (c.to)(None),
            }
        }
    }

    /// Answers reads this node has caught up for, and asks the leader for a read index for
    /// those that wait, one request at a time.
    fn serve_reads(&mut self) {
        let applied = self.applied;
        let (done, wait): (Vec<_>, Vec<_>) = std::mem::take(&mut self.catching_up).into_iter().partition(|c| c.index <= applied);
        self.catching_up = wait;
        done.into_iter().for_each(|c| drop(c.reply.send(Ok(()))));
        if self.reads.is_empty() || self.asked.is_some() {
            return;
        }
        if let Some(i) = self.leased_index() {
            // The leader has applied all it committed: its reads go ahead.
            self.catching_up.extend(std::mem::take(&mut self.reads).into_iter().map(|reply| CatchUp { index: i, since: Instant::now(), reply }));
            return self.serve_reads();
        }
        if self.raft.read_index().is_some() {
            self.asked = Some(std::mem::take(&mut self.reads));
            let tx = self.tx.clone();
            return self.give_read_index(Box::new(move |i| drop(tx.send(Input::LeaderIndex(i)))));
        }
        let Some(peer) = self.raft.leader.and_then(|l| self.node.peers[l].clone()) else {
            return std::mem::take(&mut self.reads).into_iter().for_each(|r| drop(r.send(Err(no_leader()))));
        };
        self.asked = Some(std::mem::take(&mut self.reads));
        let tx = self.tx.clone();
        self.rt.spawn(async move {
            let ask = async {
                let res = peer.post("/_node/v1/read-index", HeaderMap::new(), Vec::new()).await.ok()?;
                let body = res.into_body().collect().await.ok()?.to_bytes();
                std::str::from_utf8(&body).ok()?.parse().ok()
            };
            let index = tokio::time::timeout(Duration::from_secs(2), ask).await.ok().flatten();
            let _ = tx.send(Input::LeaderIndex(index));
        });
    }

    /// Proposes `jobs`, or forwards them to the leader, in entries of bounded size.
    fn propose(&mut self, mut jobs: Vec<Pending>) {
        while !jobs.is_empty() {
            let mut bytes = 0;
            let n = jobs.iter().take_while(|j| {
                bytes += j.record.len();
                bytes <= MAX_BYTES
            });
            let n = n.count().clamp(1, MAX_OPS);
            let batch: Vec<Pending> = jobs.drain(..n).collect();
            let id = self.next_batch;
            self.next_batch = self.next_batch.wrapping_add(1);
            let data = Batch { origin: self.node.id as u32, id, records: batch.iter().map(|j| (j.op_len as u32, ByteBuf::from(j.record.as_slice().to_vec()))).collect() };
            let data = codec::encode(&data);
            match self.raft.leader {
                Some(l) if l == self.node.id => {
                    self.raft.propose(Bytes::from(data)).expect("the leader proposes");
                }
                Some(l) => {
                    let (peer, tx) = (self.node.peers[l].clone().expect("the leader is another node"), self.tx.clone());
                    self.rt.spawn(async move {
                        // Unless the leader answered, the batch may still commit: it waits.
                        let res = tokio::time::timeout(Duration::from_secs(5), peer.post("/_node/v1/propose", HeaderMap::new(), data)).await;
                        let refused = match res {
                            Ok(Err(e)) => matches!(e.kind(), io::ErrorKind::ResourceBusy | io::ErrorKind::ConnectionRefused),
                            _ => false,
                        };
                        if refused {
                            let _ = tx.send(Input::Refused(id));
                        }
                    });
                }
                None => {
                    batch.into_iter().for_each(|j| j.reply(Err(no_leader())));
                    continue;
                }
            }
            self.inflight.insert(id, InFlight { since: Instant::now(), term: self.raft.term(), jobs: batch });
        }
    }

    /// Fails batches whose entry did not commit in time: they may still, so their outcome is
    /// unknown. Fails reads this node did not catch up for in time, and drops abandoned ones.
    fn expire(&mut self) {
        self.give_up("the write did not commit in time; it may still", |b| b.since.elapsed() > COMMIT_TIMEOUT);
        let (late, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.catching_up).into_iter().partition(|c| c.reply.is_closed() || c.since.elapsed() > CATCH_UP_TIMEOUT);
        self.catching_up = waiting;
        let e = S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "this node did not catch up with the leader in time");
        late.into_iter().for_each(|c| drop(c.reply.send(Err(e.clone()))));
    }

    fn give_up(&mut self, why: &'static str, on: impl Fn(&InFlight) -> bool) {
        let e = S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", why).unknown_outcome();
        for (_, b) in self.inflight.extract_if(|_, b| on(b)) {
            b.jobs.into_iter().for_each(|j| j.reply(Err(e.clone())));
        }
    }

    /// Does the Raft core's work until it has none: persist, send, apply.
    fn ready(&mut self) -> io::Result<()> {
        loop {
            let rd = self.raft.ready();
            if rd.hard.is_none() && rd.entries.is_empty() && rd.messages.is_empty() && rd.committed.is_empty() && rd.snapshots.is_empty() {
                break;
            }
            // A leader's appends go out while it writes the same entries: it counts itself
            // towards a quorum only once they are durable. Votes and replies wait.
            let (appends, rest): (Vec<_>, Vec<_>) = rd.messages.into_iter().partition(|(_, m)| matches!(m, Msg::Append { .. }));
            self.send(appends);
            if let Some(h) = rd.hard {
                self.log.save_hard(h)?;
            }
            if let Some(last) = rd.entries.last().map(|e| e.index) {
                self.log.append(&rd.entries)?;
                self.raft.persisted(last);
            }
            self.send(rest);
            if !rd.committed.is_empty() {
                self.apply(rd.committed)?;
            }
            for p in rd.snapshots {
                match self.snapshots.get(&p) {
                    Some(None) => {}
                    Some(Some(failed)) if failed.elapsed() < SNAPSHOT_RETRY => {}
                    _ => self.send_snapshot(p),
                }
            }
        }
        let leader = self.raft.settled_leader();
        self.leads.store(leader == Some(self.node.id), Ordering::Relaxed);
        for (i, p) in self.node.peers.iter().enumerate() {
            if let Some(p) = p {
                p.leads.store(leader == Some(i), Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// Copies this node's metadata, on another thread while writes go on, and sends it to node
    /// `p`.
    fn send_snapshot(&mut self, p: Id) {
        self.snapshots.insert(p, None);
        self.recovering.insert(p);
        let dir = self.dir.join(format!("snapshot-{p}"));
        let (peer, tx, build, from) = (self.node.peers[p].clone().expect("snapshots go to other nodes"), self.tx.clone(), self.snapshotter.snapshot(), self.node.id);
        self.rt.spawn(async move {
            if !answers_raft(&peer, from).await {
                let _ = tx.send(Input::SnapshotSent(p, None));
                return;
            }
            info!("node {} is behind the Raft log; sending it a metadata snapshot", peer.base);
            let send = async {
                clear(&dir).await?;
                let to = dir.clone();
                let index = tokio::task::spawn_blocking(move || build(&to)).await?.map_err(|e| io::Error::other(e.message))?;
                let (chunks, rx) = tokio::sync::mpsc::channel(4);
                let (read, sent) = tokio::join!(stream_dir(&dir, chunks), peer.post_stream("/_node/v1/snapshot", rx));
                read.and(sent).map(|()| index)
            };
            let through = send.await.inspect_err(|e| warn!("cannot send node {} a snapshot: {e}", peer.base)).ok();
            if let Err(e) = clear(&dir).await {
                warn!("cannot remove {}: {e}", dir.display());
            }
            let _ = tx.send(Input::SnapshotSent(p, through));
        });
    }

    fn base(&self, p: Id) -> &str {
        self.node.peers[p].as_ref().map_or("(this node)", |n| n.base.as_str())
    }

    fn send(&mut self, msgs: Vec<(Id, Msg)>) {
        let now = Instant::now();
        while self.sent.front().is_some_and(|(_, at)| now.duration_since(*at) >= LEASE) {
            self.sent.pop_front();
        }
        for (to, m) in msgs {
            if let Msg::Append { seq, .. } = m {
                self.sent.push_back((seq, now));
            }
            // A full queue drops the message; Raft sends again what matters.
            let _ = self.outboxes[to].as_ref().expect("messages go to other nodes").try_send(m);
        }
    }

    /// Hands committed entries to the applier thread, along with this node's in-flight batches.
    fn apply(&mut self, committed: Vec<Entry>) -> io::Result<()> {
        let mut batches = Vec::new();
        let mut mine = Vec::new();
        for e in &committed {
            if !e.data.is_empty() {
                let b: Batch = codec::decode(&e.data).map_err(|err| io::Error::other(format!("entry {}: {err}", e.index)))?;
                let jobs = (b.origin as usize == self.node.id)
                    .then(|| self.inflight.remove(&b.id).map(|f| f.jobs))
                    .flatten();
                batches.push(b);
                mine.push(jobs);
            }
        }
        let last = committed.last().expect("entries to apply");
        let (last_index, last_term) = (last.index, last.term);
        self.give_up("the leader changed before the write committed; it may still", |b| b.term < last_term);
        for e in &committed {
            self.kept.push_back((e.index, e.data.len()));
        }
        self.apply_tx
            .send(ApplyWork::Committed { last_index, last_term, batches, mine })
            .map_err(|_| io::Error::other("the applier thread stopped"))?;
        self.compact()
    }

    fn compact(&mut self) -> io::Result<()> {
        if !self.recovering.is_empty() {
            let (raft, kept, snapshots, keep) = (&self.raft, &self.kept, &self.snapshots, self.keep);
            self.recovering.retain(|p| match raft.matched(*p) {
                Some(m) => snapshots.contains_key(p) || kept.iter().rev().take_while(|k| k.0 > m).map(|k| k.1).sum::<usize>() > keep / 2,
                None => false,
            });
        }
        let limit = if self.recovering.is_empty() { self.keep } else { self.keep * SNAPSHOT_KEEP_FACTOR };
        if let Some(through) = trim(&mut self.kept, limit, self.keep / 2, self.applied) {
            self.raft.compact(through);
        }
        if self.log.bytes_before(self.durable_applied) > self.keep as u64
            && let Some(new) = self.log.drop_applied(self.durable_applied)?
        {
            let tx = self.tx.clone();
            std::thread::Builder::new().name("raft-compaction".into()).spawn(move || tx.send(Input::CompactionWritten(new.write())))?;
        }
        Ok(())
    }
}

fn trim(kept: &mut VecDeque<(u64, usize)>, limit: usize, rest: usize, max_index: u64) -> Option<u64> {
    let mut total: usize = kept.iter().map(|k| k.1).sum();
    if total <= limit {
        return None;
    }
    let mut through = None;
    while total > rest
        && kept.front().is_some_and(|&(index, _)| index <= max_index)
        && let Some((index, len)) = kept.pop_front()
    {
        (total, through) = (total - len, Some(index));
    }
    through
}

/// The Raft log on disk: `log` holds entries as records of length (u32), CRC32C (u32) and the
/// encoded entry (see `codec.rs`), all little-endian; `hard` holds the hard state.
struct Log {
    dir: PathBuf,
    file: File,
    /// Where each entry starts, from the entry with index `first`.
    starts: Vec<u64>,
    first: u64,
    end: u64,
    rewrite: Option<Rewrite>,
}

fn crc(b: &[u8]) -> u32 {
    let mut c = Crc32c::new();
    c.update(b);
    c.value()
}

impl Log {
    /// Opens the log, dropping a torn or corrupt tail.
    fn open(dir: &Path) -> io::Result<(Log, HardState, Vec<Entry>)> {
        let hard = match fs::read(dir.join("hard")) {
            Ok(b) => codec::decode(&b).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}/hard: {e}", dir.display())))?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => HardState::default(),
            Err(e) => return Err(e),
        };
        let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("log"))?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        // An entry whose length and checksum hold, from the start of `b`.
        let whole = |b: &[u8]| -> Option<(Entry, usize)> {
            let len = u32::from_le_bytes(b.get(..4)?.try_into().expect("4 bytes")) as usize;
            let body = b.get(8..8 + len)?;
            (crc(body) == u32::from_le_bytes(b[4..8].try_into().expect("4 bytes"))).then_some(())?;
            Some((codec::decode::<Entry>(body).ok()?, 8 + len))
        };
        let (mut entries, mut starts, mut at) = (Vec::<Entry>::new(), Vec::new(), 0);
        while let Some((e, len)) = whole(&buf[at..]).filter(|(e, _)| entries.last().is_none_or(|l| l.index + 1 == e.index)) {
            starts.push(at as u64);
            entries.push(e);
            at += len;
        }
        // Appends go to the end, so a crash cuts only the tail short. A bad entry with a whole
        // one after it is corruption: dropping what follows would lose acknowledged entries.
        if (at + 1..buf.len()).any(|i| whole(&buf[i..]).is_some()) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{}/log: the entry at byte {at} is corrupt, and whole entries follow it", dir.display())));
        }
        if at < buf.len() {
            warn!("{}/log: dropping {} bytes of torn or corrupt tail", dir.display(), buf.len() - at);
            file.set_len(at as u64)?;
            file.sync_all()?;
        }
        let first = entries.first().map_or(1, |e| e.index);
        Ok((Log { dir: dir.to_owned(), file, starts, first, end: at as u64, rewrite: None }, hard, entries))
    }

    fn save_hard(&self, h: HardState) -> io::Result<()> {
        let tmp = self.dir.join("hard.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(&codec::encode(&h))?;
        f.sync_all()?;
        fs::rename(&tmp, self.dir.join("hard"))?;
        File::open(&self.dir)?.sync_all()
    }

    /// Appends entries durably; one at an index the log holds replaces it and all after it.
    fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        let from = entries[0].index;
        if self.starts.is_empty() || from > self.first + self.starts.len() as u64 {
            // Nothing to continue: a fresh log, or one a snapshot left behind.
            self.file.set_len(0)?;
            (self.first, self.end) = (from, 0);
            self.starts.clear();
        }
        let keep = from.saturating_sub(self.first) as usize;
        if keep < self.starts.len() {
            self.end = self.starts[keep];
            self.starts.truncate(keep);
            self.file.set_len(self.end)?;
        }
        if let Some(r) = &mut self.rewrite {
            r.overwritten |= self.end < r.end;
            if !r.overwritten {
                r.file.set_len(self.end - r.cut)?;
            }
        }
        let mut buf = Vec::new();
        for e in entries {
            let body = codec::encode(e);
            self.starts.push(self.end + buf.len() as u64);
            buf.extend_from_slice(&(body.len() as u32).to_le_bytes());
            buf.extend_from_slice(&crc(&body).to_le_bytes());
            buf.extend_from_slice(&body);
        }
        std::os::unix::fs::FileExt::write_all_at(&self.file, &buf, self.end)?;
        if let Some(r) = self.rewrite.as_ref().filter(|r| !r.overwritten) {
            std::os::unix::fs::FileExt::write_all_at(&r.file, &buf, self.end - r.cut)?;
        }
        self.end += buf.len() as u64;
        self.file.sync_data()
    }

    fn bytes_before(&self, index: u64) -> u64 {
        index.checked_sub(self.first).and_then(|i| self.starts.get(i as usize)).copied().unwrap_or(0)
    }

    fn drop_applied(&mut self, applied: u64) -> io::Result<Option<NewLog>> {
        self.begin_compaction(applied.saturating_sub(1))
    }

    /// Starts a log without the entries through `index`. Until `finish_compaction`, appends go
    /// to both files, so the caller writes only what the log holds now, however fast it grows.
    fn begin_compaction(&mut self, index: u64) -> io::Result<Option<NewLog>> {
        let drop = (index + 1).saturating_sub(self.first).min(self.starts.len() as u64) as usize;
        if drop == 0 || self.rewrite.is_some() {
            return Ok(None);
        }
        let cut = self.starts.get(drop).copied().unwrap_or(self.end);
        let rest = self.read(cut)?;
        let file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(self.dir.join("log.tmp"))?;
        self.rewrite = Some(Rewrite { file: file.try_clone()?, drop, cut, end: self.end, overwritten: false });
        Ok(Some(NewLog { file, rest }))
    }

    /// Switches to the new log, once `NewLog::write` is done.
    fn finish_compaction(&mut self) -> io::Result<()> {
        let Some(Rewrite { file, drop, cut, overwritten: false, .. }) = self.rewrite.take() else { return Ok(()) };
        file.sync_data()?;
        fs::rename(self.dir.join("log.tmp"), self.dir.join("log"))?;
        File::open(&self.dir)?.sync_all()?;
        self.file = file;
        self.starts = self.starts[drop..].iter().map(|s| s - cut).collect();
        self.first += drop as u64;
        self.end -= cut;
        Ok(())
    }

    fn read(&self, from: u64) -> io::Result<Vec<u8>> {
        let mut buf = vec![0; (self.end - from) as usize];
        std::os::unix::fs::FileExt::read_exact_at(&self.file, &mut buf, from)?;
        Ok(buf)
    }

    fn compact(&mut self, index: u64) -> io::Result<()> {
        if let Some(new) = self.begin_compaction(index)? {
            new.write()?;
            self.finish_compaction()?;
        }
        Ok(())
    }
}

struct Rewrite {
    file: File,
    drop: usize,
    cut: u64,
    /// The log's end when this began. A change before it reaches what `NewLog::write` writes.
    end: u64,
    overwritten: bool,
}

struct NewLog {
    file: File,
    rest: Vec<u8>,
}

impl NewLog {
    fn write(&self) -> io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.file, &self.rest, 0)?;
        self.file.sync_data()?;
        // What was appended during the first sync, so that little is left for the Raft thread's.
        self.file.sync_data()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn voters_and_their_order_cannot_change() {
        let dir = std::env::temp_dir().join(format!("objelith-voters-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let node = |pools: &[&str]| {
            let args: Vec<String> = pools.iter().map(|p| p.to_string()).collect();
            Node::new(&crate::cluster::endpoints(&args, "127.0.0.1:9001".parse().unwrap(), "nodesecret", None).unwrap(), None, None).unwrap()
        };
        let a = "http://127.0.0.1:9001/a http://127.0.0.1:9002/a";
        let b = "http://127.0.0.1:9003/b http://127.0.0.1:9004/b";
        let c = "http://127.0.0.1:9005/c http://127.0.0.1:9006/c";
        fs::write(dir.join("voters"), "2").unwrap();
        check_voters(&dir, &node(&[a, b])).unwrap();
        assert_eq!(fs::read_to_string(dir.join("voters")).unwrap(), "this node\nhttp://127.0.0.1:9002");
        check_voters(&dir, &node(&[a, b, c])).unwrap();
        assert!(check_voters(&dir, &node(&[b, a])).is_err(), "swapped pools of equal size");
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn log_survives_reopen_overwrite_and_compaction() {
        let dir = std::env::temp_dir().join(format!("objelith-raftlog-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let e = |index: u64, term: u64| Entry { term, index, data: Bytes::from(vec![index as u8; 100]) };
        let (mut log, hard, entries) = Log::open(&dir).unwrap();
        assert_eq!((hard, entries.len()), (HardState::default(), 0));
        log.append(&[e(1, 1), e(2, 1), e(3, 1)]).unwrap();
        log.append(&[e(3, 2), e(4, 2)]).unwrap();
        log.save_hard(HardState { term: 2, vote: Some(1) }).unwrap();
        drop(log);
        let (mut log, hard, entries) = Log::open(&dir).unwrap();
        assert_eq!(hard, HardState { term: 2, vote: Some(1) });
        assert_eq!(entries, vec![e(1, 1), e(2, 1), e(3, 2), e(4, 2)]);
        log.compact(2).unwrap();
        log.append(&[e(5, 2)]).unwrap();
        drop(log);
        // A torn tail is dropped.
        let mut f = OpenOptions::new().append(true).open(dir.join("log")).unwrap();
        f.write_all(&[9, 0, 0, 0, 1]).unwrap();
        let (_, _, entries) = Log::open(&dir).unwrap();
        assert_eq!(entries, vec![e(3, 2), e(4, 2), e(5, 2)]);
        // A flipped byte before whole entries is corruption, and the log stays as it was.
        let len = fs::metadata(dir.join("log")).unwrap().len();
        std::os::unix::fs::FileExt::write_all_at(&OpenOptions::new().write(true).open(dir.join("log")).unwrap(), b"X", 20).unwrap();
        assert_eq!(Log::open(&dir).err().unwrap().kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::metadata(dir.join("log")).unwrap().len(), len);
        fs::remove_dir_all(dir).unwrap();
    }

    fn finish(log: &mut Log, applied: u64) {
        if let Some(new) = log.drop_applied(applied).unwrap() {
            new.write().unwrap();
            log.finish_compaction().unwrap();
        }
    }

    fn compacted(last: u64, applied: u64) -> (PathBuf, Vec<Entry>) {
        let dir = std::env::temp_dir().join(format!("objelith-raftlog-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let entries: Vec<Entry> = (1..=last).map(|index| Entry { term: 1, index, data: Bytes::from(vec![index as u8; 100_000]) }).collect();
        let (mut log, ..) = Log::open(&dir).unwrap();
        log.append(&entries).unwrap();
        finish(&mut log, applied);
        (dir, entries)
    }

    #[test]
    fn compaction_rewrites_only_what_a_restart_needs() {
        let (dir, entries) = compacted(50, 47);
        assert!(Log::open(&dir).unwrap().2 == entries[46..], "keeps the last applied entry, and those after it");
        assert!(fs::metadata(dir.join("log")).unwrap().len() < 500_000);
        let log = Log::open(&dir).unwrap().0;
        assert_eq!([46, 47, 51].map(|i| log.bytes_before(i)), [0, 0, 0]);
        assert_eq!(log.bytes_before(48), log.end / 4);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_recovering_node_keeps_the_log_longer() {
        let kept: VecDeque<(u64, usize)> = (1..=20).map(|i| (i, 10)).collect();
        let mut usual = kept.clone();
        assert_eq!((trim(&mut usual, 100, 50, 20), usual.len()), (Some(15), 5));
        let mut bounded = kept.clone();
        assert_eq!((trim(&mut bounded, 100, 50, 10), bounded.len()), (Some(10), 10));
        let mut recovering = kept;
        assert_eq!((trim(&mut recovering, 100 * SNAPSHOT_KEEP_FACTOR, 50, 20), recovering.len()), (None, 20));
    }

    #[test]
    fn a_late_snapshot_is_dropped_after_compaction() {
        let (dir, entries) = compacted(50, 50);
        assert!(!trim_log(&dir, 40, 1).unwrap());
        assert!(Log::open(&dir).unwrap().2 == entries[49..]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_interrupted_compaction_loses_nothing() {
        let next = Entry { term: 1, index: 51, data: Bytes::from_static(b"next") };
        for published in [false, true] {
            let (dir, mut entries) = compacted(50, if published { 47 } else { 0 });
            entries.drain(..if published { 46 } else { 0 });
            fs::write(dir.join("log.tmp"), &fs::read(dir.join("log")).unwrap()[..150_000]).unwrap();
            let (mut log, _, found) = Log::open(&dir).unwrap();
            assert!(found == entries, "published: {published}");
            log.append(std::slice::from_ref(&next)).unwrap();
            entries.push(next.clone());
            assert!(Log::open(&dir).unwrap().2 == entries, "published: {published}");
            finish(&mut log, 50);
            assert!(Log::open(&dir).unwrap().2 == entries[entries.len() - 2..], "published: {published}");
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn entries_that_arrive_during_a_compaction_are_kept() {
        let entry = |index, term| Entry { term, index, data: Bytes::from(vec![index as u8; 10_000]) };
        // The next append continues the log, replaces an entry that came during the compaction, or
        // replaces one that it copies.
        for last in [entry(81, 1), entry(70, 2), entry(49, 2)] {
            let overwritten = last.index < 51;
            let (dir, mut entries) = compacted(50, 0);
            let (mut log, ..) = Log::open(&dir).unwrap();
            let new = log.drop_applied(48).unwrap().unwrap();
            let late: Vec<Entry> = (51..=80).map(|i| entry(i, 1)).collect();
            log.append(&late).unwrap();
            assert!(Log::open(&dir).unwrap().2.len() == 80, "the old log stays until the new one is whole");
            log.append(std::slice::from_ref(&last)).unwrap();
            new.write().unwrap();
            log.finish_compaction().unwrap();
            entries.extend(late);
            entries.truncate(last.index as usize - 1);
            entries.push(last);
            assert!(Log::open(&dir).unwrap().2 == entries[if overwritten { 0 } else { 47 }..], "overwritten: {overwritten}");
            let applied = entries.last().unwrap().index;
            finish(&mut log, applied);
            assert!(Log::open(&dir).unwrap().2 == entries[entries.len() - 1..], "overwritten: {overwritten}");
            fs::remove_dir_all(dir).unwrap();
        }
    }

    const HOLD: u32 = 4 * raft::ELECTION;

    struct Replica {
        raft: Raft,
        log: Log,
        queue: VecDeque<Option<(usize, Msg)>>,
        applied: Vec<Entry>,
    }

    impl Replica {
        fn new(id: usize) -> Replica {
            let dir = std::env::temp_dir().join(format!("objelith-replica-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            let raft = Raft::new(id, 3, 3, HardState::default(), 0, 0, Vec::new(), 2 * id as u64 + 1);
            Replica { raft, log: Log::open(&dir).unwrap().0, queue: VecDeque::new(), applied: Vec::new() }
        }

        fn drain(&mut self) -> Vec<(usize, usize, Msg)> {
            let mut ticks = BatchTicks::default();
            for input in std::mem::take(&mut self.queue) {
                match input {
                    None => ticks.tick(&mut self.raft),
                    Some((from, m)) => self.raft.step(from, m),
                }
            }
            let mut sent = Vec::new();
            loop {
                let r = self.raft.ready();
                if let Some(h) = r.hard {
                    self.log.save_hard(h).unwrap();
                }
                if let Some(last) = r.entries.last() {
                    self.log.append(&r.entries).unwrap();
                    self.raft.persisted(last.index);
                }
                let idle = r.entries.is_empty() && r.messages.is_empty() && r.committed.is_empty();
                self.applied.extend(r.committed);
                sent.extend(r.messages.into_iter().map(|(to, m)| (self.raft.id, to, m)));
                if idle {
                    return sent;
                }
            }
        }

        fn start_compaction(&mut self) -> NewLog {
            let applied = self.applied.last().unwrap().index;
            self.raft.compact(applied / 2);
            self.log.drop_applied(applied).unwrap().unwrap()
        }

        fn end_compaction(&mut self, new: &NewLog) {
            new.write().unwrap();
            self.log.finish_compaction().unwrap();
        }

        fn on_disk(&self) -> Vec<Entry> {
            Log::open(&self.log.dir).unwrap().2
        }
    }

    fn deliver(running: &mut [Replica], held: &mut VecDeque<Option<(usize, Msg)>>) {
        loop {
            let sent: Vec<_> = running.iter_mut().flat_map(Replica::drain).collect();
            if sent.is_empty() {
                return;
            }
            for (from, to, m) in sent {
                running.iter_mut().find(|r| r.raft.id == to).map_or(&mut *held, |r| &mut r.queue).push_back(Some((from, m)));
            }
        }
    }

    fn run(running: &mut [Replica], held: &mut VecDeque<Option<(usize, Msg)>>, ticks: u32) {
        for _ in 0..ticks {
            running.iter_mut().for_each(|r| r.queue.push_back(None));
            held.push_back(None);
            deliver(running, held);
        }
    }

    fn cluster_with_writes() -> Vec<Replica> {
        let mut all: Vec<Replica> = (0..3).map(Replica::new).collect();
        run(&mut all, &mut VecDeque::new(), 3 * raft::ELECTION);
        write(&mut all, 0..20);
        all
    }

    fn write(running: &mut [Replica], values: std::ops::Range<u8>) {
        let leader = running.iter_mut().find(|r| r.raft.is_leader()).unwrap();
        values.for_each(|v| assert!(leader.raft.propose(Bytes::from(vec![v])).is_some()));
        run(running, &mut VecDeque::new(), raft::HEARTBEAT);
    }

    fn values(r: &Replica) -> Vec<u8> {
        r.applied.iter().filter_map(|e| e.data.first().copied()).collect()
    }

    fn leaders(all: &[Replica]) -> Vec<(Option<usize>, u64)> {
        all.iter().map(|r| (r.raft.leader, r.raft.term())).collect()
    }

    #[test]
    fn a_stall_of_every_node_keeps_the_leader() {
        let mut all = cluster_with_writes();
        let before = leaders(&all);
        for _ in 0..5 {
            all.iter_mut().for_each(|r| r.queue.extend((0..HOLD).map(|_| None)));
            deliver(&mut all, &mut VecDeque::new());
            assert_eq!(leaders(&all), before);
        }
        all.iter().for_each(|r| fs::remove_dir_all(&r.log.dir).unwrap());
    }

    #[test]
    fn raft_goes_on_while_every_node_waits_for_its_compaction() {
        let mut all = cluster_with_writes();
        let before = leaders(&all);
        let held: Vec<_> = all.iter_mut().map(Replica::start_compaction).collect();
        for t in 0..HOLD as u8 {
            write(&mut all, 20 + t..21 + t);
            assert_eq!(leaders(&all), before);
        }
        for (r, rest) in all.iter_mut().zip(held) {
            assert_eq!(values(r), (0..60).collect::<Vec<_>>());
            r.end_compaction(&rest);
        }
        write(&mut all, 60..61);
        for r in &all {
            assert!(r.on_disk() == r.applied[r.applied.len() - 42..], "the entry applied last at the start, and all since");
            fs::remove_dir_all(&r.log.dir).unwrap();
        }
    }

    #[test]
    fn a_compaction_that_ends_under_a_new_leader_keeps_its_log() {
        let mut all = cluster_with_writes();
        let at = all.iter().position(|r| r.raft.is_leader()).unwrap();
        let mut old = all.remove(at);
        old.raft.propose(Bytes::from_static(&[99])).unwrap();
        drop(old.drain());
        let rest = old.start_compaction();
        run(&mut all, &mut VecDeque::new(), HOLD);
        write(&mut all, 20..30);
        assert_eq!(old.on_disk().last().unwrap().data[..], [99]);
        all.push(old);
        run(&mut all, &mut VecDeque::new(), raft::ELECTION);
        assert!(!all[2].raft.is_leader());
        all[2].end_compaction(&rest);
        for r in &mut all {
            assert_eq!(values(r), (0..30).collect::<Vec<_>>());
            assert!(r.applied.ends_with(&r.on_disk()));
            let rest = r.start_compaction();
            r.end_compaction(&rest);
            assert!(r.on_disk() == r.applied[r.applied.len() - 1..]);
            fs::remove_dir_all(&r.log.dir).unwrap();
        }
    }

    #[test]
    fn a_snapshot_from_a_later_term_raises_the_saved_term() {
        let (dir, _) = compacted(50, 47);
        let hard = |term, vote| HardState { term, vote };
        for (saved, snapshot_term, expected) in [(hard(2, Some(1)), 3, hard(3, None)), (hard(3, Some(1)), 3, hard(3, Some(1))), (hard(4, Some(2)), 3, hard(4, Some(2)))] {
            Log::open(&dir).unwrap().0.save_hard(saved).unwrap();
            assert!(trim_log(&dir, 60, snapshot_term).unwrap());
            assert!(Log::open(&dir).unwrap().1 == expected, "snapshot of term {snapshot_term}");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn snapshots_keep_the_log_after_them() {
        let e = |index: u64, term: u64| Entry { term, index, data: Bytes::from(vec![index as u8; 10]) };
        let with = |entries: &[Entry]| {
            let dir = std::env::temp_dir().join(format!("objelith-raftlog-{}", uuid::Uuid::new_v4()));
            fs::create_dir_all(&dir).unwrap();
            Log::open(&dir).unwrap().0.append(entries).unwrap();
            dir
        };
        let left = |dir: &Path| Log::open(dir).unwrap().2;
        // The log holds the snapshot's entry: what follows stays.
        let dir = with(&[e(3, 1), e(4, 1), e(5, 2), e(6, 2)]);
        assert!(trim_log(&dir, 4, 1).unwrap());
        assert_eq!(left(&dir), [e(5, 2), e(6, 2)]);
        // Again, as after a crash before the snapshot was removed: the log continues it.
        assert!(trim_log(&dir, 4, 1).unwrap());
        assert_eq!(left(&dir), [e(5, 2), e(6, 2)]);
        // The node is past a snapshot through 3.
        assert!(!trim_log(&dir, 3, 1).unwrap());
        assert_eq!(left(&dir), [e(5, 2), e(6, 2)]);
        // Entry 6 of another term: the log diverged, and goes.
        assert!(trim_log(&dir, 6, 3).unwrap());
        assert!(left(&dir).is_empty());
        // A log that ends before the snapshot goes too.
        let behind = with(&[e(1, 1), e(2, 1)]);
        assert!(trim_log(&behind, 9, 2).unwrap());
        assert!(left(&behind).is_empty());
        for d in [dir, behind] {
            fs::remove_dir_all(d).unwrap();
        }
    }
}
