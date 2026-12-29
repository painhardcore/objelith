//! The disk set and erasure-coded blobs.
//!
//! A server runs on disks given in a fixed order, in one or more pools. Each local disk holds a
//! full copy of the metadata (see `store.rs`). A blob lives in one pool of N disks, one shard on
//! each: it is cut into blocks of `BLOCK` bytes; each block is split into K data shards and gets
//! M parity shards (Reed-Solomon), N = K + M. Any K shards of a block rebuild it, so any M disks
//! of the pool can fail. A blob id carries its pool's tag in its top 16 bits.
//!
//! Shard file layout, `<disk>/blobs/<xx>/<id>`: for each block, the shard's bytes followed by
//! their CRC32C, little-endian. Every read checks the CRCs and rebuilds a block from other
//! shards when one is missing or corrupt. One disk means K = 1, M = 0: the shard is the blob.
//!
//! `<disk>/format.json` records the disk's pool: its id, the disk count, the parity and the disk's
//! place.

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    os::fd::AsRawFd,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use reed_solomon_simd::ReedSolomonEncoder;
use serde::{Deserialize, Serialize};

use crate::{
    checksum::Crc32c,
    cluster::{Chunk, Endpoint, Peer},
    pool::BufPool,
    threads,
};

/// Bytes of blob per block. Shards of a block are read and written whole.
pub const BLOCK: usize = 1 << 20;

/// How often the disks of a node that failed are checked for an answer, and how long the
/// answer may take.
const NODE_PROBE_EVERY: Duration = Duration::from_secs(10);
const NODE_PROBE_LIMIT: Duration = Duration::from_secs(3);
/// How long a node may take to accept the next chunk of a shard upload: a node that takes
/// longer is written around, as an offline disk is, rather than holding up the whole write.
const REMOTE_SEND: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Format {
    set: String,
    disks: usize,
    parity: usize,
    index: usize,
}

pub struct Pool {
    pub start: usize,
    pub len: usize,
    /// K: data shards per block.
    pub data: usize,
    /// M: parity shards per block.
    pub parity: usize,
    /// In the top 16 bits of the id of every blob in the pool; derived from the pool's set id,
    /// so it stays when other pools come or go.
    pub tag: u16,
}

/// Too few disks are online for a read or a write. Clients get 503, not 500: the server works,
/// the disks are missing.
#[derive(Debug)]
pub struct NoQuorum(String);

impl std::fmt::Display for NoQuorum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoQuorum {}

fn no_quorum(message: String) -> io::Error {
    io::Error::other(NoQuorum(message))
}

impl Pool {
    pub fn disks(&self) -> std::ops::Range<usize> {
        self.start..self.start + self.len
    }

    fn id(&self, random: u128) -> u128 {
        (self.tag as u128) << 112 | random & ((1 << 112) - 1)
    }

    /// How many disks a write must reach: K, or K + 1 when K = M, so two halves of the pool
    /// cannot both accept writes.
    pub fn write_quorum(&self) -> usize {
        if self.data == self.parity { self.data + 1 } else { self.data }
    }

    fn enough(&self, done: usize) -> io::Result<()> {
        if done < self.write_quorum() {
            return Err(no_quorum(format!("only {done} of {} disks took the write; it needs {}", self.len, self.write_quorum())));
        }
        Ok(())
    }

    /// Bytes of each shard of a block of `block_len` bytes, rounded up to a multiple of 64.
    /// Reed-Solomon only needs an even length, but shard files are laid out by this rounding,
    /// so changing it breaks every existing blob.
    fn shard_len(&self, block_len: usize) -> usize {
        block_len.div_ceil(self.data).next_multiple_of(64)
    }

    fn shard_offset(&self, b: u64) -> u64 {
        b * (self.shard_len(BLOCK) + 4) as u64
    }

    pub fn shard_file_len(&self, len: u64) -> u64 {
        let (full, rest) = (len / BLOCK as u64, (len % BLOCK as u64) as usize);
        self.shard_offset(full) + if rest > 0 { (self.shard_len(rest) + 4) as u64 } else { 0 }
    }
}

static PARITY_POOL: BufPool = BufPool::new(32);

pub(crate) fn trim_pools() -> usize {
    POOL.trim() + PARITY_POOL.trim()
}

/// Pooled shard buffer for RS parity / padded data shards. Wrapped in `Bytes::from_owner` so it
/// returns to `PARITY_POOL` only after all slices (including remote shard uploads) drop.
struct ParityBuf(Vec<u8>);

impl ParityBuf {
    fn take(cap: usize) -> Vec<u8> {
        PARITY_POOL.take_with_cap(cap).unwrap_or_else(|| Vec::with_capacity(cap))
    }
}

impl AsRef<[u8]> for ParityBuf {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for ParityBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if v.capacity() >= 4096 && v.capacity() <= BLOCK + 4096 {
            PARITY_POOL.put(v);
        }
    }
}

impl Pool {
    /// The disk holding shard `i` of blob `id`. Placement rotates with the id, so every disk
    /// holds data shards and serves reads, not only the first K.
    pub fn disk_of(&self, id: u128, i: usize) -> usize {
        self.start + (i + (id as u64 % self.len as u64) as usize) % self.len
    }

    fn shard_on(&self, id: u128, d: usize) -> usize {
        (d + self.len - self.disk_of(id, 0)) % self.len
    }

    /// The N shards of a block: K data shards, zero-padded, then M parity shards. Data shards
    /// that need no padding are slices of `block`, so a remote disk's upload holds no copy.
    fn encode(&self, block: &Bytes) -> io::Result<Vec<Bytes>> {
        let s = self.shard_len(block.len());
        let mut shards: Vec<Bytes> = Vec::with_capacity(self.len);
        for i in 0..self.data {
            let part = block.slice((i * s).min(block.len())..((i + 1) * s).min(block.len()));
            if part.len() == s {
                shards.push(part);
            } else {
                let mut padded = ParityBuf::take(s);
                padded.extend_from_slice(&part);
                padded.resize(s, 0);
                shards.push(Bytes::from_owner(ParityBuf(padded)));
            }
        }
        if self.parity > 0 {
            ENCODER
                .with_borrow_mut(|enc| {
                    let enc = match enc {
                        Some(e) => {
                            e.reset(self.data, self.parity, s)?;
                            e
                        }
                        None => enc.insert(ReedSolomonEncoder::new(self.data, self.parity, s)?),
                    };
                    for shard in &shards {
                        enc.add_original_shard(shard)?;
                    }
                    let result = enc.encode()?;
                    for parity in result.recovery_iter() {
                        let mut buf = ParityBuf::take(parity.len());
                        buf.extend_from_slice(parity);
                        shards.push(Bytes::from_owner(ParityBuf(buf)));
                    }
                    Ok::<_, reed_solomon_simd::Error>(())
                })
                .map_err(io::Error::other)?;
        }
        Ok(shards)
    }
}

thread_local! {
    /// Reused for every block: a fresh encoder allocates and page-faults work memory each time.
    static ENCODER: RefCell<Option<ReedSolomonEncoder>> = const { RefCell::new(None) };
}

pub struct Disks {
    pub endpoints: Vec<Endpoint>,
    /// Milliseconds since `START` until which each disk is offline: 0 for an online disk,
    /// `u64::MAX` for a local disk that failed, until it passes a [`Disks::probe`].
    down_until: Vec<AtomicU64>,
    /// The `format.json` of each local disk, so only the same disk, or an empty one replacing it,
    /// comes back. `None` for remote disks.
    formats: Vec<Option<Format>>,
    /// Per disk, whether it belongs on the root file system. One that does not, and is there,
    /// lost its mount: formatting it would put shards on the system disk.
    on_root_ok: Vec<bool>,
    /// Per disk, whether it holds current metadata: a local disk online at startup, until it
    /// fails, and again once the healer has copied the metadata onto it.
    meta_current: Vec<AtomicBool>,
    pub pools: Vec<Pool>,
    /// Per disk, bytes free for blobs, as last seen; `u64::MAX` until known.
    free: Vec<AtomicU64>,
    /// Per disk, the file system's size, as last seen; `u64::MAX` until known, and from nodes of
    /// older versions, which don't tell it.
    total: Vec<AtomicU64>,
    draining: Mutex<Vec<u16>>,
    /// Blobs a read found damaged, for the healer: (id, len).
    heal: Mutex<Option<mpsc::Sender<(u128, u64)>>>,
    rt: Option<tokio::runtime::Handle>,
    /// Per disk, whether a write may have missed it since the last check.
    missed: Vec<AtomicBool>,
    /// Per disk, the smallest shard the healer found no room for; `u64::MAX` if none.
    no_room_for: Vec<AtomicU64>,
}

static START: LazyLock<Instant> = LazyLock::new(Instant::now);

fn now_ms() -> u64 {
    START.elapsed().as_millis() as u64
}

/// MinIO's default parity for a set of `n` disks.
pub fn default_parity(n: usize) -> usize {
    match n {
        1 => 0,
        2..=3 => 1,
        4..=5 => 2,
        6..=7 => 3,
        _ => 4,
    }
}

/// Bytes free for an unprivileged user on the file system holding `dir`, and its size (as `df`
/// counts it: blocks reserved for root included).
pub fn free_bytes(dir: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).map_err(io::Error::other)?;
    // SAFETY: statvfs only writes to `st`, which zeroed is a valid value of.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `path` is NUL-terminated and `st` is valid for writes.
    if unsafe { libc::statvfs(path.as_ptr(), &mut st) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((st.f_bavail as u64 * st.f_frsize as u64, st.f_blocks as u64 * st.f_frsize as u64))
}

fn metadata_reserve(total: u64) -> u64 {
    (total / 20).min(1 << 30)
}

fn full(free: u64) -> io::Error {
    io::Error::new(ErrorKind::StorageFull, format!("the disk is full: {} MiB free, which are kept for metadata", free >> 20))
}

pub fn is_full(e: &io::Error) -> bool {
    matches!(e.kind(), ErrorKind::StorageFull | ErrorKind::QuotaExceeded)
}

pub fn room_on(dir: &Path) -> io::Result<()> {
    let (free, total) = free_bytes(dir)?;
    if free > metadata_reserve(total) { Ok(()) } else { Err(full(free)) }
}

pub async fn disk_space(e: &Endpoint) -> io::Result<(u64, Option<u64>)> {
    match e {
        Endpoint::Local(dir) => {
            let dir = dir.clone();
            let (free, total) = tokio::task::spawn_blocking(move || free_bytes(&dir)).await.map_err(io::Error::other)??;
            Ok((free, Some(total)))
        }
        Endpoint::Remote { node, path } => node.free(path).await,
    }
}

/// Bytes the disk speed test writes and reads back unless told otherwise, and the most it may.
pub const SPEED_TEST_BYTES: u64 = 256 << 20;
// A disk must finish within the minute a silent node connection is given.
pub const SPEED_TEST_MAX_BYTES: u64 = 1 << 30;

/// How fast `dir`'s disk writes and then reads a file of `bytes`, rounded up to 4 MiB, in bytes
/// a second: written in 4 MiB pieces and synced, then dropped from the page cache, so the read
/// comes from the disk. A file larger than the disk's cache measures the disk, not the cache.
pub fn speed(dir: &Path, bytes: u64) -> io::Result<(f64, f64)> {
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    let pieces = bytes.clamp(1, SPEED_TEST_MAX_BYTES).div_ceil(4 << 20);
    let bytes = pieces * (4 << 20);
    if free_bytes(dir)?.0 < 2 * bytes {
        return Err(io::Error::other(format!("less than {} MiB free, too little to test", (2 * bytes) >> 20)));
    }
    let path = dir.join("speedtest.tmp");
    let run = || -> io::Result<(f64, f64)> {
        let piece = vec![0x5a_u8; 4 << 20];
        let start = std::time::Instant::now();
        let mut f = File::create(&path)?;
        for _ in 0..pieces {
            f.write_all(&piece)?;
        }
        f.sync_all()?;
        let write = bytes as f64 / start.elapsed().as_secs_f64();
        // SAFETY: a plain advice call on an open descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        let mut buf = vec![0; piece.len()];
        let start = std::time::Instant::now();
        let mut f = File::open(&path)?;
        while f.read(&mut buf)? > 0 {}
        Ok((write, bytes as f64 / start.elapsed().as_secs_f64()))
    };
    let r = run();
    match fs::remove_file(&path) {
        Err(e) if e.kind() != ErrorKind::NotFound => warn!("cannot remove {}: {e}", path.display()),
        _ => {}
    }
    r
}

pub async fn disk_speed(e: &Endpoint, bytes: u64) -> io::Result<(f64, f64)> {
    match e {
        Endpoint::Local(dir) => {
            let dir = dir.clone();
            tokio::task::spawn_blocking(move || speed(&dir, bytes)).await.map_err(io::Error::other)?
        }
        Endpoint::Remote { node, path } => node.speed(path, bytes).await,
    }
}

/// Local disks are measured this often, since small objects are refused by what was last seen.
const MEASURE_LOCAL_SECS: u64 = 1;
/// Every disk is measured, and local ones have their format checked, this often.
const CHECK_ALL_SECS: u64 = 30;

pub async fn watch_free(disks: Arc<Disks>) {
    let mut seconds = 0u64;
    loop {
        let check_all = seconds.is_multiple_of(CHECK_ALL_SECS);
        for d in (0..disks.len()).filter(|&d| check_all || disks.local(d).is_some()) {
            match disk_space(&disks.endpoints[d]).await {
                Ok((free, total)) => {
                    disks.free[d].store(free, Ordering::Relaxed);
                    disks.total[d].store(total.unwrap_or(u64::MAX), Ordering::Relaxed);
                    if !check_all {
                        continue;
                    }
                    let disks = disks.clone();
                    if let Err(e) = tokio::task::spawn_blocking(move || disks.check_format(d)).await {
                        warn!("checking disk {d}: {e}");
                    }
                }
                // A local disk that cannot say is failing, or gone, as when it was replaced.
                Err(e) if disks.local(d).is_some() && disks.is_online(d) => disks.fail(d, &format!("free space: {e}")),
                // An unreachable node is reported where its disks are used.
                Err(_) => {}
            }
        }
        tokio::time::sleep(Duration::from_secs(MEASURE_LOCAL_SECS)).await;
        seconds += MEASURE_LOCAL_SECS;
    }
}

/// Brings back the disks of other nodes that failed, once their node answers and finds them
/// working. Until then writes go around them: a node that hangs would hold up each write that
/// tried it for the stall limit.
pub async fn watch_nodes(disks: Arc<Disks>) {
    loop {
        tokio::time::sleep(NODE_PROBE_EVERY).await;
        let mut unreachable = Vec::new();
        for d in 0..disks.len() {
            let Endpoint::Remote { node, path } = &disks.endpoints[d] else { continue };
            if disks.down_until[d].load(Ordering::Acquire) != u64::MAX || unreachable.contains(&&node.base) {
                continue;
            }
            match tokio::time::timeout(NODE_PROBE_LIMIT, node.free(path)).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) if is_disk_error(&e) => continue,
                _ => {
                    unreachable.push(&node.base);
                    continue;
                }
            }
            if disks.bring_online(d) {
                info!("disk {} is back online", disks.endpoints[d]);
            }
        }
    }
}

pub fn shard_path(disk: &Path, id: u128) -> PathBuf {
    disk.join("blobs").join(format!("{:02x}", id as u8)).join(format!("{id:032x}"))
}

/// Shard files on a local disk last written over `age` ago: (id, bytes). Removes the temporary
/// files of writes (`<id>.put-*`, and `<id>.heal` of older versions' rebuilds) last written
/// over `age` ago: no metadata references them, so they belong to writes that died or stalled.
pub fn old_shards(disk: &Path, age: Duration) -> io::Result<Vec<(u128, u64)>> {
    let (mut out, mut temp_n, mut temp_bytes) = (Vec::new(), 0, 0);
    for dir in fs::read_dir(disk.join("blobs"))? {
        for f in fs::read_dir(dir?.path())? {
            let f = f?;
            let name = f.file_name();
            let Some(name) = name.to_str() else { continue };
            let (hex, temp) = match name.split_once('.') {
                None => (name, false),
                Some((hex, ext)) if ext == "heal" || ext.starts_with("put-") => (hex, true),
                Some(_) => continue,
            };
            let Some(id) = u128::from_str_radix(hex, 16).ok().filter(|id| format!("{id:032x}") == hex) else { continue };
            let m = match f.metadata() {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            if !m.modified()?.elapsed().is_ok_and(|e| e >= age) {
                continue;
            }
            if !temp {
                out.push((id, m.len()));
                continue;
            }
            match fs::remove_file(f.path()) {
                Ok(()) => (temp_n, temp_bytes) = (temp_n + 1, temp_bytes + m.len()),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => warn!("cannot remove {}: {e}", f.path().display()),
            }
        }
    }
    if temp_n > 0 {
        info!("removed {temp_n} temporary shard files, {temp_bytes} bytes, from {}", disk.display());
    }
    Ok(out)
}

/// Whether a local disk holds any shard file, finished or still being written.
pub fn holds_shards(disk: &Path) -> io::Result<bool> {
    for dir in fs::read_dir(disk.join("blobs"))? {
        if fs::read_dir(dir?.path())?.next().is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn device(path: &Path) -> io::Result<u64> {
    let mut p = path;
    loop {
        match fs::metadata(p) {
            Ok(m) => return Ok(m.dev()),
            Err(e) if e.kind() == ErrorKind::NotFound => p = p.parent().ok_or(e)?,
            Err(e) => return Err(e),
        }
    }
}

fn read_format(dir: &Path) -> io::Result<Option<Format>> {
    match fs::read(dir.join("format.json")) {
        Ok(b) => serde_json::from_slice(&b).map(Some).map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("format.json: {e}"))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_format(dir: &Path, f: &Format) -> io::Result<()> {
    let tmp = dir.join("format.json.tmp");
    fs::write(&tmp, serde_json::to_vec(f).expect("formats serialize"))?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, dir.join("format.json"))?;
    File::open(dir)?.sync_all()
}

fn on_root(dir: &Path) -> bool {
    device(dir).ok() == fs::metadata("/").map(|m| m.dev()).ok()
}

fn make_blob_dirs(dir: &Path) -> io::Result<()> {
    (0..=255u8).try_for_each(|x| fs::create_dir_all(dir.join("blobs").join(format!("{x:02x}"))))
}

fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(path.parent().expect("shard paths have a parent"))?.sync_all()
}

struct OpenPool {
    pool: Pool,
    down_until: Vec<AtomicU64>,
    /// What each local disk's `format.json` says, or must say once the disk is there.
    formats: Vec<Option<Format>>,
    /// Whether some of this node's disks are on a file system of their own.
    mounted: bool,
    /// Whether this node's disks were all empty.
    new: bool,
}

fn open_pool(endpoints: &[Endpoint], parity: Option<usize>, set: Option<String>, cluster: bool, create: bool) -> Result<OpenPool, String> {
    let n = endpoints.len();
    // A disk whose mount failed is an empty directory on the root file system. When another of
    // this node's disks is on a file system of its own, such a directory is not formatted, so
    // that shards do not fill the system disk.
    let mounted = endpoints.iter().any(|e| matches!(e, Endpoint::Local(p) if !on_root(p)));
    let mut formats = Vec::new();
    for e in endpoints {
        let f = match e {
            Endpoint::Local(p) => read_format(p),
            Endpoint::Remote { .. } => Ok(None),
        };
        if let Err(err) = &f {
            warn!("disk {e} is offline: {err}");
        }
        formats.push(f);
    }
    let known: Vec<&Format> = formats.iter().filter_map(|f| f.as_ref().ok()?.as_ref()).collect();
    let set = match known.first() {
        Some(f) => {
            if known.iter().any(|o| o.set != f.set || o.disks != f.disks || o.parity != f.parity) {
                return Err("the disks belong to different sets".into());
            }
            if f.disks != n {
                return Err(format!("the set has {} disks, but {n} were given", f.disks));
            }
            if parity.is_some_and(|p| p != f.parity) {
                return Err(format!("the set was created with parity {}; it cannot change", f.parity));
            }
            if set.as_ref().is_some_and(|s| *s != f.set) {
                return Err("this node's disks belong to another set: every node needs the same endpoint list".into());
            }
            Format { set: f.set.clone(), disks: n, parity: f.parity, index: 0 }
        }
        None => Format { set: set.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()), disks: n, parity: parity.unwrap_or_else(|| default_parity(n)), index: 0 },
    };
    // Empty disks look the same on a first start and when no drive got mounted.
    let new = known.is_empty() && endpoints.iter().any(|e| matches!(e, Endpoint::Local(_)));
    let names = || endpoints.iter().filter(|e| matches!(e, Endpoint::Local(_))).map(|e| e.to_string()).collect::<Vec<_>>().join(", ");
    if new && !create {
        return Err(format!("no disk of {} holds a pool, and OBJELITH_CREATE_POOLS=off: check that the drives are mounted, or unset it to create a new, empty pool", names()));
    }
    if set.parity > n / 2 {
        return Err(format!("parity {} is more than half of {n} disks", set.parity));
    }
    // Losing a node must not lose more shards of a block than parity covers.
    let mut per_node: Vec<(String, usize)> = Vec::new();
    for e in endpoints {
        let node = match e {
            Endpoint::Local(_) => String::new(),
            Endpoint::Remote { node, .. } => node.base.clone(),
        };
        match per_node.iter_mut().find(|(b, _)| *b == node) {
            Some((_, c)) => *c += 1,
            None => per_node.push((node, 1)),
        }
    }
    if let Some((node, c)) = per_node.iter().find(|(_, c)| *c > set.parity).filter(|_| cluster || per_node.len() > 1) {
        let node = if node.is_empty() { "this node" } else { node };
        return Err(format!("{node} holds {c} disks, more than the parity of {}: losing it would lose data; raise OBJELITH_PARITY or spread the disks", set.parity));
    }
    let format = |index: usize| Format { set: set.set.clone(), disks: n, parity: set.parity, index };
    let mut down_until = Vec::new();
    let mut created_local = false;
    for (i, (e, f)) in endpoints.iter().zip(formats).enumerate() {
        let up = match (e, f) {
            (Endpoint::Remote { .. }, _) => true,
            (Endpoint::Local(p), Ok(Some(f))) if f.index != i => return Err(format!("disk {} is disk {} of the set; give the disks in their original order", p.display(), f.index + 1)),
            (Endpoint::Local(_), Ok(Some(_))) => true,
            (Endpoint::Local(p), Ok(None)) if mounted && on_root(p) => {
                warn!("disk {e} is offline: it is on the root file system, unlike the other disks, so it is not formatted; mount its disk there");
                false
            }
            (Endpoint::Local(p), Ok(None)) => match fs::create_dir_all(p).and_then(|()| write_format(p, &format(i))) {
                Ok(()) => {
                    created_local = true;
                    true
                }
                Err(err) => {
                    warn!("disk {e} is offline: {err}");
                    false
                }
            },
            (Endpoint::Local(_), Err(_)) => false,
        };
        if let (true, Endpoint::Local(p)) = (up, e) {
            make_blob_dirs(p).map_err(|err| format!("{}: {err}", p.display()))?;
        }
        down_until.push(AtomicU64::new(if up { 0 } else { u64::MAX }));
    }
    if new && created_local {
        info!("created a new, empty pool on {}", names());
    }
    let tag = u16::from_be_bytes(crate::auth::hmac(b"objelith pool", set.set.as_bytes())[..2].try_into().expect("2 bytes"));
    let formats = endpoints.iter().enumerate().map(|(i, e)| matches!(e, Endpoint::Local(_)).then(|| format(i))).collect();
    Ok(OpenPool { pool: Pool { start: 0, len: n, data: n - set.parity, parity: set.parity, tag }, down_until, formats, mounted, new })
}

/// A shard file written past the page cache (O_DIRECT), so its data reaches the disk while the
/// upload streams and the closing sync has little left to do. It must be from the first byte:
/// leaving even the first 1 MiB in the page cache lost the whole gain. Writes are staged in a 4
/// KiB-aligned 1 MiB buffer, as O_DIRECT needs, and the unaligned tail goes through the page
/// cache at `finish`. Staging buffers are reused, not zeroed: only staged bytes are written.
/// Where the file system refuses O_DIRECT (tmpfs), or the device rejects a write, it writes
/// through the page cache.
pub struct Direct {
    file: File,
    pos: u64,
    /// While O_DIRECT is on: the staging buffer, the offset in it where alignment starts, and the
    /// bytes staged.
    stage: Option<(Vec<u8>, usize, usize)>,
}

impl Direct {
    const SIZE: usize = 1 << 20;
    const ALIGN: usize = 4096;

    pub fn new(file: File) -> Direct {
        let refused = set_direct(&file, true).is_err();
        let stage = (!refused).then(|| {
            let buf = pooled();
            let start = buf.as_ptr().align_offset(Self::ALIGN);
            (buf, start, 0)
        });
        Direct { file, pos: 0, stage }
    }

    pub fn write(&mut self, mut data: &[u8]) -> io::Result<()> {
        while !data.is_empty() {
            let Some((buf, start, len)) = &mut self.stage else {
                return self.write_through(data);
            };
            let n = (Self::SIZE - *len).min(data.len());
            let at = *start + *len;
            buf[at..at + n].copy_from_slice(&data[..n]);
            *len += n;
            data = &data[n..];
            if *len == Self::SIZE {
                self.flush(Self::SIZE)?;
            }
        }
        Ok(())
    }

    /// Writes `a` followed by `b`, issuing a single `pwritev` when writing through the page cache.
    pub fn write_pair(&mut self, a: &[u8], b: &[u8]) -> io::Result<()> {
        if self.stage.is_some() {
            self.write(a)?;
            return self.write(b);
        }
        let fd = self.file.as_raw_fd();
        let (mut s0, mut s1) = (a, b);
        while !s0.is_empty() || !s1.is_empty() {
            let iovs = [
                libc::iovec { iov_base: s0.as_ptr().cast_mut().cast(), iov_len: s0.len() },
                libc::iovec { iov_base: s1.as_ptr().cast_mut().cast(), iov_len: s1.len() },
            ];
            let (ptr, cnt) = if s0.is_empty() { (&iovs[1] as *const _, 1) } else if s1.is_empty() { (&iovs[0] as *const _, 1) } else { (iovs.as_ptr(), 2) };
            // SAFETY: both slices stay valid for the duration of the syscall.
            let n = unsafe { libc::pwritev(fd, ptr, cnt, self.pos as libc::off_t) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                return Err(io::Error::new(ErrorKind::WriteZero, "pwritev wrote 0 bytes"));
            }
            let written = n as usize;
            self.pos += written as u64;
            if written >= s0.len() {
                let rest = written - s0.len();
                s0 = &[];
                s1 = &s1[rest..];
            } else {
                s0 = &s0[written..];
            }
        }
        Ok(())
    }

    fn write_through(&mut self, data: &[u8]) -> io::Result<()> {
        self.file.write_all_at(data, self.pos)?;
        self.pos += data.len() as u64;
        Ok(())
    }

    /// Writes the first `n` staged bytes, a multiple of the alignment.
    fn flush(&mut self, n: usize) -> io::Result<()> {
        let (buf, start, len) = self.stage.as_mut().expect("only staged bytes are flushed");
        match self.file.write_all_at(&buf[*start..*start + n], self.pos) {
            Ok(()) => {
                self.pos += n as u64;
                buf.copy_within(*start + n..*start + *len, *start);
                *len -= n;
                Ok(())
            }
            // The device wants a larger alignment: write the rest through the page cache.
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) => self.leave_direct(),
            Err(e) => Err(e),
        }
    }

    fn leave_direct(&mut self) -> io::Result<()> {
        set_direct(&self.file, false)?;
        let (buf, start, len) = self.stage.take().expect("staging while O_DIRECT is on");
        let res = self.write_through(&buf[start..start + len]);
        recycle(buf);
        res
    }

    pub fn finish(&mut self) -> io::Result<()> {
        if let Some((_, _, len)) = self.stage {
            let aligned = len / Self::ALIGN * Self::ALIGN;
            if aligned > 0 {
                self.flush(aligned)?;
            }
            if self.stage.is_some() {
                self.leave_direct()?;
            }
        }
        self.file.sync_data()
    }
}

impl Drop for Direct {
    fn drop(&mut self) {
        if let Some((buf, _, _)) = self.stage.take() {
            recycle(buf);
        }
    }
}

/// Length of every pooled buffer: a staging buffer of `Direct`, or a block read with its last
/// CRC, `k * s + 4` bytes, for K up to 63 (`s` is rounded up to 64 bytes, so `k * s < BLOCK +
/// 64 * k`).
const POOLED: usize = BLOCK + 4096;
const _: () = assert!(Direct::SIZE + Direct::ALIGN <= POOLED);

/// Idle buffers of `POOLED` bytes. They are reused, not zeroed: users overwrite what they use.
static POOL: BufPool = BufPool::new(64);

static READING: Mutex<BTreeMap<u128, usize>> = Mutex::new(BTreeMap::new());

/// Keeps the shards of its blobs from removal while it lives, on every node.
pub struct Reading(Vec<u128>);

impl Reading {
    pub fn new(ids: Vec<u128>) -> Reading {
        let mut reading = READING.lock().expect("no panics under the lock");
        for &id in &ids {
            *reading.entry(id).or_default() += 1;
        }
        Reading(ids)
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        let mut reading = READING.lock().expect("no panics under the lock");
        for id in &self.0 {
            if let Some(n) = reading.get_mut(id) {
                *n -= 1;
                if *n == 0 {
                    reading.remove(id);
                }
            }
        }
    }
}

/// Which of blobs `ids` a read on this node streams.
pub fn read_here(ids: &[u128]) -> Vec<u128> {
    let reading = READING.lock().expect("no panics under the lock");
    ids.iter().copied().filter(|id| reading.contains_key(id)).collect()
}

fn pooled() -> Vec<u8> {
    POOL.take().unwrap_or_else(|| vec![0; POOLED])
}

fn recycle(buf: Vec<u8>) {
    // At most 64 idle buffers (64 MiB) kept, shared by shard writes and block reads;
    // more at once allocate and free their own.
    if buf.len() == POOLED {
        POOL.put(buf);
    }
}

/// `len` bytes to read into, from the pool when they fit; back to the pool when dropped, as
/// when the last `Bytes` made from it with `Bytes::from_owner` is.
pub struct ReadBuf {
    buf: Vec<u8>,
    len: usize,
}

/// Reads under 64 KiB, as of small objects, get their own buffer rather than tie up a pooled 1 MiB.
pub fn read_buf(n: usize) -> ReadBuf {
    ReadBuf { buf: if (64 << 10..=POOLED).contains(&n) { pooled() } else { vec![0; n] }, len: n }
}

impl ReadBuf {
    pub fn truncate(&mut self, n: usize) {
        self.len = self.len.min(n);
    }
}

impl AsRef<[u8]> for ReadBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl AsMut<[u8]> for ReadBuf {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.buf[..self.len]
    }
}

impl Drop for ReadBuf {
    fn drop(&mut self) {
        recycle(std::mem::take(&mut self.buf));
    }
}

fn set_direct(f: &File, on: bool) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: fcntl on an open descriptor reads and sets its flags; no memory of ours is touched.
    let ok = unsafe {
        let flags = libc::fcntl(f.as_raw_fd(), libc::F_GETFL);
        flags >= 0 && libc::fcntl(f.as_raw_fd(), libc::F_SETFL, if on { flags | libc::O_DIRECT } else { flags & !libc::O_DIRECT }) == 0
    };
    if ok { Ok(()) } else { Err(io::Error::last_os_error()) }
}

pub enum Sink {
    Local(LocalSink),
    Remote { tx: tokio::sync::mpsc::Sender<Chunk>, task: tokio::task::JoinHandle<io::Result<()>> },
}

/// A local shard file written as `tmp`, renamed to `path` when finished; removed if dropped
/// before.
pub struct LocalSink {
    dio: Direct,
    tmp: PathBuf,
    path: PathBuf,
    done: bool,
}

impl Drop for LocalSink {
    fn drop(&mut self) {
        if !self.done
            && let Err(e) = fs::remove_file(&self.tmp)
            && e.kind() != ErrorKind::NotFound
        {
            warn!("cannot remove {}: {e}", self.tmp.display());
        }
    }
}

struct Finished {
    durable: Vec<usize>,
    /// A disk, itself fine, where the orphan sweep removed the temporary file of a write idle for
    /// over an hour.
    swept: Option<(usize, io::Error)>,
}

/// Tells a client more than the missing quorum it led to.
struct DiskFull(io::Error);

impl DiskFull {
    fn of(e: io::Error) -> Option<DiskFull> {
        is_full(&e).then_some(DiskFull(e))
    }
}

enum WriteFailure {
    DiskFull,
    DiskBroken,
    NodeUnreachable,
}

impl WriteFailure {
    fn of(e: &io::Error) -> WriteFailure {
        if is_full(e) {
            WriteFailure::DiskFull
        } else if is_disk_error(e) {
            WriteFailure::DiskBroken
        } else {
            WriteFailure::NodeUnreachable
        }
    }
}

fn is_disk_error(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<crate::cluster::DiskError>())
}

type Fetch = tokio::task::JoinHandle<io::Result<Bytes>>;

enum Source {
    Local(File),
    Remote(Arc<Peer>, String),
}

impl Disks {
    #[cfg(any(test, fuzzing))]
    pub fn open(paths: Vec<PathBuf>, parity: Option<usize>) -> Result<Disks, String> {
        Disks::open_set(vec![(paths.into_iter().map(Endpoint::Local).collect(), None)], parity, true)
    }

    /// Opens the pools, formatting this node's fresh disks. A local disk that cannot be read is
    /// offline until it passes a probe; fresh disks in a formatted pool are replacements, healed by the store. Remote
    /// disks are their nodes' to format. Each pool comes with the id every node derives for it,
    /// if it has remote disks. `parity`: for new pools. Without `create`, a pool none of whose
    /// local disks is formatted is an error, not a new pool.
    pub fn open_set(pools: Vec<(Vec<Endpoint>, Option<String>)>, parity: Option<usize>, create: bool) -> Result<Disks, String> {
        let (mut endpoints, mut down_until, mut formats, mut on_root_ok, mut opened) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let cluster = pools.iter().any(|(_, set)| set.is_some());
        let mut missed = false;
        for (pool, set) in pools {
            let OpenPool { pool: mut p, down_until: down, formats: wanted, mounted, new } = open_pool(&pool, parity, set, cluster, create)?;
            p.start = endpoints.len();
            // The others may have had the pool for long, with shards for these disks.
            missed |= new && cluster;
            if let Some(other) = opened.iter().position(|o: &Pool| o.tag == p.tag) {
                return Err(format!("pools {} and {} have the same tag {:04x}; change one's endpoint list", other + 1, opened.len() + 1, p.tag));
            }
            // A disk offline now, on the root file system unlike others, waits for its drive.
            on_root_ok.extend(pool.iter().zip(&down).map(|(e, down)| matches!(e, Endpoint::Local(p) if on_root(p)) && (!mounted || down.load(Ordering::Relaxed) == 0)));
            endpoints.extend(pool);
            down_until.extend(down);
            formats.extend(wanted);
            opened.push(p);
        }
        let rt = tokio::runtime::Handle::try_current().ok();
        if rt.is_none() && endpoints.iter().any(|e| matches!(e, Endpoint::Remote { .. })) {
            return Err("remote disks need the async runtime".into());
        }
        let free = endpoints.iter().map(|_| AtomicU64::new(u64::MAX)).collect();
        let total = endpoints.iter().map(|_| AtomicU64::new(u64::MAX)).collect();
        let up = |d: usize| matches!(endpoints[d], Endpoint::Local(_)) && down_until[d].load(Ordering::Relaxed) == 0;
        let meta_current = (0..endpoints.len()).map(|d| AtomicBool::new(up(d))).collect();
        let missed = endpoints.iter().map(|_| AtomicBool::new(missed)).collect();
        let no_room_for = endpoints.iter().map(|_| AtomicU64::new(u64::MAX)).collect();
        let disks = Disks { endpoints, down_until, formats, on_root_ok, meta_current, pools: opened, free, total, draining: Mutex::new(Vec::new()), heal: Mutex::new(None), rt, missed, no_room_for };
        disks.check_quorum().map_err(|e| e.to_string())?;
        Ok(disks)
    }

    pub fn len(&self) -> usize {
        self.endpoints.len()
    }

    pub fn local(&self, d: usize) -> Option<&Path> {
        match &self.endpoints[d] {
            Endpoint::Local(p) => Some(p),
            Endpoint::Remote { .. } => None,
        }
    }

    pub fn is_online(&self, disk: usize) -> bool {
        now_ms() >= self.down_until[disk].load(Ordering::Acquire)
    }

    pub fn online(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len()).filter(|&d| self.is_online(d))
    }

    pub fn meta_current(&self, d: usize) -> bool {
        self.meta_current[d].load(Ordering::Acquire)
    }

    /// Whether disk `d` is back, or has room again, with metadata that is out of date.
    pub fn needs_meta(&self, d: usize) -> bool {
        self.probes(d) && self.is_online(d) && !self.meta_current(d) && self.local(d).is_some_and(|dir| room_on(dir).is_ok())
    }

    fn low(&self, d: usize) -> bool {
        let (free, total) = (self.free[d].load(Ordering::Relaxed), self.total[d].load(Ordering::Relaxed));
        free <= metadata_reserve(total)
    }

    fn pool_has_room(&self, p: &Pool) -> bool {
        p.disks().filter(|&d| self.is_online(d) && !self.low(d)).count() >= p.write_quorum()
    }

    pub fn check_room(&self) -> io::Result<()> {
        let draining = self.draining.lock().expect("draining lock").clone();
        let mut open = self.pools.iter().filter(|p| !draining.contains(&p.tag) && self.check_pool(p).is_ok()).peekable();
        if open.peek().is_none() || open.any(|p| self.pool_has_room(p)) {
            return Ok(());
        }
        Err(full(self.online().filter(|&d| self.low(d)).map(|d| self.free[d].load(Ordering::Relaxed)).min().unwrap_or(0)))
    }

    /// Records that disk `d`'s metadata is current, unless the disk failed meanwhile.
    pub fn set_meta_current(&self, d: usize) -> bool {
        // A swap, so it sees the disk offline if `fail` cleared the flag before; after it,
        // `fail` clears it again.
        self.meta_current[d].swap(true, Ordering::AcqRel);
        if !self.is_online(d) {
            self.meta_current[d].store(false, Ordering::Release);
        }
        self.meta_current(d)
    }

    /// Takes a disk offline, after an error that leaves it out of date: a local one until it
    /// passes a probe (or until restart), a remote one until its node finds it working
    /// ([`watch_nodes`]).
    pub fn fail(&self, d: usize, e: &dyn std::fmt::Display) {
        let how = match &self.endpoints[d] {
            Endpoint::Local(_) if self.probes(d) => "offline until it passes a probe",
            Endpoint::Local(_) => "offline until restart",
            Endpoint::Remote { .. } => "offline until its node finds it working",
        };
        self.take_offline(d, how, e);
    }

    /// Returns whether the disk was offline.
    fn bring_online(&self, d: usize) -> bool {
        // Set first, so the healer's next look finds the disk online.
        self.missed[d].store(true, Ordering::Release);
        self.down_until[d].compare_exchange(u64::MAX, 0, Ordering::AcqRel, Ordering::Acquire).is_ok()
    }

    fn take_offline(&self, d: usize, how: &str, e: &dyn std::fmt::Display) {
        self.missed[d].store(true, Ordering::Release);
        let was_up = self.down_until[d].swap(u64::MAX, Ordering::AcqRel) <= now_ms();
        // After it is offline: see `set_meta_current`.
        self.meta_current[d].store(false, Ordering::Release);
        if was_up {
            warn!("disk {} is {how}: {e}", self.endpoints[d]);
        }
    }

    fn fail_node(&self, d: usize, e: &io::Error) {
        let Endpoint::Remote { node, .. } = &self.endpoints[d] else { return self.fail(d, e) };
        for o in (0..self.len()).filter(|&o| matches!(&self.endpoints[o], Endpoint::Remote { node: n, .. } if n.base == node.base)) {
            self.take_offline(o, "unreachable until its node answers", e);
        }
    }

    pub fn write_failed(&self, d: usize, e: &io::Error) {
        match WriteFailure::of(e) {
            WriteFailure::DiskFull => {} // it still serves reads
            WriteFailure::DiskBroken => self.fail(d, e),
            WriteFailure::NodeUnreachable => self.fail_node(d, e),
        }
    }

    pub fn meta_failed(&self, d: usize, e: &dyn std::fmt::Display) {
        if self.local(d).is_none_or(|dir| room_on(dir).is_ok() || free_bytes(dir).is_err()) {
            return self.fail(d, e);
        }
        if self.meta_current[d].swap(false, Ordering::AcqRel) {
            let then = if self.probes(d) { "until it has room again" } else { "until you free space on it and restart objelith" };
            warn!("disk {} is full and takes no writes {then}: {e}", self.endpoints[d]);
        }
    }

    fn note_missed(&self, p: &Pool, has: impl Fn(usize) -> bool) {
        for d in p.disks().filter(|&d| !has(d)) {
            self.missed[d].store(true, Ordering::Release);
        }
    }

    /// Whether a probe may bring disk `d` back. A single disk takes writes down with it, so it
    /// waits for a restart. A disk that comes back has stale metadata, which every metadata
    /// reader skips (see `meta_current`), until the healer refreshes it.
    fn probes(&self, d: usize) -> bool {
        self.len() > 1 && self.formats[d].is_some()
    }

    /// Takes local disk `d` offline if its directory is no longer the disk's: the drive was
    /// unmounted or replaced. Open files go on working then, so without traffic nothing else
    /// tells. A file that cannot be read says nothing: reads and writes find a broken disk.
    fn check_format(&self, d: usize) {
        let (Some(want), Some(dir)) = (&self.formats[d], self.local(d)) else { return };
        match read_format(dir) {
            Ok(Some(f)) if f == *want => {}
            Ok(Some(_)) if self.is_online(d) => self.fail(d, &"another disk is mounted in its place"),
            Ok(None) if self.is_online(d) => self.fail(d, &"it has no format.json: the drive was unmounted or replaced"),
            _ => {}
        }
    }

    /// Brings back the local disks that failed and now pass a probe: the disk still has the
    /// `format.json` it had at startup, so it is the same disk, or is empty, so it replaces that
    /// disk and gets its format, and it takes a small file written, synced and removed. A disk
    /// back holds shards again, and the healer rebuilds those it missed. Its metadata is out of
    /// date until the healer copies another disk's: see `needs_meta`.
    pub fn probe(&self) {
        for (d, want) in self.formats.iter().enumerate() {
            let (Some(want), Some(dir)) = (want, self.local(d)) else { continue };
            if !self.probes(d) || self.down_until[d].load(Ordering::Acquire) != u64::MAX {
                continue;
            }
            // A disk that fails its probe stays offline quietly: it was reported when it failed.
            let probe = || -> io::Result<bool> {
                match read_format(dir)? {
                    Some(f) if f == *want => {}
                    None if self.on_root_ok[d] || !on_root(dir) => {
                        fs::create_dir_all(dir)?;
                        write_format(dir, want)?;
                        info!("disk {} was empty, as after a replacement; formatted it as disk {} of the set", self.endpoints[d], d + 1);
                    }
                    _ => return Ok(false),
                }
                // Shard writes do not create these, so one removed would fail every write to it.
                make_blob_dirs(dir)?;
                let f = dir.join("probe.tmp");
                fs::write(&f, b"probe")?;
                File::open(&f)?.sync_all()?;
                fs::remove_file(&f)?;
                Ok(true)
            };
            if !probe().unwrap_or(false) {
                continue;
            }
            if self.bring_online(d) {
                info!("disk {} is back online for shards", self.endpoints[d]);
            }
        }
    }

    pub fn pool(&self, id: u128) -> io::Result<&Pool> {
        let tag = (id >> 112) as u16;
        self.pools.iter().find(|p| p.tag == tag).ok_or_else(|| io::Error::new(ErrorKind::NotFound, format!("blob {id:032x} is in pool {tag:04x}, which was not given")))
    }

    fn check_pool(&self, p: &Pool) -> io::Result<()> {
        let up = p.disks().filter(|&d| self.is_online(d)).count();
        if up < p.write_quorum() {
            let of = if self.pools.len() > 1 { format!(" of pool {:04x}", p.tag) } else { String::new() };
            return Err(no_quorum(format!("only {up} of {} disks{of} are online; writes need {}", p.len, p.write_quorum())));
        }
        Ok(())
    }

    pub fn check_quorum(&self) -> io::Result<()> {
        self.pools.iter().try_for_each(|p| self.check_pool(p))
    }

    /// Whether enough disks hold current metadata for writes to go on. Alone, that is a write
    /// quorum of every pool; in a cluster, where Raft keeps the metadata on the other nodes too,
    /// any local disk, so that other nodes' disks being unreachable for a while stops nothing.
    pub fn check_meta(&self) -> io::Result<()> {
        if self.endpoints.iter().all(|e| matches!(e, Endpoint::Local(_))) {
            for p in &self.pools {
                let up = p.disks().filter(|&d| self.meta_current(d)).count();
                if up < p.write_quorum() {
                    // With one current copy left, the healer copies it onto the disks that are back.
                    let restart = if (0..self.len()).any(|d| self.meta_current(d)) { "" } else { "; restart objelith once the disks work" };
                    return Err(no_quorum(format!("only {up} of {} disks hold current metadata; writes need {}{restart}", p.len, p.write_quorum())));
                }
            }
            return Ok(());
        }
        if (0..self.len()).any(|d| self.meta_current(d)) { Ok(()) } else { Err(no_quorum("no local disk is online".into())) }
    }

    pub fn set_draining(&self, tags: Vec<u16>) {
        *self.draining.lock().expect("draining lock") = tags;
    }

    pub fn pool_free(&self, p: &Pool) -> Option<u64> {
        self.least(p, &self.free)
    }

    pub fn pool_total(&self, p: &Pool) -> Option<u64> {
        self.least(p, &self.total)
    }

    fn least(&self, p: &Pool, of: &[AtomicU64]) -> Option<u64> {
        let least = p.disks().filter(|&d| self.is_online(d)).map(|d| of[d].load(Ordering::Relaxed)).filter(|&b| b != u64::MAX).min()?;
        Some(least.saturating_mul(p.data as u64))
    }

    pub fn move_blob(self: &Arc<Self>, id: u128, len: u64) -> io::Result<u128> {
        let to = self.new_id() & !crate::sse::NONCE_BITS | id & crate::sse::NONCE_BITS;
        if to >> 112 == id >> 112 {
            return Err(io::Error::other("no other pool takes new blobs"));
        }
        let mut r = ShardReader::new(self.clone(), id, len);
        let res = ShardWriter::create(self.clone(), to).and_then(|mut w| {
            for b in 0..len.div_ceil(BLOCK as u64) {
                w.write_block(r.block(b)?)?;
            }
            w.finish()
        });
        match res {
            Ok(()) => Ok(to),
            Err(e) => {
                self.remove(to);
                Err(e)
            }
        }
    }

    /// A new blob id, in a pool picked at random in proportion to its free space, among those
    /// that take writes. With none, the first; writing to it then fails.
    pub fn new_id(&self) -> u128 {
        let random = uuid::Uuid::new_v4().as_u128();
        if self.pools.len() == 1 {
            return self.pools[0].id(random);
        }
        let draining = self.draining.lock().expect("draining lock").clone();
        let open: Vec<(&Pool, u128)> = self
            .pools
            .iter()
            .filter(|p| !draining.contains(&p.tag) && self.pool_has_room(p))
            .map(|p| {
                let free = p.disks().filter(|&d| self.is_online(d)).map(|d| self.free[d].load(Ordering::Relaxed)).min().unwrap_or(0);
                (p, free as u128 * p.data as u128 + 1)
            })
            .collect();
        let total: u128 = open.iter().map(|(_, w)| w).sum();
        let mut pick = uuid::Uuid::new_v4().as_u128() % total.max(1);
        for (p, w) in &open {
            if pick < *w {
                return p.id(random);
            }
            pick -= w;
        }
        self.pools[0].id(random)
    }



    fn block_on<T>(&self, f: impl Future<Output = T>) -> T {
        self.rt.as_ref().expect("remote disks have the runtime").block_on(f)
    }

    /// A new shard file for blob `id` on disk `d`, written in order, that replaces any old one
    /// when finished. Until then it has a temporary name, on remote disks too, so the orphan
    /// sweep cannot take it for a finished shard nothing references.
    fn sink(&self, d: usize, id: u128) -> io::Result<Sink> {
        match &self.endpoints[d] {
            Endpoint::Local(dir) => {
                room_on(dir)?;
                let path = shard_path(dir, id);
                let tmp = path.with_extension(format!("put-{:016x}", uuid::Uuid::new_v4().as_u128() as u64));
                let file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
                Ok(Sink::Local(LocalSink { dio: Direct::new(file), tmp, path, done: false }))
            }
            Endpoint::Remote { node, path } => {
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                let (node, path) = (node.clone(), path.clone());
                let task = self.rt.as_ref().expect("remote disks have the runtime").spawn(async move { node.put(&path, id, rx).await });
                Ok(Sink::Remote { tx, task })
            }
        }
    }

    fn write(&self, sink: &mut Sink, data: Bytes) -> io::Result<()> {
        match sink {
            Sink::Local(l) => {
                l.dio.write(&data)
            }
            Sink::Remote { tx, task } => match self.block_on(tx.send_timeout(Chunk::Data(data), REMOTE_SEND)) {
                Ok(()) => Ok(()),
                Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => Err(io::Error::new(ErrorKind::TimedOut, format!("the node took no shard data in {REMOTE_SEND:?}"))),
                Err(_) => Err(self.block_on(task).map_err(io::Error::other)?.err().unwrap_or_else(|| io::Error::other("the shard upload ended early"))),
            },
        }
    }

    fn write_chunk(&self, d: usize, sink: &mut Sink, shard: &Bytes) -> io::Result<()> {
        if let Some(dir) = self.local(d) {
            room_on(dir)?;
        }
        let mut crc = Crc32c::new();
        crc.update(shard);
        let crc_bytes = crc.value().to_le_bytes();
        match sink {
            Sink::Local(l) => l.dio.write_pair(shard, &crc_bytes),
            Sink::Remote { .. } => {
                self.write(sink, shard.clone())?;
                self.write(sink, Bytes::copy_from_slice(&crc_bytes))
            }
        }
    }

    /// Disks that fail go offline here, so the caller only counts those that did not.
    fn finish(&self, sinks: Vec<(usize, Sink)>) -> Finished {
        // Remote uploads end first, so their nodes sync while the local disks do.
        let mut stuck = Vec::new();
        for (d, sink) in &sinks {
            if let Sink::Remote { tx, task } = sink {
                // If the upload already ended, the task's result says why.
                if let Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) = self.block_on(tx.send_timeout(Chunk::End, REMOTE_SEND)) {
                    task.abort();
                    stuck.push(*d);
                }
            }
        }
        let (local, remote): (Vec<_>, Vec<_>) = sinks.into_iter().partition(|(_, s)| matches!(s, Sink::Local(_)));
        let synced: Vec<_> = local
            .into_iter()
            .map(|(d, sink)| {
                let Sink::Local(mut l) = sink else { unreachable!("partitioned") };
                (d, threads::run(move || {
                    l.dio.finish()?;
                    fs::rename(&l.tmp, &l.path)?;
                    l.done = true;
                    sync_parent(&l.path)
                }))
            })
            .collect();
        let mut out = Finished { durable: Vec::new(), swept: None };
        let mut note = |d: usize, res: io::Result<()>| match res {
            Ok(()) => out.durable.push(d),
            Err(e) if e.kind() == ErrorKind::NotFound => out.swept = Some((d, e)),
            Err(e) => self.write_failed(d, &e),
        };
        for (d, rx) in synced {
            note(d, rx.recv().unwrap_or_else(|_| Err(io::Error::other("shard sync panicked"))));
        }
        for (d, sink) in remote {
            let Sink::Remote { task, .. } = sink else { unreachable!("partitioned") };
            // A node found hung on one disk is not waited for again on its others.
            let res = if stuck.contains(&d) {
                Err(io::Error::new(ErrorKind::TimedOut, format!("the node took no shard data in {REMOTE_SEND:?}")))
            } else if !self.is_online(d) {
                task.abort();
                Err(io::Error::other("the node went offline"))
            } else {
                self.block_on(task).map_err(io::Error::other).and_then(|r| r)
            };
            note(d, res);
        }
        out
    }

    /// Shard file `id` on disk `d`, to read; `None` if a local one is missing. Remote ones are
    /// found missing when read.
    fn source(&self, d: usize, id: u128) -> Option<Source> {
        match &self.endpoints[d] {
            Endpoint::Local(dir) => File::open(shard_path(dir, id)).ok().map(Source::Local),
            Endpoint::Remote { node, path } => Some(Source::Remote(node.clone(), path.clone())),
        }
    }

    fn read_exact_at(&self, src: &Source, id: u128, buf: &mut [u8], at: u64) -> io::Result<()> {
        match src {
            Source::Local(f) => f.read_exact_at(buf, at),
            Source::Remote(node, path) => {
                buf.copy_from_slice(&self.wait(self.fetch(node, path, id, at, buf.len()))?);
                Ok(())
            }
        }
    }

    fn fetch(&self, node: &Arc<Peer>, path: &str, id: u128, at: u64, n: usize) -> Fetch {
        let (node, path) = (node.clone(), path.to_owned());
        let rt = self.rt.as_ref().expect("remote disks have the runtime");
        rt.spawn(async move { node.read(&path, id, at, n).await?.ok_or_else(|| io::Error::new(ErrorKind::NotFound, "missing shard")) })
    }

    fn wait(&self, f: Fetch) -> io::Result<Bytes> {
        self.block_on(f).map_err(io::Error::other)?
    }

    fn shard_file_len_on(&self, d: usize, id: u128) -> io::Result<Option<u64>> {
        match &self.endpoints[d] {
            Endpoint::Local(dir) => match fs::metadata(shard_path(dir, id)) {
                Ok(m) => Ok(Some(m.len())),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            },
            Endpoint::Remote { node, path } => self.block_on(node.len(path, id)),
        }
    }

    /// Whether writes missed a disk that can take them now: their blobs need checking. Clears the
    /// flags of those disks; the others keep theirs.
    pub fn take_missed(&self) -> bool {
        self.online().filter(|&d| !self.low(d)).fold(false, |any, d| self.missed[d].swap(false, Ordering::AcqRel) | self.take_fitting(d) | any)
    }

    /// Whether disk `d` now has room for a shard the healer had to leave out.
    fn take_fitting(&self, d: usize) -> bool {
        let (free, total) = (self.free[d].load(Ordering::Relaxed), self.total[d].load(Ordering::Relaxed));
        let fits = free.saturating_sub(metadata_reserve(total)) > self.no_room_for[d].load(Ordering::Relaxed);
        if fits {
            self.no_room_for[d].store(u64::MAX, Ordering::Relaxed);
        }
        fits
    }

    /// Has the healer check every blob, as after writes that missed every disk: for a node that is
    /// back after an outage.
    pub fn recheck(&self) {
        self.missed.iter().for_each(|m| m.store(true, Ordering::Release));
    }

    pub fn report_damage(&self, id: u128, len: u64) {
        if let Some(tx) = self.heal.lock().expect("heal queue lock").as_ref() {
            let _ = tx.send((id, len));
        }
    }

    pub fn set_healer(&self, tx: mpsc::Sender<(u128, u64)>) {
        *self.heal.lock().expect("heal queue lock") = Some(tx);
    }

    /// Runs `f`, which writes, on every online disk of pool `p`; disks it fails on go offline.
    /// Fails if fewer than a write quorum of the pool's disks remain.
    fn each<T>(&self, p: &Pool, mut f: impl FnMut(usize) -> io::Result<T>) -> io::Result<Vec<(usize, T)>> {
        let mut out = Vec::new();
        let online: Vec<usize> = p.disks().filter(|&d| self.is_online(d)).collect();
        let mut no_room = None;
        for d in online {
            match f(d) {
                Ok(v) => out.push((d, v)),
                Err(e) => {
                    self.write_failed(d, &e);
                    no_room = no_room.or(DiskFull::of(e));
                }
            }
        }
        self.note_missed(p, |d| out.iter().any(|(o, _)| *o == d));
        // What counts is the disks that did it: one back online meanwhile did nothing.
        p.enough(out.len()).map_err(|e| no_room.map_or(e, |DiskFull(full)| full))?;
        Ok(out)
    }

    /// Which of blobs `ids` a read on some node still streams. A node that does not answer
    /// counts as reading none of them: they get only the removal grace.
    pub fn being_read(&self, ids: &[u128]) -> HashSet<u128> {
        let mut read: HashSet<u128> = read_here(ids).into_iter().collect();
        for node in self.other_nodes() {
            match self.block_on(node.reading(ids)) {
                Ok(r) => read.extend(r),
                Err(e) => warn!("removing blobs without knowing whether {} reads them: {e}", node.base),
            }
        }
        read
    }

    pub fn other_nodes(&self) -> Vec<&Arc<crate::cluster::Peer>> {
        let mut nodes: Vec<&Arc<crate::cluster::Peer>> = Vec::new();
        for e in &self.endpoints {
            if let Endpoint::Remote { node, .. } = e
                && !nodes.iter().any(|p| Arc::ptr_eq(p, node))
            {
                nodes.push(node);
            }
        }
        nodes
    }

    pub fn small_elsewhere(&self, bucket: &str, key: &str, seq: u64) -> Option<Vec<u8>> {
        self.other_nodes().into_iter().find_map(|n| self.block_on(n.small(bucket, key, seq)).ok())
    }

    /// Removes a blob's shards. Best effort: a shard left behind, such as one on an offline
    /// disk, is only wasted space until [`Disks::remove_orphans`] finds it. Doesn't wait for
    /// remote disks, so it can run on async threads.
    pub fn remove(&self, id: u128) {
        let pool = match self.pool(id) {
            Ok(p) => p,
            Err(e) => return warn!("cannot remove a blob: {e}"),
        };
        for d in pool.disks().filter(|&d| self.is_online(d)) {
            match &self.endpoints[d] {
                Endpoint::Local(dir) => {
                    let path = shard_path(dir, id);
                    if let Err(e) = fs::remove_file(&path)
                        && e.kind() != ErrorKind::NotFound
                    {
                        warn!("cannot remove {}: {e}", path.display());
                    }
                }
                Endpoint::Remote { node, path } => {
                    let (node, path) = (node.clone(), path.clone());
                    self.rt.as_ref().expect("remote disks have the runtime").spawn(async move {
                        if let Err(e) = node.remove(&path, id).await {
                            warn!("cannot remove shard {id:032x} from {}{path}: {e}", node.base);
                        }
                    });
                }
            }
        }
    }

    /// Every online disk's shard files last written over `age` ago: (disk, id, bytes). Each disk
    /// removes its temporary files that old as it lists. A disk that cannot be listed is skipped.
    // Holds the whole list in memory, one response per remote disk; page through the
    // directories if that grows too big.
    pub fn list_old_shards(&self, age: Duration) -> Vec<(usize, u128, u64)> {
        let mut out = Vec::new();
        for d in self.online() {
            let listed = match &self.endpoints[d] {
                Endpoint::Local(dir) => old_shards(dir, age),
                // The node judges the age by its own clock.
                Endpoint::Remote { node, path } => self.block_on(node.old_shards(path, age)),
            };
            match listed {
                Ok(l) => out.extend(l.into_iter().map(|(id, len)| (d, id, len))),
                Err(e) => warn!("cannot list the shards on disk {}: {e}", self.endpoints[d]),
            }
        }
        out
    }

    /// The local disk this node keeps its Raft state on: the first of a pool not being emptied,
    /// so that the state never sits on a pool about to leave.
    pub fn raft_home(&self) -> Option<&Path> {
        let draining = self.draining.lock().expect("draining lock").clone();
        let local = |p: &Pool| p.disks().find_map(|d| self.local(d));
        self.pools.iter().filter(|p| !draining.contains(&p.tag)).find_map(local).or_else(|| self.pools.iter().find_map(local))
    }

    /// A disk of the pool with `tag` that a node staying in the set keeps its Raft state on, if
    /// any; an error if one can't be asked. A node with no disk in another pool leaves with the
    /// pool, its Raft state too. Blocking.
    pub fn pool_keeps_raft(&self, tag: u16) -> io::Result<Option<&Endpoint>> {
        let pool = self.pools.iter().find(|p| p.tag == tag).ok_or_else(|| io::Error::other(format!("no pool {tag:04x}")))?;
        let node = |d: usize| match &self.endpoints[d] {
            Endpoint::Local(_) => None,
            Endpoint::Remote { node, .. } => Some(Arc::as_ptr(node)),
        };
        let stays = |d: usize| (0..self.len()).filter(|e| !pool.disks().contains(e)).any(|e| node(e) == node(d));
        for d in pool.disks().filter(|&d| stays(d)) {
            let keeps = match &self.endpoints[d] {
                Endpoint::Local(dir) => dir.join("raft").exists(),
                Endpoint::Remote { node, path } => self.block_on(node.keeps_raft(path))?,
            };
            if keeps {
                return Ok(Some(&self.endpoints[d]));
            }
        }
        Ok(None)
    }

    /// Whether any disk of the pool with `tag` holds a shard file, finished or still being
    /// written; an error if one can't be asked. Blocking.
    pub fn pool_holds_shards(&self, tag: u16) -> io::Result<bool> {
        let pool = self.pools.iter().find(|p| p.tag == tag).ok_or_else(|| io::Error::other(format!("no pool {tag:04x}")))?;
        for d in pool.disks() {
            if !self.is_online(d) {
                return Err(io::Error::other(format!("disk {} is offline", self.endpoints[d])));
            }
            let holds = match &self.endpoints[d] {
                Endpoint::Local(dir) => holds_shards(dir)?,
                Endpoint::Remote { node, path } => self.block_on(node.holds_shards(path))?,
            };
            if holds {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Removes the shard files in `listed` whose blob is not in `referenced`; returns how many
    /// it removed and their bytes.
    pub fn remove_orphans(&self, listed: Vec<(usize, u128, u64)>, referenced: &HashSet<u128>) -> (usize, u64) {
        let (mut n, mut bytes) = (0, 0);
        for (d, id, len) in listed.into_iter().filter(|(_, id, _)| !referenced.contains(id)) {
            let res = match &self.endpoints[d] {
                Endpoint::Local(dir) => fs::remove_file(shard_path(dir, id)),
                Endpoint::Remote { node, path } => self.block_on(node.remove(path, id)),
            };
            match res {
                Ok(()) => (n, bytes) = (n + 1, bytes + len),
                // A delete that committed after the listing removed it first.
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => warn!("cannot remove orphaned shard {id:032x} from disk {}: {e}", self.endpoints[d]),
            }
        }
        (n, bytes)
    }

    /// Copies blob `from`, of `len` stored bytes, to a new durable blob and returns its id.
    /// The kernel copies each disk's shard file, under a new id that places shards like the old
    /// one. Too few shard files to copy (missing, or a disk down), and the blob is read,
    /// rebuilding what is missing, and written anew.
    pub fn copy(self: &Arc<Self>, from: u128, len: u64) -> io::Result<u128> {
        let pool = self.pool(from)?;
        let to = std::iter::repeat_with(|| pool.id(uuid::Uuid::new_v4().as_u128())).find(|&to| pool.disk_of(to, 0) == pool.disk_of(from, 0)).expect("endless");
        let copied = self.each(pool, |d| match &self.endpoints[d] {
            Endpoint::Local(dir) => {
                room_on(dir)?;
                let path = shard_path(dir, to);
                match fs::copy(shard_path(dir, from), &path) {
                    Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
                    res => res?,
                };
                File::open(&path)?.sync_data()?;
                sync_parent(&path)?;
                Ok(true)
            }
            Endpoint::Remote { node, path } => self.block_on(node.copy(path, from, to)),
        });
        if let Ok(c) = &copied
            && pool.enough(c.iter().filter(|(_, c)| *c).count()).is_ok()
        {
            self.note_missed(pool, |d| c.contains(&(d, true)));
            return Ok(to);
        }
        self.remove(to);
        let to = pool.id(uuid::Uuid::new_v4().as_u128());
        let mut r = ShardReader::new(self.clone(), from, len);
        let res = ShardWriter::create(self.clone(), to).and_then(|mut w| {
            for b in 0..len.div_ceil(BLOCK as u64) {
                w.write_block(r.block(b)?)?;
            }
            w.finish()
        });
        if res.is_err() {
            self.remove(to);
        }
        res.map(|()| to)
    }

    /// Where each shard of a blob is and whether it is intact, reading every block: what heal
    /// with `deep` would find, without rebuilding anything.
    pub fn inspect(self: &Arc<Self>, id: u128, len: u64) -> io::Result<Vec<ShardState>> {
        let pool = self.pool(id)?;
        let want = pool.shard_file_len(len);
        let mut r = ShardReader::new(self.clone(), id, len);
        for b in 0..len.div_ceil(BLOCK as u64) {
            r.check_block(b);
        }
        Ok(pool
            .disks()
            .map(|d| {
                let shard = pool.shard_on(id, d);
                let (state, file_len) = if !self.is_online(d) {
                    ("disk offline".to_owned(), None)
                } else {
                    match self.shard_file_len_on(d, id) {
                        Ok(None) => ("missing".to_owned(), None),
                        Ok(Some(l)) if l != want => ("wrong size".to_owned(), Some(l)),
                        Ok(Some(l)) if r.bad.contains(&d) => ("corrupt".to_owned(), Some(l)),
                        Ok(Some(l)) => ("ok".to_owned(), Some(l)),
                        Err(e) => (format!("unreadable: {e}"), None),
                    }
                };
                ShardState { shard, parity: shard >= pool.data, disk: self.endpoints[d].to_string(), state, file_len, want }
            })
            .collect())
    }

    /// Checks a blob's shard files exist with the right size and rebuilds those that do not.
    /// With `deep`, also reads every block, rebuilding shards with corrupt blocks. Returns how
    /// many shards it rebuilt.
    pub fn heal(self: &Arc<Self>, id: u128, len: u64, deep: bool) -> io::Result<usize> {
        let pool = self.pool(id)?;
        let want = pool.shard_file_len(len);
        let mut bad = Vec::new();
        for d in pool.disks().filter(|&d| self.is_online(d)) {
            match self.shard_file_len_on(d, id) {
                Ok(Some(l)) if l == want => {}
                Ok(_) => bad.push(d),
                Err(e) => self.write_failed(d, &e),
            }
        }
        let mut r = ShardReader::new(self.clone(), id, len);
        if deep {
            for b in 0..len.div_ceil(BLOCK as u64) {
                r.check_block(b);
            }
            let more: Vec<usize> = r.bad.iter().copied().filter(|d| !bad.contains(d) && self.is_online(*d)).collect();
            bad.extend(more);
        }
        if bad.is_empty() {
            return Ok(0);
        }
        // Rebuilt shards replace the bad ones only once complete. A disk that cannot take one goes
        // offline: its probe repairs what it can, and the healer then comes back to it.
        let mut sinks = Vec::new();
        for &d in &bad {
            match self.sink(d, id) {
                Ok(s) => sinks.push((d, s)),
                Err(e) => self.write_failed(d, &e),
            }
        }
        for b in 0..len.div_ceil(BLOCK as u64) {
            if sinks.is_empty() {
                break;
            }
            let block = r.block(b)?;
            let shards = pool.encode(&block)?;
            self.write_shards(pool, id, &shards, &mut sinks);
        }
        let durable = self.finish(sinks).durable;
        for &d in bad.iter().filter(|d| self.is_online(**d) && !durable.contains(d)) {
            self.no_room_for[d].fetch_min(want, Ordering::Relaxed);
        }
        Ok(durable.len())
    }

    fn write_shards(&self, pool: &Pool, id: u128, shards: &[Bytes], sinks: &mut Vec<(usize, Sink)>) -> Option<DiskFull> {
        let mut no_room = None;
        // A disk that went offline, as with another of its node's disks, gets no more.
        sinks.retain_mut(|(d, sink)| {
            self.is_online(*d)
                && match self.write_chunk(*d, sink, &shards[pool.shard_on(id, *d)]) {
                    Ok(()) => true,
                    Err(e) => {
                        self.write_failed(*d, &e);
                        no_room = no_room.take().or(DiskFull::of(e));
                        false
                    }
                }
        });
        no_room
    }
}

/// One shard of a blob, as `Disks::inspect` found it.
#[derive(Serialize)]
pub struct ShardState {
    /// Its place in each block: data shards first, then parity.
    pub shard: usize,
    pub parity: bool,
    pub disk: String,
    /// ok, missing, wrong size, corrupt (a block failed its CRC), disk offline, or unreadable.
    pub state: String,
    pub file_len: Option<u64>,
    pub want: u64,
}

/// Writes a new blob a block at a time. Blocking.
pub struct ShardWriter {
    disks: Arc<Disks>,
    id: u128,
    sinks: Vec<(usize, Sink)>,
}

impl ShardWriter {
    pub fn create(disks: Arc<Disks>, id: u128) -> io::Result<ShardWriter> {
        let pool = disks.pool(id)?;
        let sinks = disks.each(pool, |d| disks.sink(d, id))?;
        Ok(ShardWriter { disks, id, sinks })
    }

    /// Writes the next block: `BLOCK` bytes, or fewer for the last one.
    pub fn write_block(&mut self, block: Bytes) -> io::Result<()> {
        let disks = self.disks.clone();
        let pool = disks.pool(self.id)?;
        let shards = pool.encode(&block)?;
        let no_room = disks.write_shards(pool, self.id, &shards, &mut self.sinks);
        pool.enough(self.sinks.len()).map_err(|e| no_room.map_or(e, |DiskFull(full)| full))
    }

    /// Makes the shards durable under their final names, so the caller can then log the record
    /// that references them. Dropped unfinished, the writer removes its temporary files.
    pub fn finish(self) -> io::Result<()> {
        let pool = self.disks.pool(self.id)?;
        let Finished { durable, swept } = self.disks.finish(self.sinks);
        if let Some((d, e)) = swept {
            return Err(io::Error::new(ErrorKind::NotFound, format!("the temporary shard file on disk {} is gone, as after an hour idle: {e}", self.disks.endpoints[d])));
        }
        self.disks.note_missed(pool, |d| durable.contains(&d));
        pool.enough(durable.len())
    }
}

/// Reads a blob, rebuilding blocks whose shards are missing or corrupt. Blocking.
pub struct ShardReader {
    disks: Arc<Disks>,
    id: u128,
    len: u64,
    /// End byte of the caller's sequential read; enables 1-block-ahead remote shard prefetching.
    prefetch_end: u64,
    prefetched: Option<(u64, Vec<Option<Fetch>>)>,
    /// Opened on first use; `None` once a disk's shard proved missing.
    files: Vec<Option<Option<Source>>>,
    cache: Option<(u64, Bytes)>,
    pub bad: Vec<usize>,
}

impl ShardReader {
    pub fn new(disks: Arc<Disks>, id: u128, len: u64) -> ShardReader {
        let files = (0..disks.len()).map(|_| None).collect();
        ShardReader { disks, id, len, prefetch_end: 0, prefetched: None, files, cache: None, bad: Vec::new() }
    }

    /// Tells the reader how far this sequential read will go so multi-block reads can overlap
    /// block `b + 1`'s remote shard fetches with block `b`.
    pub fn set_prefetch_end(&mut self, end: u64) {
        self.prefetch_end = end.min(self.len);
    }

    pub fn read_at(&mut self, at: u64, n: usize) -> io::Result<Bytes> {
        if at + n as u64 > self.len {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, format!("blob {:032x} is shorter than requested", self.id)));
        }
        let (b, from) = (at / BLOCK as u64, (at % BLOCK as u64) as usize);
        if from == 0 && n == (self.len - b * BLOCK as u64).min(BLOCK as u64) as usize {
            if let Some((cached, data)) = self.cache.take()
                && cached == b
            {
                return Ok(data);
            }
            return self.read_block(b);
        }
        if from + n <= BLOCK {
            return Ok(self.block(b)?.slice(from..from + n));
        }
        let mut out = Vec::with_capacity(n);
        let mut pos = at;
        while out.len() < n {
            let (b, from) = (pos / BLOCK as u64, (pos % BLOCK as u64) as usize);
            let block = self.block(b)?;
            let take = (block.len() - from).min(n - out.len());
            out.extend_from_slice(&block[from..from + take]);
            pos += take as u64;
        }
        Ok(out.into())
    }

    fn shard(&mut self, d: usize, b: u64, s: usize) -> Option<Vec<u8>> {
        let mut buf = vec![0; s + 4];
        self.shard_into(d, b, &mut buf, None, false).then(|| {
            buf.truncate(s);
            buf
        })
    }

    /// Starts reading shard `d` of block `b` and its CRC (`n` bytes) if it is remote.
    fn fetch(&mut self, d: usize, b: u64, n: usize) -> Option<Fetch> {
        if !self.disks.is_online(d) {
            return None;
        }
        let (disks, id) = (self.disks.clone(), self.id);
        match self.files[d].get_or_insert_with(|| disks.source(d, id)) {
            Some(Source::Remote(node, path)) => Some(disks.fetch(node, path, id, disks.pool(id).ok()?.shard_offset(b), n)),
            _ => None,
        }
    }

    /// Reads shard `d` of block `b` and its CRC into `buf` (shard length + 4 bytes), from
    /// `fetched` if it was started already; whether it was readable and intact.
    ///
    /// When `is_prefetch` is true, `fetched` is treated as a hint: a stale error or bad payload
    /// from an earlier prefetch is discarded and retried synchronously so a slow client cannot
    /// take a recovered node offline with an old error.
    fn shard_into(&mut self, d: usize, b: u64, buf: &mut [u8], fetched: Option<Fetch>, is_prefetch: bool) -> bool {
        if !self.disks.is_online(d) {
            if let Some(f) = fetched {
                f.abort();
            }
            return false;
        }
        let (disks, id) = (self.disks.clone(), self.id);
        let src = self.files[d].get_or_insert_with(|| disks.source(d, id)).as_ref();
        let s = buf.len() - 4;
        let fetched = if is_prefetch && let Some(f) = fetched {
            if let Ok(got) = disks.wait(f)
                && got.len() == buf.len()
            {
                buf.copy_from_slice(&got);
                let mut crc = Crc32c::new();
                crc.update(&buf[..s]);
                if crc.value().to_le_bytes() == buf[s..] {
                    return true;
                }
            }
            None
        } else {
            fetched
        };
        let read = match (fetched, disks.pool(id)) {
            (Some(f), _) => Some(disks.wait(f).map(|got| buf.copy_from_slice(&got))),
            (None, Ok(pool)) => src.map(|src| disks.read_exact_at(src, id, buf, pool.shard_offset(b))),
            (None, Err(e)) => Some(Err(e)),
        };
        if let Some(Err(e)) = &read
            && matches!(src, Some(Source::Remote(..)))
            && e.kind() != ErrorKind::NotFound
            && !is_disk_error(e)
        {
            disks.fail_node(d, e);
        }
        let ok = read.is_some_and(|r| r.is_ok()) && {
            let mut crc = Crc32c::new();
            crc.update(&buf[..s]);
            crc.value().to_le_bytes() == buf[s..]
        };
        if !ok && !self.bad.contains(&d) {
            self.bad.push(d);
        }
        ok
    }

    /// Reads every shard of block `b`, noting those missing or corrupt in `bad`. Reads of the
    /// blob only look at parity shards when data shards fail, so they miss damaged parity.
    fn check_block(&mut self, b: u64) {
        let disks = self.disks.clone();
        let Ok(pool) = disks.pool(self.id) else { return };
        let block_len = (self.len - b * BLOCK as u64).min(BLOCK as u64) as usize;
        let s = pool.shard_len(block_len);
        for d in pool.disks() {
            self.shard(d, b, s);
        }
    }

    fn read_block(&mut self, b: u64) -> io::Result<Bytes> {
        let start = b * BLOCK as u64;
        if start >= self.len {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, format!("blob {:032x} has no block {b}", self.id)));
        }
        let block_len = (self.len - start).min(BLOCK as u64) as usize;
        let all = self.disks.clone();
        let pool = all.pool(self.id)?;
        let (k, s, total) = (pool.data, pool.shard_len(block_len), pool.data + pool.parity);
        // The data shards, in order, are the block: read each into its place. A shard's CRC
        // lands where the next shard then goes. Remote ones are fetched while the local ones
        // are read.
        let mut block = read_buf(k * s + 4);
        let mut disks_stack = [0usize; 32];
        let mut disks_heap = Vec::new();
        let disks: &[usize] = if total <= disks_stack.len() {
            for (i, slot) in disks_stack[..total].iter_mut().enumerate() {
                *slot = pool.disk_of(self.id, i);
            }
            &disks_stack[..total]
        } else {
            disks_heap.extend((0..total).map(|i| pool.disk_of(self.id, i)));
            &disks_heap
        };
        let mut fetches_stack: [Option<Fetch>; 32] = std::array::from_fn(|_| None);
        let mut fetches_heap = Vec::new();
        let reused = match self.prefetched.take() {
            Some((pb, pf)) if pb == b && pf.len() == k => Some(pf),
            Some((_, pf)) => {
                for f in pf.into_iter().flatten() {
                    f.abort();
                }
                None
            }
            None => None,
        };
        let from_prefetch = reused.is_some();
        let fetches: &mut [Option<Fetch>] = if let Some(pf) = reused {
            fetches_heap = pf;
            &mut fetches_heap
        } else if k <= fetches_stack.len() {
            for i in 0..k {
                fetches_stack[i] = self.fetch(disks[i], b, s + 4);
            }
            &mut fetches_stack[..k]
        } else {
            fetches_heap.extend((0..k).map(|i| self.fetch(disks[i], b, s + 4)));
            &mut fetches_heap
        };
        let mut intact_stack = [false; 32];
        let mut intact_heap = Vec::new();
        let intact: &mut [bool] = if k <= intact_stack.len() {
            &mut intact_stack[..k]
        } else {
            intact_heap.resize(k, false);
            &mut intact_heap
        };
        let mut missing = 0usize;
        for i in 0..k {
            let ok = self.shard_into(disks[i], b, &mut block.as_mut()[i * s..(i + 1) * s + 4], fetches[i].take(), from_prefetch);
            intact[i] = ok;
            if !ok {
                missing += 1;
            }
        }
        if missing > 0 {
            let mut parity = Vec::new();
            for p in 0..pool.parity {
                if parity.len() == missing {
                    break;
                }
                if let Some(shard) = self.shard(disks[k + p], b, s) {
                    parity.push((p, shard));
                }
            }
            if parity.len() < missing {
                let up = pool.disks().filter(|&d| self.disks.is_online(d)).count();
                if up < k {
                    return Err(no_quorum(format!("only {up} of {} disks are online; reads need {k}", pool.len)));
                }
                let (intact, offline) = (k - missing + parity.len(), pool.len - up);
                let what = format!("blob {:032x}: block {b} has only {intact} of the {k} intact shards it needs", self.id);
                return Err(if intact + offline >= k { no_quorum(format!("{what}; others may be on the {offline} offline disks")) } else { io::Error::new(ErrorKind::InvalidData, what) });
            }
            let present = (0..k).filter(|d| intact[*d]).map(|d| (d, &block.as_ref()[d * s..(d + 1) * s]));
            let restored = reed_solomon_simd::decode(k, pool.parity, present, parity.iter().map(|(p, x)| (*p, x))).map_err(io::Error::other)?;
            for (d, shard) in restored {
                block.as_mut()[d * s..(d + 1) * s].copy_from_slice(&shard);
            }
        }
        // Start fetching block `b + 1`'s remote shards after block `b` finishes so block 0 never
        // competes with block 1 for TTFB and failed disks never trigger doomed prefetches.
        let next_start = (b + 1).saturating_mul(BLOCK as u64);
        if missing == 0 && self.bad.is_empty() && next_start < self.prefetch_end {
            let next_len = (self.len - next_start).min(BLOCK as u64) as usize;
            let next_s = pool.shard_len(next_len);
            let next_fetches: Vec<Option<Fetch>> = (0..k).map(|i| self.fetch(disks[i], b + 1, next_s + 4)).collect();
            if next_fetches.iter().any(Option::is_some) {
                self.prefetched = Some((b + 1, next_fetches));
            }
        }
        block.truncate(block_len);
        Ok(Bytes::from_owner(block))
    }

    fn block(&mut self, b: u64) -> io::Result<Bytes> {
        if self.cache.as_ref().is_none_or(|(cached, _)| *cached != b) {
            let data = self.read_block(b)?;
            self.cache = Some((b, data));
        }
        Ok(self.cache.as_ref().expect("cached above").1.clone())
    }
}

impl Drop for ShardReader {
    fn drop(&mut self) {
        if let Some((_, fetches)) = self.prefetched.take() {
            for f in fetches.into_iter().flatten() {
                f.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speed_test_measures_and_cleans_up() {
        let dir = std::env::temp_dir().join(format!("objelith-speed-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir(&dir).unwrap();
        let (write, read) = speed(&dir, 6 << 20).unwrap();
        assert!(write > 0.0 && read > 0.0);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0, "the test file is removed");
        fs::remove_dir(&dir).unwrap();
    }

    fn set(n: usize, parity: Option<usize>) -> (PathBuf, Arc<Disks>) {
        let root = std::env::temp_dir().join(format!("objelith-disks-{}", uuid::Uuid::new_v4().simple()));
        let disks = Arc::new(Disks::open((0..n).map(|i| root.join(format!("d{i}"))).collect(), parity).unwrap());
        (root, disks)
    }

    #[test]
    fn a_fresh_disk_on_the_root_file_system_among_mounted_ones_stays_unformatted() {
        // Needs /var/tmp on the root file system and /dev/shm on another, as on most Linux hosts.
        let dev = |p: &str| fs::metadata(p).map(|m| m.dev()).ok();
        if dev("/var/tmp") != dev("/") || dev("/dev/shm") == dev("/") || dev("/dev/shm").is_none() {
            return eprintln!("skipped: needs /var/tmp on / and /dev/shm elsewhere");
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let (mounted, root) = (PathBuf::from(format!("/dev/shm/objelith-{id}")), PathBuf::from(format!("/var/tmp/objelith-{id}")));
        let paths = vec![mounted.join("d0"), mounted.join("d1"), root.join("d2"), mounted.join("d3")];
        let disks = Disks::open(paths.clone(), None).unwrap();
        assert_eq!(disks.online().collect::<Vec<_>>(), [0, 1, 3]);
        assert!(!root.exists(), "the unmounted disk's directory was created");
        assert!(paths[0].join("format.json").exists());
        fs::remove_dir_all(&mounted).unwrap();
    }

    #[test]
    fn a_disk_that_cannot_finish_a_shard_goes_offline() {
        let (root, disks) = set(3, Some(1));
        let id = disks.new_id();
        let mut w = ShardWriter::create(disks.clone(), id).unwrap();
        w.write_block(Bytes::from_static(b"hello")).unwrap();
        // The shard cannot be renamed over a directory.
        fs::create_dir(shard_path(&root.join("d0"), id)).unwrap();
        w.finish().unwrap();
        assert_eq!(disks.online().collect::<Vec<_>>(), [1, 2]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_shard_left_out_for_room_is_tried_again_once_it_fits() {
        let (root, disks) = set(3, Some(1));
        disks.take_missed();
        disks.total[0].store(1000, Ordering::Relaxed);
        disks.no_room_for[0].store(100, Ordering::Relaxed);
        for (free, fits) in [(50, false), (150, false), (151, true), (1000, false)] {
            disks.free[0].store(free, Ordering::Relaxed);
            assert_eq!(disks.take_missed(), fits, "{free} free, 50 of them kept");
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn creates_a_pool_only_when_allowed() {
        let root = std::env::temp_dir().join(format!("objelith-create-{}", uuid::Uuid::new_v4().simple()));
        let open = |create| Disks::open_set(vec![((0..4).map(|i| Endpoint::Local(root.join(format!("d{i}")))).collect(), None)], None, create);
        let e = open(false).err().expect("a pool was created");
        assert!(e.contains("OBJELITH_CREATE_POOLS=off") && e.contains("/d3"), "{e}");
        assert!(!root.exists(), "a refused start wrote to the disks");
        open(true).unwrap();
        // A formatted pool opens, its replaced disk included.
        fs::remove_dir_all(root.join("d1")).unwrap();
        assert_eq!(open(false).unwrap().online().count(), 4);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_probe_formats_a_new_disk_but_not_the_directory_of_one_that_lost_its_mount() {
        // Needs /var/tmp on the root file system and /dev/shm on another, as on most Linux hosts.
        let dev = |p: &str| fs::metadata(p).map(|m| m.dev()).ok();
        if dev("/var/tmp") != dev("/") || dev("/dev/shm") == dev("/") || dev("/dev/shm").is_none() {
            return eprintln!("skipped: needs /var/tmp on / and /dev/shm elsewhere");
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let (mounted, root) = (PathBuf::from(format!("/dev/shm/objelith-{id}")), PathBuf::from(format!("/var/tmp/objelith-{id}")));
        fs::create_dir(&root).unwrap();
        // A link to a directory in /dev/shm stands for a mount point with its drive mounted.
        let paths: Vec<PathBuf> = (0..4).map(|i| root.join(format!("d{i}"))).collect();
        let mount = |i: usize, drive: &str| {
            fs::create_dir_all(mounted.join(drive)).unwrap();
            std::os::unix::fs::symlink(mounted.join(drive), &paths[i]).unwrap();
        };
        (0..4).for_each(|i| mount(i, &format!("old{i}")));
        let disks = Disks::open(paths.clone(), None).unwrap();
        (0..4).for_each(|d| disks.check_format(d));
        assert_eq!(disks.online().count(), 4);
        // One was not mounted at startup: its directory stays empty, and the disk joins once it is.
        drop(disks);
        fs::remove_file(&paths[2]).unwrap();
        fs::create_dir(&paths[2]).unwrap();
        let disks = Disks::open(paths.clone(), None).unwrap();
        disks.probe();
        assert_eq!(disks.online().collect::<Vec<_>>(), [0, 1, 3]);
        assert!(fs::read_dir(&paths[2]).unwrap().next().is_none(), "a mount point was written to");
        fs::remove_dir(&paths[2]).unwrap();
        mount(2, "old2");
        disks.probe();
        assert_eq!(disks.online().count(), 4);
        // Every drive loses its mount at once, so none is left to tell the directories apart.
        for (d, p) in paths.iter().enumerate() {
            fs::remove_file(p).unwrap();
            fs::create_dir(p).unwrap();
            disks.check_format(d);
        }
        assert_eq!(disks.online().count(), 0, "disks without their drives are still online");
        disks.probe();
        assert_eq!(disks.online().count(), 0);
        assert!(paths.iter().all(|p| fs::read_dir(p).unwrap().next().is_none()), "a mount point was written to");

        for (i, drive) in [(0, "old0"), (1, "new1")] {
            fs::remove_dir(&paths[i]).unwrap();
            mount(i, drive);
        }
        disks.probe();
        assert_eq!(disks.online().collect::<Vec<_>>(), [0, 1]);
        assert_eq!(read_format(&paths[1]).unwrap().unwrap().index, 1);
        fs::remove_dir_all(&mounted).unwrap();
        fs::remove_dir_all(&root).unwrap();
    }

    fn write(disks: &Arc<Disks>, id: u128, body: &[u8]) {
        let mut w = ShardWriter::create(disks.clone(), id).unwrap();
        for block in body.chunks(BLOCK) {
            w.write_block(Bytes::copy_from_slice(block)).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn direct_writes_read_back() {
        // /var/tmp is usually a disk file system, where O_DIRECT applies; the temp dir may be
        // tmpfs, which refuses it.
        let all: Vec<u8> = (0..3_500_000u32).map(|i| (i * 7 % 251) as u8).collect();
        for (dir, len) in [("/var/tmp".into(), all.len()), ("/var/tmp".into(), 300_001), (std::env::temp_dir(), all.len())] {
            let dir: PathBuf = dir;
            let data = &all[..len];
            let path = dir.join(format!("objelith-direct-{}", uuid::Uuid::new_v4().simple()));
            let mut w = Direct::new(File::create(&path).unwrap());
            for piece in [&data[..1], &data[1..len / 7], &data[len / 7..len / 2], &data[len / 2..]] {
                w.write(piece).unwrap();
            }
            w.finish().unwrap();
            assert!(fs::read(&path).unwrap() == data, "{} {len}", dir.display());
            fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn reused_staging_buffers_write_only_their_own_bytes() {
        let path = |n: &str| PathBuf::from("/var/tmp").join(format!("objelith-stage-{n}-{}", uuid::Uuid::new_v4().simple()));
        let (a, b) = (vec![0xAAu8; (1 << 20) + 5000], (0..300_001u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>());
        for (p, data) in [(path("a"), &a), (path("b"), &b)] {
            let mut w = Direct::new(File::create(&p).unwrap());
            w.write(data).unwrap();
            w.finish().unwrap();
            drop(w);
            assert!(fs::read(&p).unwrap() == *data, "{}", p.display());
            fs::remove_file(&p).unwrap();
        }
    }

    #[test]
    fn reused_read_buffers_hold_only_the_new_bytes() {
        let path = PathBuf::from("/var/tmp").join(format!("objelith-readbuf-{}", uuid::Uuid::new_v4().simple()));
        let data: Vec<u8> = (0..BLOCK as u32).map(|i| (i % 251) as u8).collect();
        fs::write(&path, &data).unwrap();
        let read = |at: usize, n: usize| {
            let mut buf = read_buf(n);
            File::open(&path).unwrap().read_exact_at(buf.as_mut(), at as u64).unwrap();
            Bytes::from_owner(buf)
        };
        let mut long = read_buf(BLOCK);
        long.as_mut().fill(0xEE);
        drop(long);
        for (at, n) in [(0, BLOCK), (7, 1000), (BLOCK - 3, 3), (100, 0)] {
            assert_eq!(read(at, n), data[at..at + n], "{at} {n}");
        }
        let mut cut = read_buf(10);
        cut.as_mut().copy_from_slice(b"0123456789");
        cut.truncate(4);
        assert_eq!(Bytes::from_owner(cut), &b"0123"[..]);
        fs::remove_file(&path).unwrap();
    }

    /// O_DIRECT writes in random pieces, through staging buffers that earlier writes left dirty,
    /// read back byte for byte. /var/tmp takes O_DIRECT; the temp dir may refuse it.
    #[test]
    fn fuzz_direct_writes() {
        crate::fuzz::run("fuzz_direct_writes", 40, |rng| {
            for _ in 0..rng.below(3) {
                let mut dirty = pooled();
                dirty.fill(0xEE);
                recycle(dirty);
            }
            let dir: PathBuf = if rng.chance(4) { std::env::temp_dir() } else { "/var/tmp".into() };
            let data = rng.data(3 * BLOCK);
            let path = dir.join(format!("objelith-direct-fuzz-{}", uuid::Uuid::new_v4().simple()));
            let mut w = Direct::new(File::create(&path).unwrap());
            let mut rest = &data[..];
            while !rest.is_empty() {
                let n = rng.len(rest.len());
                w.write(&rest[..n]).unwrap();
                rest = &rest[n..];
            }
            w.finish().unwrap();
            drop(w);
            let got = fs::read(&path).unwrap();
            fs::remove_file(&path).unwrap();
            assert!(got == data, "{} bytes written in {}, {} read back", data.len(), dir.display(), got.len());
        });
    }

    /// Blobs of random sizes on sets of random width and parity, then random damage to the shard
    /// files of random disks: a read returns the right bytes or an error, never wrong bytes, and
    /// the right bytes while no more disks are damaged than the parity; a deep heal then rebuilds
    /// exactly the damaged shards.
    #[test]
    fn fuzz_damaged_shards() {
        crate::fuzz::run("fuzz_damaged_shards", 30, |rng| {
            let n = rng.below(7) + 2;
            let parity = rng.below(n / 2) + 1;
            let base: PathBuf = if rng.chance(2) { "/var/tmp".into() } else { std::env::temp_dir() };
            let root = base.join(format!("objelith-shards-fuzz-{}", uuid::Uuid::new_v4().simple()));
            let disks = Arc::new(Disks::open((0..n).map(|i| root.join(format!("d{i}"))).collect(), Some(parity)).unwrap());
            let id = disks.pools[0].id(rng.next() as u128);
            let size = rng.len(3 * BLOCK).max(1);
            let body = rng.bytes(size);
            let len = body.len() as u64;
            write(&disks, id, &body);

            let mut order: Vec<usize> = (0..n).collect();
            for i in (1..n).rev() {
                order.swap(i, rng.below(i + 1));
            }
            let damaged = &order[..rng.below(n + 1)];
            for &d in damaged {
                let path = shard_path(disks.local(d).unwrap(), id);
                let file_len = fs::metadata(&path).unwrap().len();
                let f = File::options().write(true).open(&path).unwrap();
                match rng.below(4) {
                    0 => fs::remove_file(&path).unwrap(),
                    1 => f.set_len(rng.below(file_len as usize) as u64).unwrap(),
                    2 => {
                        let at = rng.below(file_len as usize) as u64;
                        let mut byte = [0];
                        File::open(&path).unwrap().read_exact_at(&mut byte, at).unwrap();
                        f.write_all_at(&[byte[0] ^ (1 << rng.below(8))], at).unwrap();
                    }
                    _ => f
                        .write_all_at(
                            &{
                                let len = rng.below(100) + 1;
                                rng.bytes(len)
                            },
                            file_len,
                        )
                        .unwrap(),
                }
            }
            let recoverable = damaged.len() <= parity;
            for _ in 0..4 {
                let at = rng.below(body.len()) as u64;
                let n = rng.len((len - at) as usize);
                match ShardReader::new(disks.clone(), id, len).read_at(at, n) {
                    Ok(got) => assert!(got == body[at as usize..at as usize + n], "wrong bytes at {at}+{n}, {} of {n} disks damaged", damaged.len()),
                    Err(e) => assert!(!recoverable, "{} damaged disks, parity {parity}: {e}", damaged.len()),
                }
            }
            match disks.heal(id, len, true) {
                Ok(rebuilt) if recoverable => {
                    assert_eq!(rebuilt, damaged.len(), "shards rebuilt");
                    let mut r = ShardReader::new(disks.clone(), id, len);
                    assert!(r.read_at(0, body.len()).unwrap() == body, "healed blob reads back wrong");
                    assert!(r.bad.is_empty(), "bad after a heal: {:?}", r.bad);
                    for d in 0..n {
                        assert_eq!(fs::metadata(shard_path(disks.local(d).unwrap(), id)).unwrap().len(), disks.pools[0].shard_file_len(len));
                    }
                }
                Err(e) if recoverable => panic!("heal with {} of parity {parity} damaged: {e}", damaged.len()),
                _ => {}
            }
            fs::remove_dir_all(root).unwrap();
        });
    }

    #[test]
    fn survives_lost_and_corrupt_shards() {
        let (root, disks) = set(6, None);
        let pool = &disks.pools[0];
        let id = |n: u128| pool.id(n);
        assert_eq!((pool.data, pool.parity), (3, 3));
        let body: Vec<u8> = (0..BLOCK * 2 + 12345).map(|i| (i * 7 % 251) as u8).collect();
        // Blob 6 starts on disk 0 (6 mod 6): disks 0-2 hold its data shards.
        write(&disks, id(6), &body);
        assert_eq!(fs::metadata(shard_path(disks.local(0).unwrap(), id(6))).unwrap().len(), pool.shard_file_len(body.len() as u64));
        let read = |at, n| ShardReader::new(disks.clone(), id(6), body.len() as u64).read_at(at, n).unwrap();
        assert_eq!(read(0, body.len()), body);

        fs::remove_file(shard_path(disks.local(0).unwrap(), id(6))).unwrap();
        fs::remove_file(shard_path(disks.local(4).unwrap(), id(6))).unwrap();
        File::options().write(true).open(shard_path(disks.local(1).unwrap(), id(6))).unwrap().write_all_at(b"X", pool.shard_offset(1) + 5).unwrap();
        assert_eq!(read(BLOCK as u64 - 10, 20), body[BLOCK - 10..BLOCK + 10]);
        let mut r = ShardReader::new(disks.clone(), id(6), body.len() as u64);
        r.read_at(0, body.len()).unwrap();
        r.bad.sort();
        assert_eq!(r.bad, [0, 1, 4]);
        fs::remove_file(shard_path(disks.local(5).unwrap(), id(6))).unwrap();
        assert!(ShardReader::new(disks.clone(), id(6), body.len() as u64).read_at(BLOCK as u64, 10).is_err());

        assert_eq!(disks.heal(id(6), body.len() as u64, true).unwrap_err().kind(), ErrorKind::InvalidData, "too damaged to heal");
        write(&disks, id(2), &body);
        fs::remove_file(shard_path(disks.local(2).unwrap(), id(2))).unwrap();
        assert_eq!(disks.heal(id(2), body.len() as u64, false).unwrap(), 1);
        assert_eq!(disks.heal(id(2), body.len() as u64, true).unwrap(), 0);
        File::options().write(true).open(shard_path(disks.local(5).unwrap(), id(2))).unwrap().write_all_at(b"X", 7).unwrap();
        assert_eq!(disks.heal(id(2), body.len() as u64, false).unwrap(), 0, "a quick check sees sizes only");
        assert_eq!(disks.heal(id(2), body.len() as u64, true).unwrap(), 1, "corrupt parity");
        let mut r = ShardReader::new(disks.clone(), id(2), body.len() as u64);
        assert_eq!(r.read_at(0, body.len()).unwrap(), body);
        assert!(r.bad.is_empty());

        // Blob 7 starts on disk 1, and a copy keeps that placement.
        write(&disks, id(7), &body);
        let mut first = vec![0; pool.shard_len(BLOCK)];
        File::open(shard_path(disks.local(1).unwrap(), id(7))).unwrap().read_exact_at(&mut first, 0).unwrap();
        assert_eq!(first, body[..first.len()]);
        let copy = disks.copy(id(7), body.len() as u64).unwrap();
        assert_eq!(pool.disk_of(copy, 0), 1);
        assert_eq!(ShardReader::new(disks.clone(), copy, body.len() as u64).read_at(0, body.len()).unwrap(), body);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn copies_rebuild_what_is_missing() {
        let (root, disks) = set(4, Some(2));
        let body: Vec<u8> = (0..BLOCK + 777).map(|i| (i * 7) as u8).collect();
        let id = disks.pools[0].id(42);
        write(&disks, id, &body);
        for d in [0, 3] {
            fs::remove_file(shard_path(disks.local(d).unwrap(), id)).unwrap();
        }
        let copy = disks.copy(id, body.len() as u64).unwrap();
        for d in 0..4 {
            assert!(shard_path(disks.local(d).unwrap(), copy).exists(), "disk {d}");
        }
        let mut r = ShardReader::new(disks.clone(), copy, body.len() as u64);
        assert_eq!(r.read_at(0, body.len()).unwrap(), body);
        assert!(r.bad.is_empty());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn writes_shards_under_temporary_names() {
        let (root, disks) = set(4, None);
        let files = |d: usize| -> Vec<PathBuf> {
            let blobs = disks.local(d).unwrap().join("blobs");
            fs::read_dir(blobs).unwrap().flat_map(|dir| fs::read_dir(dir.unwrap().path()).unwrap()).map(|f| f.unwrap().path()).collect()
        };
        let id = disks.new_id();
        let mut w = ShardWriter::create(disks.clone(), id).unwrap();
        w.write_block(Bytes::from_static(b"body")).unwrap();
        assert!((0..4).all(|d| files(d).len() == 1 && !shard_path(disks.local(d).unwrap(), id).exists()), "one temporary file per disk");
        drop(w);
        assert!((0..4).all(|d| files(d).is_empty()), "an aborted write leaves nothing");
        write(&disks, id, b"body");
        assert!((0..4).all(|d| files(d) == [shard_path(disks.local(d).unwrap(), id)]), "a finished write leaves its shard files only");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn removes_only_old_unreferenced_shards() {
        let (root, disks) = set(4, None);
        let (kept, orphan, fresh) = (disks.new_id(), disks.new_id(), disks.new_id());
        for id in [kept, orphan, fresh] {
            write(&disks, id, b"body");
        }
        let age = Duration::from_secs(3600);
        let old = |path: &Path| File::options().write(true).create(true).truncate(false).open(path).unwrap().set_modified(std::time::SystemTime::now() - 2 * age).unwrap();
        for d in 0..disks.len() {
            let dir = disks.local(d).unwrap();
            old(&shard_path(dir, kept));
            old(&shard_path(dir, orphan));
            old(&shard_path(dir, kept).with_extension("heal"));
            old(&shard_path(dir, kept).with_extension("put-0000000000000001"));
            File::create(shard_path(dir, fresh).with_extension("put-0000000000000002")).unwrap();
        }
        let listed = disks.list_old_shards(age);
        assert_eq!(listed.len(), 8, "the old shards of kept and orphan");
        let shard_len = disks.pools[0].shard_file_len(4);
        assert_eq!(disks.remove_orphans(listed, &HashSet::from([kept])), (4, 4 * shard_len));
        for d in 0..disks.len() {
            let dir = disks.local(d).unwrap();
            assert!(shard_path(dir, kept).exists() && shard_path(dir, fresh).exists() && shard_path(dir, fresh).with_extension("put-0000000000000002").exists());
            assert!(!shard_path(dir, orphan).exists() && !shard_path(dir, kept).with_extension("heal").exists() && !shard_path(dir, kept).with_extension("put-0000000000000001").exists());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn formats_and_checks_the_set() {
        let (root, disks) = set(1, None);
        assert_eq!((disks.pools[0].data, disks.pools[0].parity), (1, 0));
        let id = disks.new_id();
        write(&disks, id, b"tiny");
        assert_eq!(ShardReader::new(disks.clone(), id, 4).read_at(0, 4).unwrap(), &b"tiny"[..]);
        fs::remove_dir_all(root).unwrap();

        let (root, disks) = set(4, None);
        let paths: Vec<PathBuf> = (0..disks.len()).map(|d| disks.local(d).unwrap().to_owned()).collect();
        assert_eq!((disks.pools[0].data, disks.pools[0].parity, disks.pools[0].write_quorum()), (2, 2, 3));
        drop(disks);
        assert!(Disks::open(paths.iter().rev().cloned().collect(), None).err().unwrap().contains("original order"));
        assert!(Disks::open(paths[..3].to_vec(), None).err().unwrap().contains("4 disks"));
        assert!(Disks::open(paths.clone(), Some(1)).err().unwrap().contains("cannot change"));
        fs::remove_dir_all(&paths[2]).unwrap();
        let disks = Arc::new(Disks::open(paths.clone(), None).unwrap());
        assert_eq!(read_format(&paths[2]).unwrap().unwrap().index, 2);
        assert_eq!(disks.online().count(), 4);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pools_place_blobs_and_keep_them_when_pools_are_added() {
        let root = std::env::temp_dir().join(format!("objelith-pools-{}", uuid::Uuid::new_v4().simple()));
        let paths = |pool: &str, n: usize| (0..n).map(|i| Endpoint::Local(root.join(format!("{pool}{i}")))).collect::<Vec<_>>();
        let disks = Arc::new(Disks::open_set(vec![(paths("a", 2), None)], None, true).unwrap());
        let old = disks.new_id();
        let body: Vec<u8> = (0..BLOCK + 99).map(|i| (i % 253) as u8).collect();
        write(&disks, old, &body);
        let tag = disks.pools[0].tag;
        drop(disks);
        let disks = Arc::new(Disks::open_set(vec![(paths("a", 2), None), (paths("b", 4), None)], None, true).unwrap());
        assert_eq!((disks.pools[0].tag, disks.pools[1].start, disks.pools[1].data), (tag, 2, 2));
        assert_eq!(ShardReader::new(disks.clone(), old, body.len() as u64).read_at(0, body.len()).unwrap(), body);
        let ids: Vec<u128> = (0..64).map(|_| disks.new_id()).collect();
        for p in &disks.pools {
            assert!(ids.iter().any(|&i| disks.pool(i).unwrap().tag == p.tag), "pool {:04x} got no blobs", p.tag);
        }
        let new = *ids.iter().find(|&&i| disks.pool(i).unwrap().tag != tag).unwrap();
        write(&disks, new, &body);
        assert!((0..2).all(|d| !shard_path(disks.local(d).unwrap(), new).exists()));
        assert!((2..6).all(|d| shard_path(disks.local(d).unwrap(), new).exists()));
        disks.set_draining(vec![tag]);
        assert!((0..64).all(|_| disks.pool(disks.new_id()).unwrap().tag != tag));
        let len = body.len() as u64;
        let (a, b) = (disks.move_blob(old, len).unwrap(), disks.move_blob(old, len).unwrap());
        assert!(a != b && a as u64 == old as u64 && b as u64 == old as u64, "{a:032x} {b:032x}");
        disks.remove(a);
        assert_eq!(ShardReader::new(disks.clone(), b, len).read_at(0, body.len()).unwrap(), body);
        drop(disks);
        let disks = Arc::new(Disks::open_set(vec![(paths("b", 4), None)], None, true).unwrap());
        assert_eq!(ShardReader::new(disks.clone(), old, body.len() as u64).read_at(0, 10).unwrap_err().kind(), ErrorKind::NotFound);
        assert_eq!(ShardReader::new(disks.clone(), new, body.len() as u64).read_at(0, body.len()).unwrap(), body);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reused_rs_encoder_matches_fresh_encoder() {
        for (data, parity, len) in [(2usize, 2usize, 1024usize), (4, 2, 65_537), (2, 2, 1_048_576), (3, 1, 13)] {
            let pool = Pool { tag: 0, start: 0, len: data + parity, data, parity };
            let block: Vec<u8> = (0..len).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
            let got = pool.encode(&Bytes::from(block.clone())).unwrap();
            let shard_len = got[0].len();
            let mut enc = ReedSolomonEncoder::new(data, parity, shard_len).unwrap();
            for shard in got.iter().take(data) {
                enc.add_original_shard(shard).unwrap();
            }
            let expected: Vec<Vec<u8>> = enc.encode().unwrap().recovery_iter().map(|s| s.to_vec()).collect();
            for p in 0..parity {
                assert_eq!(got[data + p].as_ref(), expected[p].as_slice(), "({data}+{parity}) len={len} p={p}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stale_prefetch_error_does_not_fail_recovered_node() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let root = std::env::temp_dir().join(format!("objelith-prefetch-{}", uuid::Uuid::new_v4().simple()));
        let (d0, d1, d2) = (root.join("d0"), root.join("d1"), root.join("d2"));
        let local = Arc::new(Disks::open(vec![d0.clone(), d1.clone(), d2.clone()], Some(1)).unwrap());
        let id = local.new_id();
        let body: Vec<u8> = (0..BLOCK + 100).map(|i| ((i * 17 + 3) & 0xff) as u8).collect();
        write(&local, id, &body);
        let shard1 = Arc::new(fs::read(shard_path(&d1, id)).unwrap());
        let shard2 = Arc::new(fs::read(shard_path(&d2, id)).unwrap());
        drop(local);

        let block1_attempts = Arc::new(AtomicUsize::new(0));
        let block1_failed = Arc::new(AtomicBool::new(false));
        let spawn_mock = |shard: Arc<Vec<u8>>, attempts: Arc<AtomicUsize>, failed: Arc<AtomicBool>| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::spawn(async move {
                loop {
                    let Ok((mut c, _)) = listener.accept().await else { return };
                    let shard = shard.clone();
                    let attempts = attempts.clone();
                    let failed = failed.clone();
                    tokio::spawn(async move {
                        let (mut head, mut buf) = (Vec::new(), [0; 2048]);
                        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                            let Ok(n) = c.read(&mut buf).await else { return };
                            if n == 0 {
                                return;
                            }
                            head.extend_from_slice(&buf[..n]);
                        }
                        let text = String::from_utf8_lossy(&head);
                        let range = text
                            .lines()
                            .find_map(|l| l.to_ascii_lowercase().strip_prefix("range: bytes=").map(str::to_owned))
                            .unwrap();
                        let (a, b) = range.trim().split_once('-').unwrap();
                        let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
                        // Fail the first request for block 1 (the prefetch) with 503 (a node-level
                        // failure that would call `fail_node` on a foreground read), then succeed on
                        // the fresh synchronous retry after recovery.
                        if a > 0 && attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                            let _ = c.write_all(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 4\r\nconnection: close\r\n\r\ndown").await;
                            let _ = c.shutdown().await;
                            failed.store(true, Ordering::SeqCst);
                            return;
                        }
                        let slice = &shard[a..=b];
                        let resp = format!("HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", slice.len());
                        let _ = c.write_all(resp.as_bytes()).await;
                        let _ = c.write_all(slice).await;
                    });
                }
            });
            port
        };
        let port1 = spawn_mock(shard1, block1_attempts.clone(), block1_failed.clone()).await;
        let port2 = spawn_mock(shard2, block1_attempts.clone(), block1_failed.clone()).await;

        let peer1 = Arc::new(Peer::new(format!("http://127.0.0.1:{port1}"), "127.0.0.1".into(), port1, false, "k".into(), "s".into()).unwrap());
        let peer2 = Arc::new(Peer::new(format!("http://127.0.0.1:{port2}"), "127.0.0.1".into(), port2, false, "k".into(), "s".into()).unwrap());
        let eps = vec![
            Endpoint::Local(d0),
            Endpoint::Remote { node: peer1, path: d1.to_string_lossy().into_owned() },
            Endpoint::Remote { node: peer2, path: d2.to_string_lossy().into_owned() },
        ];
        let disks = Arc::new(Disks::open_set(vec![(eps, None)], Some(1), false).unwrap());
        let len = body.len() as u64;
        let got = tokio::task::spawn_blocking({
            let disks = disks.clone();
            let failed = block1_failed.clone();
            move || {
                let mut reader = ShardReader::new(disks, id, len);
                reader.set_prefetch_end(len);
                let b0 = reader.read_at(0, BLOCK).unwrap();
                // Wait for the prefetched block 1 request to fail before resuming.
                let start = Instant::now();
                while !failed.load(Ordering::SeqCst) && start.elapsed() < Duration::from_secs(5) {
                    std::thread::sleep(Duration::from_millis(2));
                }
                assert!(failed.load(Ordering::SeqCst), "block 1 prefetch did not run");
                let b1 = reader.read_at(BLOCK as u64, 100).unwrap();
                assert!(reader.bad.is_empty(), "stale prefetch error must not mark shard bad");
                (b0, b1)
            }
        })
        .await
        .unwrap();

        assert_eq!(&got.0[..], &body[..BLOCK]);
        assert_eq!(&got.1[..], &body[BLOCK..]);
        assert!(disks.is_online(1) && disks.is_online(2), "stale prefetch error must not take recovered node offline");
        assert!(block1_attempts.load(Ordering::SeqCst) >= 2, "expected failed prefetch + fresh retry");
        fs::remove_dir_all(root).unwrap();
    }
}
