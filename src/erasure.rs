//! The disk set and erasure-coded blobs.
//!
//! A server runs on N disks given in a fixed order. Each disk holds a full copy of the metadata
//! (see `store.rs`) and one shard of every blob. A blob is cut into blocks of `BLOCK` bytes; each
//! block is split into K data shards and gets M parity shards (Reed-Solomon), N = K + M, and shard
//! i of every block goes to disk i. Any K shards of a block rebuild it, so any M disks can fail.
//!
//! Shard file layout, `<disk>/blobs/<xx>/<id>`: for each block, the shard's bytes followed by
//! their CRC32C, little-endian. Every read checks the CRCs and rebuilds a block from other
//! shards when one is missing or corrupt. One disk means K = 1, M = 0: the shard is the blob.
//!
//! `<disk>/format.json` records the set: its id, the disk count, the parity and the disk's place.

use std::{
    borrow::Cow,
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::Instant,
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    checksum::Crc32c,
    cluster::{Endpoint, Peer},
};

/// Bytes of blob per block. Shards of a block are read and written whole.
pub const BLOCK: usize = 1 << 20;

const REMOTE_RETRY_MS: u64 = 10_000;

#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Format {
    set: String,
    disks: usize,
    parity: usize,
    index: usize,
}

pub struct Disks {
    pub endpoints: Vec<Endpoint>,
    /// Milliseconds since `START` until which each disk is offline: 0 for an online disk,
    /// `u64::MAX` for a local disk that failed.
    down_until: Vec<AtomicU64>,
    /// K: data shards per block.
    pub data: usize,
    /// M: parity shards per block.
    pub parity: usize,
    /// Blobs a read found damaged, for the healer: (id, len).
    heal: Mutex<Option<mpsc::Sender<(u128, u64)>>>,
    rt: Option<tokio::runtime::Handle>,
    /// Whether a write may have missed a disk since the last check.
    missed: AtomicBool,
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

pub fn shard_path(disk: &Path, id: u128) -> PathBuf {
    disk.join("blobs").join(format!("{:02x}", id as u8)).join(format!("{id:032x}"))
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

fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(path.parent().expect("shard paths have a parent"))?.sync_all()
}

pub enum Sink {
    /// With `rename`, the file is a temporary one, renamed over (tmp, final) when finished.
    Local { file: File, pos: u64, rename: Option<(PathBuf, PathBuf)> },
    Remote { tx: tokio::sync::mpsc::Sender<Bytes>, task: tokio::task::JoinHandle<io::Result<()>> },
}

type Fetch = tokio::task::JoinHandle<io::Result<Bytes>>;

enum Source {
    Local(File),
    Remote(Arc<Peer>, String),
}

impl Disks {
    /// Opens a set of local disks; see [`Disks::open_set`].
    #[cfg(test)]
    pub fn open(paths: Vec<PathBuf>, parity: Option<usize>) -> Result<Disks, String> {
        Disks::open_set(paths.into_iter().map(Endpoint::Local).collect(), parity, None)
    }

    /// Opens the set, formatting this node's fresh disks. A local disk that cannot be read stays
    /// offline; fresh disks in a formatted set are replacements, healed by the store. Remote
    /// disks are their nodes' to format. `parity`: for a new set. `set`: the id every node
    /// derives for a set with remote disks.
    pub fn open_set(endpoints: Vec<Endpoint>, parity: Option<usize>, set: Option<String>) -> Result<Disks, String> {
        let n = endpoints.len();
        let mut formats = Vec::new();
        for e in &endpoints {
            let f = match e {
                Endpoint::Local(p) => fs::create_dir_all(p).and_then(|_| read_format(p)),
                Endpoint::Remote { .. } => Ok(None),
            };
            if let Err(err) = &f {
                eprintln!("objelith: disk {e} is offline: {err}");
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
                    return Err("this node's disks belong to another set: every node needs the same endpoint list and OBJELITH_VOTERS".into());
                }
                Format { set: f.set.clone(), disks: n, parity: f.parity, index: 0 }
            }
            None => Format { set: set.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()), disks: n, parity: parity.unwrap_or_else(|| default_parity(n)), index: 0 },
        };
        if set.parity > n / 2 {
            return Err(format!("parity {} is more than half of {n} disks", set.parity));
        }
        // Losing a node must not lose more shards of a block than parity covers.
        let mut per_node: Vec<(String, usize)> = Vec::new();
        for e in &endpoints {
            let node = match e {
                Endpoint::Local(_) => String::new(),
                Endpoint::Remote { node, .. } => node.base.clone(),
            };
            match per_node.iter_mut().find(|(b, _)| *b == node) {
                Some((_, c)) => *c += 1,
                None => per_node.push((node, 1)),
            }
        }
        if let Some((node, c)) = per_node.iter().find(|(_, c)| *c > set.parity).filter(|_| per_node.len() > 1) {
            let node = if node.is_empty() { "this node" } else { node };
            return Err(format!("{node} holds {c} disks, more than the parity of {}: losing it would lose data; raise OBJELITH_PARITY or spread the disks", set.parity));
        }
        let mut down_until = Vec::new();
        for (i, (e, f)) in endpoints.iter().zip(formats).enumerate() {
            let up = match (e, f) {
                (Endpoint::Remote { .. }, _) => true,
                (Endpoint::Local(p), Ok(Some(f))) if f.index != i => return Err(format!("disk {} is disk {} of the set; give the disks in their original order", p.display(), f.index + 1)),
                (Endpoint::Local(_), Ok(Some(_))) => true,
                (Endpoint::Local(p), Ok(None)) => match write_format(p, &Format { set: set.set.clone(), disks: n, parity: set.parity, index: i }) {
                    Ok(()) => true,
                    Err(err) => {
                        eprintln!("objelith: disk {e} is offline: {err}");
                        false
                    }
                },
                (Endpoint::Local(_), Err(_)) => false,
            };
            if let (true, Endpoint::Local(p)) = (up, e) {
                for x in 0..=255u8 {
                    fs::create_dir_all(p.join("blobs").join(format!("{x:02x}"))).map_err(|err| format!("{}: {err}", p.display()))?;
                }
            }
            down_until.push(AtomicU64::new(if up { 0 } else { u64::MAX }));
        }
        let rt = tokio::runtime::Handle::try_current().ok();
        if rt.is_none() && endpoints.iter().any(|e| matches!(e, Endpoint::Remote { .. })) {
            return Err("remote disks need the async runtime".into());
        }
        let disks = Disks { endpoints, down_until, data: n - set.parity, parity: set.parity, heal: Mutex::new(None), rt, missed: AtomicBool::new(false) };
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

    /// Takes a local disk offline until restart, after an error that leaves it out of date, or
    /// a remote disk for a while.
    pub fn fail(&self, disk: usize, e: &dyn std::fmt::Display) {
        self.missed.store(true, Ordering::Release);
        let (until, how) = match &self.endpoints[disk] {
            Endpoint::Local(_) => (u64::MAX, "offline until restart".to_owned()),
            Endpoint::Remote { .. } => (now_ms() + REMOTE_RETRY_MS, format!("unreachable; retrying in {} s", REMOTE_RETRY_MS / 1000)),
        };
        if self.down_until[disk].swap(until, Ordering::AcqRel) <= now_ms() {
            eprintln!("objelith: disk {} is {how}: {e}", self.endpoints[disk]);
        }
    }

    /// How many disks a write must reach: K, or K + 1 when K = M, so two halves of the set
    /// cannot both accept writes.
    pub fn write_quorum(&self) -> usize {
        if self.data == self.parity { self.data + 1 } else { self.data }
    }

    pub fn check_quorum(&self) -> io::Result<()> {
        let up = self.online().count();
        if up < self.write_quorum() {
            return Err(io::Error::other(format!("only {up} of {} disks are online; writes need {}", self.len(), self.write_quorum())));
        }
        Ok(())
    }

    fn block_on<T>(&self, f: impl Future<Output = T>) -> T {
        self.rt.as_ref().expect("remote disks have the runtime").block_on(f)
    }

    /// A new shard file for blob `id` on disk `d`, written in order. With `replace` it replaces
    /// any old one when finished; without, there must be none.
    fn sink(&self, d: usize, id: u128, replace: bool) -> io::Result<Sink> {
        match &self.endpoints[d] {
            Endpoint::Local(dir) => {
                let path = shard_path(dir, id);
                if replace {
                    let tmp = path.with_extension("heal");
                    let file = OpenOptions::new().write(true).create(true).truncate(true).open(&tmp)?;
                    Ok(Sink::Local { file, pos: 0, rename: Some((tmp, path)) })
                } else {
                    Ok(Sink::Local { file: OpenOptions::new().write(true).create_new(true).open(path)?, pos: 0, rename: None })
                }
            }
            Endpoint::Remote { node, path } => {
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                let (node, path) = (node.clone(), path.clone());
                let task = self.rt.as_ref().expect("remote disks have the runtime").spawn(async move { node.put(&path, id, rx).await });
                Ok(Sink::Remote { tx, task })
            }
        }
    }

    fn write(&self, sink: &mut Sink, data: &[u8]) -> io::Result<()> {
        match sink {
            Sink::Local { file, pos, .. } => {
                file.write_all_at(data, *pos)?;
                *pos += data.len() as u64;
                Ok(())
            }
            Sink::Remote { tx, task } => match tx.blocking_send(Bytes::copy_from_slice(data)) {
                Ok(()) => Ok(()),
                Err(_) => Err(self.block_on(task).map_err(io::Error::other)?.err().unwrap_or_else(|| io::Error::other("the shard upload ended early"))),
            },
        }
    }

    fn write_chunk(&self, sink: &mut Sink, shard: &[u8]) -> io::Result<()> {
        let mut crc = Crc32c::new();
        crc.update(shard);
        self.write(sink, shard)?;
        self.write(sink, &crc.value().to_le_bytes())
    }

    /// Makes a shard file durable.
    fn finish(&self, sink: Sink) -> io::Result<()> {
        match sink {
            Sink::Local { file, rename, .. } => {
                file.sync_data()?;
                let path = match rename {
                    Some((tmp, path)) => {
                        fs::rename(tmp, &path)?;
                        path
                    }
                    None => return Ok(()),
                };
                sync_parent(&path)
            }
            Sink::Remote { tx, task } => {
                // The empty chunk ends the upload; without it the node discards the shard. If the
                // upload already ended, the task's result says why.
                tx.blocking_send(Bytes::new()).ok();
                self.block_on(task).map_err(io::Error::other)?
            }
        }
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

    /// The disk holding shard `i` of blob `id`. Placement rotates with the id, so every disk
    /// holds data shards and serves reads, not only the first K.
    pub fn disk_of(&self, id: u128, i: usize) -> usize {
        (i + (id % self.len() as u128) as usize) % self.len()
    }

    fn shard_on(&self, id: u128, d: usize) -> usize {
        (d + self.len() - self.disk_of(id, 0)) % self.len()
    }

    /// The N shards of a block: K data shards, zero-padded, then M parity shards. Data shards
    /// that need no padding borrow from `block`.
    fn encode<'b>(&self, block: &'b [u8]) -> io::Result<Vec<Cow<'b, [u8]>>> {
        let s = self.shard_len(block.len());
        let mut shards: Vec<Cow<[u8]>> = (0..self.data)
            .map(|i| {
                let part = &block[(i * s).min(block.len())..((i + 1) * s).min(block.len())];
                if part.len() == s {
                    Cow::Borrowed(part)
                } else {
                    let mut padded = part.to_vec();
                    padded.resize(s, 0);
                    Cow::Owned(padded)
                }
            })
            .collect();
        if self.parity > 0 {
            let parity = reed_solomon_simd::encode(self.data, self.parity, &shards).map_err(io::Error::other)?;
            shards.extend(parity.into_iter().map(Cow::Owned));
        }
        Ok(shards)
    }

    /// Whether writes missed a disk that is back online: their blobs need checking. Clears the
    /// flag; it stays set while any disk is offline.
    pub fn take_missed(&self) -> bool {
        self.online().count() == self.len() && self.missed.swap(false, Ordering::AcqRel)
    }

    pub fn report_damage(&self, id: u128, len: u64) {
        if let Some(tx) = self.heal.lock().expect("heal queue lock").as_ref() {
            let _ = tx.send((id, len));
        }
    }

    pub fn set_healer(&self, tx: mpsc::Sender<(u128, u64)>) {
        *self.heal.lock().expect("heal queue lock") = Some(tx);
    }

    /// Runs `f` on every online disk; disks it fails on go offline. Fails if fewer than a write
    /// quorum of disks remain.
    pub fn each<T>(&self, mut f: impl FnMut(usize) -> io::Result<T>) -> io::Result<Vec<(usize, T)>> {
        let mut out = Vec::new();
        let online: Vec<usize> = self.online().collect();
        if online.len() < self.len() {
            self.missed.store(true, Ordering::Release);
        }
        for d in online {
            match f(d) {
                Ok(v) => out.push((d, v)),
                Err(e) => self.fail(d, &e),
            }
        }
        self.check_quorum()?;
        Ok(out)
    }

    /// Removes a blob's shards. Best effort: a shard left behind is only wasted space. Doesn't
    /// wait for remote disks, so it can run on async threads.
    // Shards on offline disks and those orphaned by crashes stay; sweep when it matters.
    pub fn remove(&self, id: u128) {
        for d in self.online() {
            match &self.endpoints[d] {
                Endpoint::Local(dir) => {
                    let path = shard_path(dir, id);
                    if let Err(e) = fs::remove_file(&path)
                        && e.kind() != ErrorKind::NotFound
                    {
                        eprintln!("objelith: cannot remove {}: {e}", path.display());
                    }
                }
                Endpoint::Remote { node, path } => {
                    let (node, path) = (node.clone(), path.clone());
                    self.rt.as_ref().expect("remote disks have the runtime").spawn(async move {
                        if let Err(e) = node.remove(&path, id).await {
                            eprintln!("objelith: cannot remove shard {id:032x} from {}{path}: {e}", node.base);
                        }
                    });
                }
            }
        }
    }

    /// Copies a blob's shards to a new id on each disk, durably, and returns the id. The kernel
    /// moves the bytes. The new id places its shards like the old one.
    pub fn copy(&self, from: u128) -> io::Result<u128> {
        let to = std::iter::repeat_with(|| uuid::Uuid::new_v4().as_u128()).find(|&to| self.disk_of(to, 0) == self.disk_of(from, 0)).expect("endless");
        let res = self.each(|d| match &self.endpoints[d] {
            Endpoint::Local(dir) => {
                let path = shard_path(dir, to);
                match fs::copy(shard_path(dir, from), &path) {
                    // A missing source shard is rebuilt later, if the source has enough others.
                    Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
                    res => res?,
                };
                File::open(&path)?.sync_data()?;
                sync_parent(&path)
            }
            Endpoint::Remote { node, path } => self.block_on(node.copy(path, from, to)),
        });
        if res.is_err() {
            self.remove(to);
        }
        res.map(|_| to)
    }

    /// Checks a blob's shard files exist with the right size and rebuilds those that do not.
    /// With `deep`, also reads every block, rebuilding shards with corrupt blocks. Returns how
    /// many shards it rebuilt.
    pub fn heal(self: &Arc<Self>, id: u128, len: u64, deep: bool) -> io::Result<usize> {
        let want = self.shard_file_len(len);
        let mut bad = Vec::new();
        for d in self.online().collect::<Vec<_>>() {
            match self.shard_file_len_on(d, id) {
                Ok(Some(l)) if l == want => {}
                Ok(_) => bad.push(d),
                Err(e) => self.fail(d, &e),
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
        // Rebuilt shards replace the bad ones only once complete.
        let mut sinks = Vec::new();
        for &d in &bad {
            sinks.push(self.sink(d, id, true)?);
        }
        for b in 0..len.div_ceil(BLOCK as u64) {
            let block = r.block(b)?;
            let shards = self.encode(&block)?;
            for (&d, sink) in bad.iter().zip(&mut sinks) {
                self.write_chunk(sink, &shards[self.shard_on(id, d)])?;
            }
        }
        for sink in sinks {
            self.finish(sink)?;
        }
        Ok(bad.len())
    }
}

/// Writes a new blob a block at a time. Blocking.
pub struct ShardWriter {
    disks: Arc<Disks>,
    id: u128,
    sinks: Vec<(usize, Sink)>,
}

impl ShardWriter {
    pub fn create(disks: Arc<Disks>, id: u128) -> io::Result<ShardWriter> {
        let sinks = disks.each(|d| disks.sink(d, id, false))?;
        Ok(ShardWriter { disks, id, sinks })
    }

    /// Writes the next block: `BLOCK` bytes, or fewer for the last one.
    pub fn write_block(&mut self, block: &[u8]) -> io::Result<()> {
        let disks = self.disks.clone();
        let shards = disks.encode(block)?;
        let id = self.id;
        self.sinks.retain_mut(|(d, sink)| match disks.write_chunk(sink, &shards[disks.shard_on(id, *d)]) {
            Ok(()) => true,
            Err(e) => {
                disks.fail(*d, &e);
                false
            }
        });
        disks.check_quorum()
    }

    /// Makes the shards durable.
    pub fn finish(self) -> io::Result<()> {
        for (d, sink) in self.sinks {
            if let Err(e) = self.disks.finish(sink) {
                self.disks.fail(d, &e);
            }
        }
        self.disks.check_quorum()
    }
}

/// Reads a blob, rebuilding blocks whose shards are missing or corrupt. Blocking.
pub struct ShardReader {
    disks: Arc<Disks>,
    id: u128,
    len: u64,
    /// Opened on first use; `None` once a disk's shard proved missing.
    files: Vec<Option<Option<Source>>>,
    cache: Option<(u64, Bytes)>,
    pub bad: Vec<usize>,
}

impl ShardReader {
    pub fn new(disks: Arc<Disks>, id: u128, len: u64) -> ShardReader {
        let files = (0..disks.len()).map(|_| None).collect();
        ShardReader { disks, id, len, files, cache: None, bad: Vec::new() }
    }

    pub fn read_at(&mut self, at: u64, n: usize) -> io::Result<Bytes> {
        if at + n as u64 > self.len {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, format!("blob {:032x} is shorter than requested", self.id)));
        }
        let (b, from) = (at / BLOCK as u64, (at % BLOCK as u64) as usize);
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
        self.shard_into(d, b, &mut buf, None).then(|| {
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
            Some(Source::Remote(node, path)) => Some(disks.fetch(node, path, id, disks.shard_offset(b), n)),
            _ => None,
        }
    }

    /// Reads shard `d` of block `b` and its CRC into `buf` (shard length + 4 bytes), from
    /// `fetched` if it was started already; whether it was readable and intact.
    fn shard_into(&mut self, d: usize, b: u64, buf: &mut [u8], fetched: Option<Fetch>) -> bool {
        if !self.disks.is_online(d) {
            return false;
        }
        let (disks, id) = (self.disks.clone(), self.id);
        let src = self.files[d].get_or_insert_with(|| disks.source(d, id)).as_ref();
        let s = buf.len() - 4;
        let read = match fetched {
            Some(f) => Some(disks.wait(f).map(|got| buf.copy_from_slice(&got))),
            None => src.map(|src| disks.read_exact_at(src, id, buf, disks.shard_offset(b))),
        };
        if let Some(Err(e)) = &read
            && matches!(src, Some(Source::Remote(..)))
            && e.kind() != ErrorKind::NotFound
        {
            disks.fail(d, e);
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
        let block_len = (self.len - b * BLOCK as u64).min(BLOCK as u64) as usize;
        let s = self.disks.shard_len(block_len);
        for d in 0..self.disks.len() {
            self.shard(d, b, s);
        }
    }

    fn block(&mut self, b: u64) -> io::Result<Bytes> {
        if self.cache.as_ref().is_none_or(|(cached, _)| *cached != b) {
            let start = b * BLOCK as u64;
            if start >= self.len {
                return Err(io::Error::new(ErrorKind::UnexpectedEof, format!("blob {:032x} has no block {b}", self.id)));
            }
            let block_len = (self.len - start).min(BLOCK as u64) as usize;
            let (k, s) = (self.disks.data, self.disks.shard_len(block_len));
            // The data shards, in order, are the block: read each into its place. A shard's CRC
            // lands where the next shard then goes. Remote ones are fetched while the local ones
            // are read.
            let mut block = vec![0; k * s + 4];
            let disk = |i| self.disks.disk_of(self.id, i);
            let disks: Vec<usize> = (0..k + self.disks.parity).map(disk).collect();
            let mut fetches: Vec<Option<Fetch>> = (0..k).map(|i| self.fetch(disks[i], b, s + 4)).collect();
            let intact: Vec<bool> = (0..k).map(|i| self.shard_into(disks[i], b, &mut block[i * s..(i + 1) * s + 4], fetches[i].take())).collect();
            let missing = intact.iter().filter(|ok| !**ok).count();
            if missing > 0 {
                let mut parity = Vec::new();
                for p in 0..self.disks.parity {
                    if parity.len() == missing {
                        break;
                    }
                    if let Some(shard) = self.shard(disks[k + p], b, s) {
                        parity.push((p, shard));
                    }
                }
                if parity.len() < missing {
                    return Err(io::Error::new(ErrorKind::InvalidData, format!("blob {:032x}: block {b} has only {} of the {k} intact shards it needs", self.id, k - missing + parity.len())));
                }
                let present = (0..k).filter(|d| intact[*d]).map(|d| (d, &block[d * s..(d + 1) * s]));
                let restored = reed_solomon_simd::decode(k, self.disks.parity, present, parity.iter().map(|(p, x)| (*p, x))).map_err(io::Error::other)?;
                for (d, shard) in restored {
                    block[d * s..(d + 1) * s].copy_from_slice(&shard);
                }
            }
            block.truncate(block_len);
            self.cache = Some((b, block.into()));
        }
        Ok(self.cache.as_ref().expect("cached above").1.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(n: usize, parity: Option<usize>) -> (PathBuf, Arc<Disks>) {
        let root = std::env::temp_dir().join(format!("objelith-disks-{}", uuid::Uuid::new_v4().simple()));
        let disks = Arc::new(Disks::open((0..n).map(|i| root.join(format!("d{i}"))).collect(), parity).unwrap());
        (root, disks)
    }

    fn write(disks: &Arc<Disks>, id: u128, body: &[u8]) {
        let mut w = ShardWriter::create(disks.clone(), id).unwrap();
        for block in body.chunks(BLOCK) {
            w.write_block(block).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn survives_lost_and_corrupt_shards() {
        let (root, disks) = set(6, None);
        assert_eq!((disks.data, disks.parity), (3, 3));
        let body: Vec<u8> = (0..BLOCK * 2 + 12345).map(|i| (i * 7 % 251) as u8).collect();
        // Blob 6 starts on disk 0 (6 mod 6): disks 0-2 hold its data shards.
        write(&disks, 6, &body);
        assert_eq!(fs::metadata(shard_path(disks.local(0).unwrap(), 6)).unwrap().len(), disks.shard_file_len(body.len() as u64));
        let read = |at, n| ShardReader::new(disks.clone(), 6, body.len() as u64).read_at(at, n).unwrap();
        assert_eq!(read(0, body.len()), body);

        fs::remove_file(shard_path(disks.local(0).unwrap(), 6)).unwrap();
        fs::remove_file(shard_path(disks.local(4).unwrap(), 6)).unwrap();
        File::options().write(true).open(shard_path(disks.local(1).unwrap(), 6)).unwrap().write_all_at(b"X", disks.shard_offset(1) + 5).unwrap();
        assert_eq!(read(BLOCK as u64 - 10, 20), body[BLOCK - 10..BLOCK + 10]);
        let mut r = ShardReader::new(disks.clone(), 6, body.len() as u64);
        r.read_at(0, body.len()).unwrap();
        r.bad.sort();
        assert_eq!(r.bad, [0, 1, 4]);
        fs::remove_file(shard_path(disks.local(5).unwrap(), 6)).unwrap();
        assert!(ShardReader::new(disks.clone(), 6, body.len() as u64).read_at(BLOCK as u64, 10).is_err());

        assert_eq!(disks.heal(6, body.len() as u64, true).unwrap_err().kind(), ErrorKind::InvalidData, "too damaged to heal");
        write(&disks, 2, &body);
        fs::remove_file(shard_path(disks.local(2).unwrap(), 2)).unwrap();
        assert_eq!(disks.heal(2, body.len() as u64, false).unwrap(), 1);
        assert_eq!(disks.heal(2, body.len() as u64, true).unwrap(), 0);
        File::options().write(true).open(shard_path(disks.local(5).unwrap(), 2)).unwrap().write_all_at(b"X", 7).unwrap();
        assert_eq!(disks.heal(2, body.len() as u64, false).unwrap(), 0, "a quick check sees sizes only");
        assert_eq!(disks.heal(2, body.len() as u64, true).unwrap(), 1, "corrupt parity");
        let mut r = ShardReader::new(disks.clone(), 2, body.len() as u64);
        assert_eq!(r.read_at(0, body.len()).unwrap(), body);
        assert!(r.bad.is_empty());

        // Blob 7 starts on disk 1, and a copy keeps that placement.
        write(&disks, 7, &body);
        let mut first = vec![0; disks.shard_len(BLOCK)];
        File::open(shard_path(disks.local(1).unwrap(), 7)).unwrap().read_exact_at(&mut first, 0).unwrap();
        assert_eq!(first, body[..first.len()]);
        let copy = disks.copy(7).unwrap();
        assert_eq!(disks.disk_of(copy, 0), 1);
        assert_eq!(ShardReader::new(disks.clone(), copy, body.len() as u64).read_at(0, body.len()).unwrap(), body);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn formats_and_checks_the_set() {
        let (root, disks) = set(1, None);
        assert_eq!((disks.data, disks.parity), (1, 0));
        write(&disks, 9, b"tiny");
        assert_eq!(ShardReader::new(disks.clone(), 9, 4).read_at(0, 4).unwrap(), &b"tiny"[..]);
        fs::remove_dir_all(root).unwrap();

        let (root, disks) = set(4, None);
        let paths: Vec<PathBuf> = (0..disks.len()).map(|d| disks.local(d).unwrap().to_owned()).collect();
        assert_eq!((disks.data, disks.parity, disks.write_quorum()), (2, 2, 3));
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
}
