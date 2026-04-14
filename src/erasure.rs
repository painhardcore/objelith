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
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::checksum::Crc32c;

/// Bytes of blob per block. Shards of a block are read and written whole.
pub const BLOCK: usize = 1 << 20;

#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Format {
    set: String,
    disks: usize,
    parity: usize,
    index: usize,
}

pub struct Disks {
    pub paths: Vec<PathBuf>,
    online: Vec<AtomicBool>,
    /// K: data shards per block.
    pub data: usize,
    /// M: parity shards per block.
    pub parity: usize,
    /// Blobs a read found damaged, for the healer: (id, len).
    heal: Mutex<Option<mpsc::Sender<(u128, u64)>>>,
}

/// MinIO's default parity for a set of `n` disks.
fn default_parity(n: usize) -> usize {
    match n {
        1 => 0,
        2..=3 => 1,
        4..=5 => 2,
        6..=7 => 3,
        _ => 4,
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

impl Disks {
    /// Opens the set, formatting fresh disks. A disk that cannot be read stays offline; fresh
    /// disks in a formatted set are replacements, healed by the store. `parity`: for a new set.
    pub fn open(paths: Vec<PathBuf>, parity: Option<usize>) -> Result<Disks, String> {
        let n = paths.len();
        let mut formats = Vec::new();
        for p in &paths {
            let f = fs::create_dir_all(p).and_then(|_| read_format(p));
            if let Err(e) = &f {
                eprintln!("objelith: disk {} is offline: {e}", p.display());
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
                Format { set: f.set.clone(), disks: n, parity: f.parity, index: 0 }
            }
            None => Format { set: uuid::Uuid::new_v4().to_string(), disks: n, parity: parity.unwrap_or_else(|| default_parity(n)), index: 0 },
        };
        if set.parity > n / 2 {
            return Err(format!("parity {} is more than half of {n} disks", set.parity));
        }
        let mut online = Vec::new();
        for (i, (p, f)) in paths.iter().zip(formats).enumerate() {
            let up = match f {
                Ok(Some(f)) if f.index != i => return Err(format!("disk {} is disk {} of the set; give the disks in their original order", p.display(), f.index + 1)),
                Ok(Some(_)) => true,
                Ok(None) => match write_format(p, &Format { set: set.set.clone(), disks: n, parity: set.parity, index: i }) {
                    Ok(()) => true,
                    Err(e) => {
                        eprintln!("objelith: disk {} is offline: {e}", p.display());
                        false
                    }
                },
                Err(_) => false,
            };
            if up {
                for x in 0..=255u8 {
                    fs::create_dir_all(p.join("blobs").join(format!("{x:02x}"))).map_err(|e| format!("{}: {e}", p.display()))?;
                }
            }
            online.push(AtomicBool::new(up));
        }
        let disks = Disks { paths, online, data: n - set.parity, parity: set.parity, heal: Mutex::new(None) };
        disks.check_quorum().map_err(|e| e.to_string())?;
        Ok(disks)
    }

    pub fn len(&self) -> usize {
        self.paths.len()
    }

    pub fn is_online(&self, disk: usize) -> bool {
        self.online[disk].load(Ordering::Acquire)
    }

    pub fn online(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len()).filter(|&d| self.is_online(d))
    }

    /// Takes a disk offline until restart, after an error that leaves it out of date.
    pub fn fail(&self, disk: usize, e: &dyn std::fmt::Display) {
        if self.online[disk].swap(false, Ordering::AcqRel) {
            eprintln!("objelith: disk {} is offline until restart: {e}", self.paths[disk].display());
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

    pub fn shard_path(&self, disk: usize, id: u128) -> PathBuf {
        self.paths[disk].join("blobs").join(format!("{:02x}", id as u8)).join(format!("{id:032x}"))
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
        for d in self.online().collect::<Vec<_>>() {
            match f(d) {
                Ok(v) => out.push((d, v)),
                Err(e) => self.fail(d, &e),
            }
        }
        self.check_quorum()?;
        Ok(out)
    }

    /// Removes a blob's shards. Best effort: a shard left behind is only wasted space.
    // Shards on offline disks and those orphaned by crashes stay; sweep when it matters.
    pub fn remove(&self, id: u128) {
        for d in self.online() {
            let path = self.shard_path(d, id);
            if let Err(e) = fs::remove_file(&path)
                && e.kind() != ErrorKind::NotFound
            {
                eprintln!("objelith: cannot remove {}: {e}", path.display());
            }
        }
    }

    /// Copies a blob's shards to a new id on each disk, durably. The kernel moves the bytes.
    pub fn copy(&self, from: u128, to: u128) -> io::Result<()> {
        let res = self.each(|d| {
            let path = self.shard_path(d, to);
            match fs::copy(self.shard_path(d, from), &path) {
                // A missing source shard is rebuilt later, if the source has enough others.
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
                res => res?,
            };
            File::open(&path)?.sync_data()?;
            File::open(path.parent().expect("shard paths have a parent"))?.sync_all()
        });
        if res.is_err() {
            self.remove(to);
        }
        res.map(drop)
    }

    /// Checks a blob's shard files exist with the right size and rebuilds those that do not.
    /// With `deep`, also reads every block, rebuilding shards with corrupt blocks. Returns how
    /// many shards it rebuilt.
    pub fn heal(self: &Arc<Self>, id: u128, len: u64, deep: bool) -> io::Result<usize> {
        let want = self.shard_file_len(len);
        let mut bad: Vec<usize> = self.online().filter(|&d| fs::metadata(self.shard_path(d, id)).map_or(true, |m| m.len() != want)).collect();
        let mut r = ShardReader::new(self.clone(), id, len);
        if deep {
            for b in 0..len.div_ceil(BLOCK as u64) {
                r.check_block(b);
            }
            let more: Vec<usize> = r.bad.iter().copied().filter(|d| !bad.contains(d)).collect();
            bad.extend(more);
        }
        if bad.is_empty() {
            return Ok(0);
        }
        // Rebuild into temporary files, then rename them over the bad shards.
        let tmp = |d: usize| self.shard_path(d, id).with_extension("heal");
        let mut files = Vec::new();
        for &d in &bad {
            files.push(OpenOptions::new().write(true).create(true).truncate(true).open(tmp(d))?);
        }
        for b in 0..len.div_ceil(BLOCK as u64) {
            let block = r.block(b)?;
            let shards = self.encode(&block)?;
            for (&d, f) in bad.iter().zip(&files) {
                write_chunk(f, &shards[d], self.shard_offset(b))?;
            }
        }
        for (&d, f) in bad.iter().zip(&files) {
            f.sync_data()?;
            fs::rename(tmp(d), self.shard_path(d, id))?;
            File::open(self.shard_path(d, id).parent().expect("shard paths have a parent"))?.sync_all()?;
        }
        Ok(bad.len())
    }
}

/// Writes a shard's bytes and their CRC32C at `offset`.
fn write_chunk(f: &File, shard: &[u8], offset: u64) -> io::Result<()> {
    let mut crc = Crc32c::new();
    crc.update(shard);
    f.write_all_at(shard, offset)?;
    f.write_all_at(&crc.value().to_le_bytes(), offset + shard.len() as u64)
}

/// Writes a new blob a block at a time. Blocking.
pub struct ShardWriter {
    disks: Arc<Disks>,
    pub id: u128,
    files: Vec<(usize, File)>,
    blocks: u64,
}

impl ShardWriter {
    pub fn create(disks: Arc<Disks>, id: u128) -> io::Result<ShardWriter> {
        let files = disks.each(|d| OpenOptions::new().write(true).create_new(true).open(disks.shard_path(d, id)))?;
        Ok(ShardWriter { disks, id, files, blocks: 0 })
    }

    /// Writes the next block: `BLOCK` bytes, or fewer for the last one.
    pub fn write_block(&mut self, block: &[u8]) -> io::Result<()> {
        let shards = self.disks.encode(block)?;
        let offset = self.disks.shard_offset(self.blocks);
        self.retain(|d, f| write_chunk(f, &shards[d], offset))?;
        self.blocks += 1;
        Ok(())
    }

    /// Makes the shards durable.
    pub fn finish(mut self) -> io::Result<()> {
        let (disks, id) = (self.disks.clone(), self.id);
        self.retain(|d, f| {
            f.sync_data()?;
            File::open(disks.shard_path(d, id).parent().expect("shard paths have a parent"))?.sync_all()
        })
    }

    /// Runs `f` on each shard file, dropping those of disks it fails on.
    fn retain(&mut self, mut f: impl FnMut(usize, &File) -> io::Result<()>) -> io::Result<()> {
        let disks = &self.disks;
        self.files.retain(|(d, file)| match f(*d, file) {
            Ok(()) => true,
            Err(e) => {
                disks.fail(*d, &e);
                false
            }
        });
        disks.check_quorum()
    }
}

/// Reads a blob, rebuilding blocks whose shards are missing or corrupt. Blocking.
pub struct ShardReader {
    disks: Arc<Disks>,
    id: u128,
    len: u64,
    /// Opened on first use; `None` once a disk's shard proved missing.
    files: Vec<Option<Option<File>>>,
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
        self.shard_into(d, b, &mut buf).then(|| {
            buf.truncate(s);
            buf
        })
    }

    /// Reads shard `d` of block `b` and its CRC into `buf` (shard length + 4 bytes); whether it
    /// was readable and intact.
    fn shard_into(&mut self, d: usize, b: u64, buf: &mut [u8]) -> bool {
        if !self.disks.is_online(d) {
            return false;
        }
        let file = self.files[d].get_or_insert_with(|| File::open(self.disks.shard_path(d, self.id)).ok()).as_ref();
        let s = buf.len() - 4;
        let ok = file.is_some_and(|f| f.read_exact_at(buf, self.disks.shard_offset(b)).is_ok()) && {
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
            // lands where the next shard then goes.
            let mut block = vec![0; k * s + 4];
            let intact: Vec<bool> = (0..k).map(|d| self.shard_into(d, b, &mut block[d * s..(d + 1) * s + 4])).collect();
            let missing = intact.iter().filter(|ok| !**ok).count();
            if missing > 0 {
                let mut parity = Vec::new();
                for p in 0..self.disks.parity {
                    if parity.len() == missing {
                        break;
                    }
                    if let Some(shard) = self.shard(k + p, b, s) {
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
        write(&disks, 1, &body);
        assert_eq!(fs::metadata(disks.shard_path(0, 1)).unwrap().len(), disks.shard_file_len(body.len() as u64));
        let read = |at, n| ShardReader::new(disks.clone(), 1, body.len() as u64).read_at(at, n).unwrap();
        assert_eq!(read(0, body.len()), body);

        fs::remove_file(disks.shard_path(0, 1)).unwrap();
        fs::remove_file(disks.shard_path(4, 1)).unwrap();
        File::options().write(true).open(disks.shard_path(1, 1)).unwrap().write_all_at(b"X", disks.shard_offset(1) + 5).unwrap();
        assert_eq!(read(BLOCK as u64 - 10, 20), body[BLOCK - 10..BLOCK + 10]);
        let mut r = ShardReader::new(disks.clone(), 1, body.len() as u64);
        r.read_at(0, body.len()).unwrap();
        r.bad.sort();
        assert_eq!(r.bad, [0, 1, 4]);
        fs::remove_file(disks.shard_path(5, 1)).unwrap();
        assert!(ShardReader::new(disks.clone(), 1, body.len() as u64).read_at(BLOCK as u64, 10).is_err());

        assert_eq!(disks.heal(1, body.len() as u64, true).unwrap_err().kind(), ErrorKind::InvalidData, "too damaged to heal");
        write(&disks, 2, &body);
        fs::remove_file(disks.shard_path(2, 2)).unwrap();
        assert_eq!(disks.heal(2, body.len() as u64, false).unwrap(), 1);
        assert_eq!(disks.heal(2, body.len() as u64, true).unwrap(), 0);
        File::options().write(true).open(disks.shard_path(5, 2)).unwrap().write_all_at(b"X", 7).unwrap();
        assert_eq!(disks.heal(2, body.len() as u64, false).unwrap(), 0, "a quick check sees sizes only");
        assert_eq!(disks.heal(2, body.len() as u64, true).unwrap(), 1, "corrupt parity");
        let mut r = ShardReader::new(disks.clone(), 2, body.len() as u64);
        assert_eq!(r.read_at(0, body.len()).unwrap(), body);
        assert!(r.bad.is_empty());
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
        let paths = disks.paths.clone();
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
