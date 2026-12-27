//! Append-only segment files: the write-ahead log of metadata changes, which also packs small
//! object bodies, so a small object costs neither a file of its own nor space in the metadata
//! B-tree.
//!
//! Record layout, little-endian:
//!   magic u32 | crc u32 | version u64 | body_len u32 | op_len u32 | bucket_len u16 | key_len u16 |
//!   bucket | key | body | op
//! `crc` is the CRC32C of everything after it. `op` is the logged metadata change (see
//! `store::Op`). Bucket, key and version let compaction find the object a body belongs to
//! without an index. Each process start writes to a fresh segment, so a torn record can only be
//! the last one in a file.

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, ErrorKind, Read, Seek, SeekFrom},
    os::fd::AsRawFd,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{checksum::Crc32c, pool::BufPool};

const MAGIC: u32 = u32::from_le_bytes(*b"OBJ2");
const HEADER: u64 = 28;
#[cfg(not(test))]
const SEGMENT_MAX: u64 = 256 << 20;
#[cfg(test)]
const SEGMENT_MAX: u64 = 64 << 10;

/// Pooled buffer size for small-object segment reads (up to 128 KiB body + header/key + op prefetch).
const SEG_BUF: usize = 140 << 10;
const OP_PREFETCH: usize = 512;

static SEG_POOL: BufPool = BufPool::new(64);

fn seg_buf(min_len: usize) -> Vec<u8> {
    if min_len <= SEG_BUF {
        if let Some(buf) = SEG_POOL.take() {
            return buf;
        }
        return vec![0; SEG_BUF];
    }
    vec![0; min_len]
}

fn recycle_seg_buf(buf: Vec<u8>) {
    if buf.len() == SEG_BUF {
        SEG_POOL.put(buf);
    }
}

struct SegReadBuf {
    buf: Vec<u8>,
    start: usize,
    end: usize,
}

impl AsRef<[u8]> for SegReadBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }
}

impl Drop for SegReadBuf {
    fn drop(&mut self) {
        recycle_seg_buf(std::mem::take(&mut self.buf));
    }
}

/// Writes `slices` sequentially starting at `offset` using `pwritev` without staging copies.
fn pwritev_all(file: &File, slices: &[&[u8]], mut offset: u64) -> io::Result<()> {
    const MAX_IOV: usize = 64;
    let fd = file.as_raw_fd();
    let mut idx = 0;
    let mut slice_off = 0;
    while idx < slices.len() {
        let mut iovs = [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; MAX_IOV];
        let mut count = 0;
        let mut i = idx;
        let mut off = slice_off;
        while i < slices.len() && count < MAX_IOV {
            let s = &slices[i][off..];
            if !s.is_empty() {
                iovs[count] = libc::iovec { iov_base: s.as_ptr().cast_mut().cast(), iov_len: s.len() };
                count += 1;
            }
            i += 1;
            off = 0;
        }
        if count == 0 {
            break;
        }
        // SAFETY: every iovec points to a live slice borrowed from `slices` for the duration of the syscall.
        let n = unsafe { libc::pwritev(fd, iovs.as_ptr(), count as libc::c_int, offset as libc::off_t) };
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
        let mut written = n as usize;
        offset += written as u64;
        while idx < slices.len() && written > 0 {
            let rem = slices[idx].len() - slice_off;
            if written >= rem {
                written -= rem;
                idx += 1;
                slice_off = 0;
            } else {
                slice_off += written;
                written = 0;
            }
        }
    }
    Ok(())
}

/// Where a record starts.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loc {
    pub seg: u64,
    pub offset: u64,
}

/// Bytes a record takes without its op: what an object version keeps alive.
pub fn record_len(bucket: &str, key: &str, body_len: u64) -> u64 {
    HEADER + bucket.len() as u64 + key.len() as u64 + body_len
}

static SEG_WRITE_POOL: BufPool = BufPool::new(64);
const SEG_WRITE_CAP_LIMIT: usize = 144 << 10;

pub(crate) fn trim_pools() -> usize {
    SEG_POOL.trim() + SEG_WRITE_POOL.trim()
}

/// Pooled buffer holding an encoded segment record until the commit batch drops it.
pub struct RecordBuf(Vec<u8>);

impl RecordBuf {
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

impl std::ops::Deref for RecordBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.0
    }
}

impl From<Vec<u8>> for RecordBuf {
    fn from(v: Vec<u8>) -> Self {
        RecordBuf(v)
    }
}

impl Drop for RecordBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if v.capacity() >= 4096 && v.capacity() <= SEG_WRITE_CAP_LIMIT {
            SEG_WRITE_POOL.put(v);
        }
    }
}

/// Encodes a record into a pooled [`RecordBuf`] to avoid 64 KiB alloc/free churn per small PUT.
pub fn encode_pooled(bucket: &str, key: &str, version: u64, body: &[u8], op: &[u8]) -> RecordBuf {
    let need = (record_len(bucket, key, body.len() as u64) as usize) + op.len();
    let mut r = if (4096..=SEG_WRITE_CAP_LIMIT).contains(&need) {
        SEG_WRITE_POOL.take_with_cap(need).unwrap_or_else(|| Vec::with_capacity(need))
    } else {
        Vec::with_capacity(need)
    };
    encode_into(&mut r, bucket, key, version, body, op);
    RecordBuf(r)
}

pub fn encode(bucket: &str, key: &str, version: u64, body: &[u8], op: &[u8]) -> Vec<u8> {
    let mut r = Vec::with_capacity((record_len(bucket, key, body.len() as u64) as usize) + op.len());
    encode_into(&mut r, bucket, key, version, body, op);
    r
}

fn encode_into(r: &mut Vec<u8>, bucket: &str, key: &str, version: u64, body: &[u8], op: &[u8]) {
    r.extend_from_slice(&MAGIC.to_le_bytes());
    r.extend_from_slice(&[0; 4]);
    r.extend_from_slice(&version.to_le_bytes());
    r.extend_from_slice(&(body.len() as u32).to_le_bytes());
    r.extend_from_slice(&(op.len() as u32).to_le_bytes());
    r.extend_from_slice(&(bucket.len() as u16).to_le_bytes());
    r.extend_from_slice(&(key.len() as u16).to_le_bytes());
    r.extend_from_slice(bucket.as_bytes());
    r.extend_from_slice(key.as_bytes());
    r.extend_from_slice(body);
    r.extend_from_slice(op);
    let mut crc = Crc32c::new();
    crc.update(&r[8..]);
    r[4..8].copy_from_slice(&crc.value().to_le_bytes());
}

pub struct Record {
    pub offset: u64,
    pub bucket: String,
    pub key: String,
    pub proposed_seq: u64,
    pub body: Vec<u8>,
    pub op: Vec<u8>,
}

/// Calls `f` for each record from byte `from` on, in order, stopping at the end or at a torn
/// tail: a record cut short by a crash. A writer never appends to a segment it did not create,
/// so a torn record is the file's last; a bad record with a whole one after it is corruption,
/// and an error.
pub fn scan<E: From<io::Error>>(path: &Path, from: u64, mut f: impl FnMut(Record) -> Result<(), E>) -> Result<(), E> {
    let mut file = File::open(path)?;
    let end = file.metadata()?.len();
    file.seek(SeekFrom::Start(from))?;
    let mut r = BufReader::with_capacity(1 << 20, file);
    let mut offset = from;
    loop {
        let mut h = [0u8; HEADER as usize];
        match r.read_exact(&mut h) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
            res => res?,
        }
        let int = |a: usize, b: usize| h[a..b].iter().rev().fold(0u64, |n, &x| n << 8 | u64::from(x));
        if int(0, 4) != u64::from(MAGIC) {
            return torn(path, offset);
        }
        let (crc, version, body_len, op_len) = (int(4, 8) as u32, int(8, 16), int(16, 20) as usize, int(20, 24) as usize);
        let (bucket_len, key_len) = (int(24, 26) as usize, int(26, 28) as usize);
        let rest_len = bucket_len + key_len + body_len + op_len;
        if offset + HEADER + rest_len as u64 > end {
            return torn(path, offset);
        }
        let mut rest = vec![0; rest_len];
        r.read_exact(&mut rest)?;
        let mut check = Crc32c::new();
        check.update(&h[8..]);
        check.update(&rest);
        if check.value() != crc {
            return torn(path, offset);
        }
        let op = rest.split_off(bucket_len + key_len + body_len);
        let body = rest.split_off(bucket_len + key_len);
        let key = rest.split_off(bucket_len);
        let (Ok(bucket), Ok(key)) = (String::from_utf8(rest), String::from_utf8(key)) else { return torn(path, offset) };
        let len = record_len(&bucket, &key, body.len() as u64) + op.len() as u64;
        f(Record { offset, bucket, key, proposed_seq: version, body, op })?;
        offset += len;
    }
}

/// Ends a scan at the bad record at `offset` if it is a torn tail, with no whole record after it.
fn torn<E: From<io::Error>>(path: &Path, offset: u64) -> Result<(), E> {
    let mut rest = Vec::new();
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset + 1))?;
    file.read_to_end(&mut rest)?;
    if (0..rest.len()).any(|i| whole_record_at(&rest[i..])) {
        let msg = format!("{}: the record at byte {offset} is corrupt, and whole records follow it", path.display());
        return Err(io::Error::new(ErrorKind::InvalidData, msg).into());
    }
    Ok(())
}

fn whole_record_at(b: &[u8]) -> bool {
    let Some(h) = b.get(..HEADER as usize) else { return false };
    let int = |a: usize, z: usize| h[a..z].iter().rev().fold(0u64, |n, &x| n << 8 | u64::from(x)) as usize;
    if int(0, 4) != MAGIC as usize {
        return false;
    }
    let Some(rest) = b.get(HEADER as usize..HEADER as usize + int(16, 20) + int(20, 24) + int(24, 26) + int(26, 28)) else { return false };
    let mut check = Crc32c::new();
    check.update(&h[8..]);
    check.update(rest);
    check.value() == int(4, 8) as u32
}

pub struct Segments {
    dir: PathBuf,
    files: RwLock<HashMap<u64, Arc<File>>>,
    active: AtomicU64,
}

impl Segments {
    pub fn open(dir: PathBuf) -> io::Result<Segments> {
        fs::create_dir_all(&dir)?;
        Ok(Segments { dir, files: RwLock::default(), active: AtomicU64::new(0) })
    }

    pub fn path(&self, seg: u64) -> PathBuf {
        self.dir.join(format!("{seg:016x}.seg"))
    }

    pub fn size(&self, seg: u64) -> io::Result<u64> {
        Ok(fs::metadata(self.path(seg))?.len())
    }

    /// The segment currently appended to; every lower id is immutable.
    pub fn active(&self) -> u64 {
        self.active.load(Ordering::Acquire)
    }

    pub fn ids(&self) -> io::Result<Vec<u64>> {
        let mut ids = Vec::new();
        for e in fs::read_dir(&self.dir)? {
            let name = e?.file_name();
            if let Some(id) = name.to_str().and_then(|n| n.strip_suffix(".seg")).and_then(|n| u64::from_str_radix(n, 16).ok()) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    /// Reads a record's body, checked against the record's CRC, bucket, key and body length:
    /// a mismatch is InvalidData. NotFound means compaction removed the segment: re-read the
    /// metadata.
    pub fn read_body(&self, loc: Loc, bucket: &str, key: &str, len: u64) -> io::Result<Bytes> {
        let cached = self.files.read().expect("segment map lock").get(&loc.seg).cloned();
        let file = match cached {
            Some(f) => f,
            None => {
                let f = Arc::new(File::open(self.path(loc.seg))?);
                self.files.write().expect("segment map lock").entry(loc.seg).or_insert(f).clone()
            }
        };
        let head = record_len(bucket, key, 0) as usize;
        let need = head + len as usize;
        let want = need + OP_PREFETCH;
        let mut buf = seg_buf(want);
        // Single pread trying to capture header + body + op together (up to `want` bytes).
        let mut got = 0usize;
        while got < need {
            let n = file.read_at(&mut buf[got..want], loc.offset + got as u64)?;
            if n == 0 {
                recycle_seg_buf(buf);
                return Err(io::Error::new(ErrorKind::UnexpectedEof, "failed to fill whole buffer"));
            }
            got += n;
        }
        let int = |a: usize, b: usize| buf[a..b].iter().rev().fold(0u64, |n, &x| n << 8 | u64::from(x));
        let op_len = int(20, 24) as usize;
        let (b, k) = buf[HEADER as usize..head].split_at(bucket.len());
        let fits = int(0, 4) == u64::from(MAGIC) && int(16, 20) == len && int(24, 26) == bucket.len() as u64 && int(26, 28) == key.len() as u64;
        if !fits || b != bucket.as_bytes() || k != key.as_bytes() || op_len as u64 > SEGMENT_MAX {
            recycle_seg_buf(buf);
            return Err(io::Error::new(ErrorKind::InvalidData, format!("segment {:x} offset {}: not the record of {bucket}/{key}", loc.seg, loc.offset)));
        }
        let want_crc = int(4, 8);
        let mut crc = Crc32c::new();
        let total = need + op_len;
        if got >= total {
            crc.update(&buf[8..total]);
        } else {
            // Op extended past our prefetch window: hash what we have and stream the remaining
            // op tail in fixed stack chunks so a corrupt large `op_len` never allocates megabytes.
            crc.update(&buf[8..got]);
            let mut pos = loc.offset + got as u64;
            let mut rem = total - got;
            let mut scratch = [0u8; 8192];
            while rem > 0 {
                let take = rem.min(scratch.len());
                if let Err(e) = file.read_exact_at(&mut scratch[..take], pos) {
                    recycle_seg_buf(buf);
                    return Err(e);
                }
                crc.update(&scratch[..take]);
                pos += take as u64;
                rem -= take;
            }
        }
        if u64::from(crc.value()) != want_crc {
            recycle_seg_buf(buf);
            return Err(io::Error::new(ErrorKind::InvalidData, format!("segment {:x} offset {}: {bucket}/{key} fails its CRC", loc.seg, loc.offset)));
        }
        Ok(Bytes::from_owner(SegReadBuf { buf, start: head, end: need }))
    }

    pub fn sound(&self, seg: u64) -> io::Result<bool> {
        let mut end = 0;
        let scanned = scan(&self.path(seg), 0, |r| -> io::Result<()> {
            end = r.offset + record_len(&r.bucket, &r.key, r.body.len() as u64) + r.op.len() as u64;
            Ok(())
        });
        match scanned {
            Ok(()) => {
                let still_written_to = seg == self.active();
                Ok(still_written_to || end == self.size(seg)?)
            }
            Err(e) if e.kind() == ErrorKind::InvalidData => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Deletes a segment. Readers that already hold its handle can still finish.
    pub fn remove(&self, seg: u64) -> io::Result<()> {
        fs::remove_file(self.path(seg))?;
        // Drop the `Arc<File>` after releasing the map lock: closing the last fd of an unlinked
        // segment synchronously evicts its page cache and frees its extents, which would otherwise
        // block every concurrent `read_body` on `self.files.read()`.
        let file = self.files.write().expect("segment map lock").remove(&seg);
        drop(file);
        Ok(())
    }

    pub fn sync_dir(&self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }

    /// Goes on writing at `at`, the end of the last segment.
    pub fn writer_from(self: &Arc<Self>, at: Loc) -> io::Result<Writer> {
        let file = Arc::new(OpenOptions::new().read(true).write(true).open(self.path(at.seg))?);
        Ok(Writer::on(self.clone(), file, at))
    }

    /// Starts segment `seg`, which must come after all existing ones.
    pub fn writer_at(self: &Arc<Self>, seg: u64) -> io::Result<Writer> {
        Writer::create(self.clone(), seg)
    }
}

/// Unsynced segment appends kick async kernel writeback every `FLUSH_EVERY` bytes so periodic
/// checkpoints do not hit a large dirty-page stall on `fdatasync`.
const FLUSH_EVERY: u64 = 4 << 20;

pub struct Writer {
    segments: Arc<Segments>,
    file: Arc<File>,
    seg: u64,
    len: u64,
    unsynced: bool,
    flushed_to: u64,
}

impl Writer {
    fn create(segments: Arc<Segments>, seg: u64) -> io::Result<Writer> {
        let file = Arc::new(OpenOptions::new().read(true).write(true).create_new(true).open(segments.path(seg))?);
        segments.sync_dir()?;
        Ok(Writer::on(segments, file, Loc { seg, offset: 0 }))
    }

    fn on(segments: Arc<Segments>, file: Arc<File>, at: Loc) -> Writer {
        segments.files.write().expect("segment map lock").insert(at.seg, file.clone());
        segments.active.store(at.seg, Ordering::Release);
        Writer { segments, file, seg: at.seg, len: at.offset, unsynced: false, flushed_to: at.offset }
    }

    pub fn position(&self) -> Loc {
        Loc { seg: self.seg, offset: self.len }
    }

    /// Appends the records; with `sync`, makes them and any appended before durable with a
    /// single fsync.
    pub fn append(&mut self, records: &[&[u8]], sync: bool) -> io::Result<Vec<Loc>> {
        let total: u64 = records.iter().map(|r| r.len() as u64).sum();
        if self.len > 0 && self.len + total > SEGMENT_MAX {
            self.sync()?;
            *self = Writer::create(self.segments.clone(), self.seg + 1)?;
        }
        let mut locs = Vec::with_capacity(records.len());
        let mut pos = self.len;
        for r in records {
            locs.push(Loc { seg: self.seg, offset: pos });
            pos += r.len() as u64;
        }
        // A failed write leaves `len` unchanged, so the next append overwrites the partial bytes.
        match records {
            [] => {}
            [single] => self.file.write_all_at(single, self.len)?,
            many => pwritev_all(&self.file, many, self.len)?,
        }
        self.unsynced = true;
        if sync {
            self.sync()?;
            self.len += total;
            self.flushed_to = self.len;
        } else {
            self.len += total;
            if self.len - self.flushed_to >= FLUSH_EVERY {
                self.flush_async();
            }
        }
        Ok(locs)
    }

    #[cfg(target_os = "linux")]
    fn flush_async(&mut self) {
        let len = self.len - self.flushed_to;
        // SAFETY: advisory async writeback hint on an open fd; errors are non-fatal because
        // `sync()` still performs a full `fdatasync` at checkpoint time.
        unsafe {
            libc::sync_file_range(self.file.as_raw_fd(), self.flushed_to as libc::off64_t, len as libc::off64_t, libc::SYNC_FILE_RANGE_WRITE);
        }
        self.flushed_to = self.len;
    }

    #[cfg(not(target_os = "linux"))]
    fn flush_async(&mut self) {
        self.flushed_to = self.len;
    }

    pub fn sync(&mut self) -> io::Result<()> {
        if self.unsynced {
            self.file.sync_data()?;
            self.unsynced = false;
            self.flushed_to = self.len;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_scan_read() {
        let dir = std::env::temp_dir().join(format!("objelith-seg-{}", uuid::Uuid::new_v4().simple()));
        let segs = Arc::new(Segments::open(dir.clone()).unwrap());
        let mut w = segs.writer_at(1).unwrap();
        let (a, b) = (encode("b", "k1", 0, b"hello", b"op1"), encode("b", "key/2", 7, b"", b""));
        let locs = w.append(&[&a, &b], true).unwrap();
        assert_eq!(&segs.read_body(locs[0], "b", "k1", 5).unwrap()[..], b"hello");
        let bad = |r: io::Result<Bytes>| r.unwrap_err().kind() == ErrorKind::InvalidData;
        assert!(bad(segs.read_body(locs[0], "b", "k2", 5)), "another key's record");
        assert!(bad(segs.read_body(locs[0], "b", "k1", 4)), "another length");
        let file = segs.files.read().unwrap()[&locs[0].seg].clone();
        for at in [HEADER + 4, a.len() as u64 - 1] {
            let mut byte = [0];
            file.read_exact_at(&mut byte, at).unwrap();
            file.write_all_at(&[byte[0] ^ 1], at).unwrap();
            assert!(bad(segs.read_body(locs[0], "b", "k1", 5)), "a flipped byte at {at}");
            file.write_all_at(&byte, at).unwrap();
        }
        assert_eq!(&segs.read_body(locs[0], "b", "k1", 5).unwrap()[..], b"hello");

        // A torn tail (crash mid-append) ends the scan without an error.
        let torn = encode("b", "k3", 0, b"lost", b"");
        segs.files.read().unwrap()[&locs[0].seg].write_all_at(&torn[..30], w.len).unwrap();
        let scanned = |from| {
            let mut seen = Vec::new();
            scan::<io::Error>(&segs.path(locs[0].seg), from, |r| {
                seen.push((r.offset, r.key, r.proposed_seq, r.body, r.op));
                Ok(())
            })
            .map(|()| seen)
        };
        let seen = |from| scanned(from).unwrap();
        let first = (0, "k1".into(), 0, b"hello".to_vec(), b"op1".to_vec());
        let second = (locs[1].offset, "key/2".into(), 7, vec![], vec![]);
        assert_eq!(seen(0), [first.clone(), second.clone()]);
        assert_eq!(seen(locs[1].offset), std::slice::from_ref(&second), "scan resumes at a record boundary");

        // A flipped byte in the last whole record makes it part of the torn tail.
        let file = segs.files.read().unwrap()[&locs[0].seg].clone();
        file.write_all_at(b"X", locs[1].offset + 9).unwrap();
        assert_eq!(seen(0), std::slice::from_ref(&first));
        // One in a record with a whole one after it is corruption: an error, not an end.
        file.write_all_at(&b, locs[1].offset).unwrap();
        file.write_all_at(b"X", 30).unwrap();
        assert_eq!(scanned(0).unwrap_err().kind(), ErrorKind::InvalidData);
        file.write_all_at(&a, 0).unwrap();
        assert_eq!(seen(0), [first, second]);
        file.write_all_at(&u32::MAX.to_le_bytes(), 16).unwrap();
        assert_eq!(scanned(0).unwrap_err().kind(), ErrorKind::InvalidData);
        fs::remove_dir_all(dir).unwrap();
    }

    /// Records with random contents, then a cut, a flipped byte or garbage: a scan yields the
    /// records before the damage and stops at a torn tail, or reports corruption when whole
    /// records follow; a body read returns the body or InvalidData. Never a wrong record.
    #[test]
    fn fuzz_damaged_segments() {
        /// Bucket, key, version, body, op.
        type Rec = (String, String, u64, Vec<u8>, Vec<u8>);
        let dir = std::env::temp_dir().join(format!("objelith-seg-fuzz-{}", uuid::Uuid::new_v4().simple()));
        let segs = Arc::new(Segments::open(dir.clone()).unwrap());
        let mut seg = 0;
        crate::fuzz::run("fuzz_damaged_segments", 200, |rng| {
            seg += 1;
            let records: Vec<Rec> = (0..rng.below(6) + 1)
                .map(|_| {
                    let name = |rng: &mut crate::fuzz::Rng, n| (0..rng.below(n) + 1).map(|_| (b'a' + rng.below(26) as u8) as char).collect::<String>();
                    let (bucket, key) = (name(rng, 8), name(rng, 40));
                    let (body, op) = (rng.data(5000), {
                        let len = rng.below(300);
                        rng.bytes(len)
                    });
                    (bucket, key, rng.next(), body, op)
                })
                .collect();
            let encoded: Vec<Vec<u8>> = records.iter().map(|(b, k, v, body, op)| encode(b, k, *v, body, op)).collect();
            let mut w = segs.writer_at(seg).unwrap();
            let locs = w.append(&encoded.iter().map(Vec::as_slice).collect::<Vec<_>>(), false).unwrap();
            let path = segs.path(seg);
            let mut bytes = fs::read(&path).unwrap();
            let ends: Vec<usize> = locs.iter().zip(&encoded).map(|(l, e)| l.offset as usize + e.len()).collect();
            // The first record the damage lands in, whether whole records follow it, and which
            // records a read by location still finds whole.
            let (damaged, whole_after, readable): (_, _, Vec<bool>) = match rng.below(3) {
                0 => {
                    let cut = rng.below(bytes.len());
                    bytes.truncate(cut);
                    (ends.iter().position(|&e| e > cut), false, ends.iter().map(|&e| e <= cut).collect())
                }
                1 => {
                    let at = rng.below(bytes.len());
                    bytes[at] ^= 1 << rng.below(8);
                    let i = ends.iter().position(|&e| e > at).unwrap();
                    (Some(i), i + 1 < records.len(), (0..records.len()).map(|j| j != i).collect())
                }
                _ => {
                    bytes.extend({
                        let len = rng.below(100) + 1;
                        rng.bytes(len)
                    });
                    (None, false, vec![true; records.len()])
                }
            };
            fs::write(&path, &bytes).unwrap();
            segs.files.write().unwrap().remove(&seg);
            let mut seen = Vec::new();
            let res = scan::<io::Error>(&path, 0, |r| {
                seen.push((r.bucket, r.key, r.proposed_seq, r.body, r.op));
                Ok(())
            });
            let intact = damaged.unwrap_or(records.len());
            assert_eq!(seen.len(), intact, "records scanned before the damage");
            assert!(seen.iter().zip(&records).all(|(a, b)| a == b), "a scanned record differs");
            match res {
                Ok(()) => assert!(!whole_after, "corruption before whole records passed as a torn tail"),
                Err(e) => assert!(whole_after && e.kind() == ErrorKind::InvalidData, "{e}"),
            }
            for (i, ((bucket, key, _, body, _), loc)) in records.iter().zip(&locs).enumerate() {
                match segs.read_body(*loc, bucket, key, body.len() as u64) {
                    Ok(got) => assert!(readable[i] && got == *body, "record {i} read back wrong"),
                    Err(e) => assert!(!readable[i] && matches!(e.kind(), ErrorKind::InvalidData | ErrorKind::UnexpectedEof), "record {i}: {e}"),
                }
            }
            // Any bytes at all: a scan ends, with records or an error, and does not panic.
            let junk = rng.data(3000);
            fs::write(&path, &junk).unwrap();
            let _ = scan::<io::Error>(&path, 0, |_| Ok(()));
        });
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn batch_pwritev_and_large_op_read_body() {
        let dir = std::env::temp_dir().join(format!("objelith-seg-batch-{}", uuid::Uuid::new_v4().simple()));
        let segs = Arc::new(Segments::open(dir.clone()).unwrap());
        let mut w = segs.writer_at(1).unwrap();
        let big_op = vec![0xAB; OP_PREFETCH + 2048];
        let body0 = vec![0x11; 100];
        let body1 = vec![0x22; 70_000];
        let r0 = encode("b", "k0", 1, &body0, &big_op);
        let r1 = encode("b", "k1", 2, &body1, b"small-op");
        let locs = w.append(&[r0.as_slice(), r1.as_slice()], true).unwrap();
        assert_eq!(locs.len(), 2);

        assert_eq!(segs.read_body(locs[0], "b", "k0", body0.len() as u64).unwrap().as_ref(), body0.as_slice());
        assert_eq!(segs.read_body(locs[1], "b", "k1", body1.len() as u64).unwrap().as_ref(), body1.as_slice());
        fs::remove_dir_all(dir).unwrap();
    }
}
