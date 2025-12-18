//! Append-only segment files that pack small object bodies, so a small object costs neither a
//! file of its own nor space in the metadata B-tree.
//!
//! Record layout, little-endian:
//!   magic u32 | version u64 | body_len u32 | bucket_len u16 | key_len u16 | bucket | key | body
//! The header lets compaction walk a segment and find each record's object without an index.
//! Each process start writes to a fresh segment, so a torn record can only be the last one in a file.

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, ErrorKind, Read},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::{Deserialize, Serialize};

const MAGIC: u32 = u32::from_le_bytes(*b"OBJ1");
const HEADER: u64 = 20;
#[cfg(not(test))]
const SEGMENT_MAX: u64 = 256 << 20;
#[cfg(test)]
const SEGMENT_MAX: u64 = 64 << 10;

/// Where a record starts.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loc {
    pub seg: u64,
    pub offset: u64,
}

pub fn record_len(bucket: &str, key: &str, body_len: u64) -> u64 {
    HEADER + bucket.len() as u64 + key.len() as u64 + body_len
}

pub fn encode(bucket: &str, key: &str, version: u64, body: &[u8]) -> Vec<u8> {
    let mut r = Vec::with_capacity(record_len(bucket, key, body.len() as u64) as usize);
    r.extend(MAGIC.to_le_bytes());
    r.extend(version.to_le_bytes());
    r.extend((body.len() as u32).to_le_bytes());
    r.extend((bucket.len() as u16).to_le_bytes());
    r.extend((key.len() as u16).to_le_bytes());
    r.extend(bucket.as_bytes());
    r.extend(key.as_bytes());
    r.extend(body);
    r
}

pub struct Record {
    pub offset: u64,
    pub bucket: String,
    pub key: String,
    pub version: u64,
    pub body: Vec<u8>,
}

/// Calls `f` for each record in order, stopping at the end or at a torn record.
pub fn scan<E: From<io::Error>>(path: &Path, mut f: impl FnMut(Record) -> Result<(), E>) -> Result<(), E> {
    let mut r = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut offset = 0;
    loop {
        let mut h = [0u8; HEADER as usize];
        match r.read_exact(&mut h) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
            res => res?,
        }
        let int = |a: usize, b: usize| h[a..b].iter().rev().fold(0u64, |n, &x| n << 8 | u64::from(x));
        if int(0, 4) != u64::from(MAGIC) {
            return Ok(());
        }
        let (version, body_len, bucket_len, key_len) = (int(4, 12), int(12, 16) as usize, int(16, 18) as usize, int(18, 20) as usize);
        let mut rest = vec![0; bucket_len + key_len + body_len];
        match r.read_exact(&mut rest) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(()),
            res => res?,
        }
        let body = rest.split_off(bucket_len + key_len);
        let key = rest.split_off(bucket_len);
        let (Ok(bucket), Ok(key)) = (String::from_utf8(rest), String::from_utf8(key)) else { return Ok(()) };
        let len = record_len(&bucket, &key, body.len() as u64);
        f(Record { offset, bucket, key, version, body })?;
        offset += len;
    }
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

    /// Reads a record's body. NotFound means compaction removed the segment: re-read the metadata.
    pub fn read_body(&self, loc: Loc, bucket: &str, key: &str, len: u64) -> io::Result<Vec<u8>> {
        let cached = self.files.read().expect("segment map lock").get(&loc.seg).cloned();
        let file = match cached {
            Some(f) => f,
            None => {
                let f = Arc::new(File::open(self.path(loc.seg))?);
                self.files.write().expect("segment map lock").entry(loc.seg).or_insert(f).clone()
            }
        };
        let mut body = vec![0; len as usize];
        file.read_exact_at(&mut body, loc.offset + record_len(bucket, key, 0))?;
        Ok(body)
    }

    /// Deletes a segment. Readers that already hold its handle can still finish.
    pub fn remove(&self, seg: u64) -> io::Result<()> {
        fs::remove_file(self.path(seg))?;
        self.files.write().expect("segment map lock").remove(&seg);
        Ok(())
    }

    /// Starts a new segment after all existing ones.
    pub fn writer(self: &Arc<Self>) -> io::Result<Writer> {
        let next = self.ids()?.last().map_or(1, |id| id + 1);
        Writer::create(self.clone(), next)
    }
}

pub struct Writer {
    segments: Arc<Segments>,
    file: Arc<File>,
    seg: u64,
    len: u64,
}

impl Writer {
    fn create(segments: Arc<Segments>, seg: u64) -> io::Result<Writer> {
        let file = Arc::new(OpenOptions::new().read(true).write(true).create_new(true).open(segments.path(seg))?);
        File::open(&segments.dir)?.sync_all()?;
        segments.files.write().expect("segment map lock").insert(seg, file.clone());
        segments.active.store(seg, Ordering::Release);
        Ok(Writer { segments, file, seg, len: 0 })
    }

    /// Appends the records and makes them durable with a single fsync.
    pub fn append(&mut self, records: &[&[u8]]) -> io::Result<Vec<Loc>> {
        let total: u64 = records.iter().map(|r| r.len() as u64).sum();
        if self.len > 0 && self.len + total > SEGMENT_MAX {
            *self = Writer::create(self.segments.clone(), self.seg + 1)?;
        }
        let mut buf = Vec::with_capacity(total as usize);
        let mut locs = Vec::with_capacity(records.len());
        for r in records {
            locs.push(Loc { seg: self.seg, offset: self.len + buf.len() as u64 });
            buf.extend_from_slice(r);
        }
        // A failed write leaves `len` unchanged, so the next append overwrites the partial bytes.
        self.file.write_all_at(&buf, self.len)?;
        self.file.sync_data()?;
        self.len += total;
        Ok(locs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_scan_read() {
        let dir = std::env::temp_dir().join(format!("objelith-seg-{}", uuid::Uuid::new_v4().simple()));
        let segs = Arc::new(Segments::open(dir.clone()).unwrap());
        let mut w = segs.writer().unwrap();
        let (a, b) = (encode("b", "k1", 0, b"hello"), encode("b", "key/2", 7, b""));
        let locs = w.append(&[&a, &b]).unwrap();
        assert_eq!(segs.read_body(locs[0], "b", "k1", 5).unwrap(), b"hello");

        // A torn tail (crash mid-append) ends the scan without an error.
        let torn = encode("b", "k3", 0, b"lost");
        segs.files.read().unwrap()[&locs[0].seg].write_all_at(&torn[..10], w.len).unwrap();
        let mut seen = Vec::new();
        scan::<io::Error>(&segs.path(locs[0].seg), |r| {
            seen.push((r.offset, r.key, r.version, r.body));
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, [(0, "k1".into(), 0, b"hello".to_vec()), (locs[1].offset, "key/2".into(), 7, vec![])]);
        fs::remove_dir_all(dir).unwrap();
    }
}
