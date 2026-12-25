//! LZ4 compression of blobs: a frame per `FRAME` bytes of plaintext, so a ranged read
//! decompresses only the frames it covers. A compressed blob holds its frames, then a table of
//! their stored lengths (u32 LE each, top bit set for a frame kept as is because it did not
//! shrink), then the number of frames (u32 LE).

use std::{io, sync::Mutex};

use bytes::Bytes;

use crate::erasure::BLOCK;

pub const FRAME: usize = BLOCK;
const RAW: u32 = 1 << 31;

/// Buffers of [`FRAME`] bytes that held a frame's plaintext, kept for the next ones: zeroing a new
/// one for each frame makes reads slower and takes several times the memory.
static POOL: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());
const POOLED: usize = 32;
/// Frames shorter than this get a buffer of their own size, not to hold a whole one.
const POOL_MIN: usize = 64 << 10;

/// A frame's plaintext: the first `len` bytes of a pooled buffer.
struct Plain {
    buf: Vec<u8>,
    len: usize,
}

impl AsRef<[u8]> for Plain {
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for Plain {
    fn drop(&mut self) {
        if let Ok(mut pool) = POOL.lock()
            && pool.len() < POOLED
        {
            pool.push(std::mem::take(&mut self.buf));
        }
    }
}

#[inline]
fn ends_with_ignore_ascii_case(s: &str, suffix: &str) -> bool {
    s.len() >= suffix.len() && s.as_bytes()[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes())
}

#[inline]
fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

pub fn wanted(content_type: Option<&str>, key: &str) -> bool {
    const TYPES: &[&str] = &[
        "application/json",
        "application/x-ndjson",
        "application/xml",
        "application/javascript",
        "application/yaml",
        "application/x-yaml",
        "application/sql",
        "application/csv",
    ];
    const EXTENSIONS: &[&str] = &["txt", "log", "csv", "tsv", "json", "ndjson", "jsonl", "xml", "html", "htm", "md", "yaml", "yml", "sql", "js", "css", "svg"];
    if let Some(ct) = content_type {
        let ct = ct.split(';').next().unwrap_or_default().trim();
        if starts_with_ignore_ascii_case(ct, "text/")
            || ends_with_ignore_ascii_case(ct, "+json")
            || ends_with_ignore_ascii_case(ct, "+xml")
            || TYPES.iter().any(|t| ct.eq_ignore_ascii_case(t))
        {
            return true;
        }
    }
    if let Some((_, ext)) = key.rsplit_once('.')
        && !ext.contains('/')
        && EXTENSIONS.iter().any(|e| ext.eq_ignore_ascii_case(e))
    {
        return true;
    }
    false
}

#[derive(Default)]
pub struct Compressor {
    frame: Vec<u8>,
    table: Vec<u32>,
}

impl Compressor {
    /// Appends to `out` the frames `data` completes.
    pub fn push(&mut self, mut data: &[u8], out: &mut Vec<u8>) {
        while !data.is_empty() {
            let take = (FRAME - self.frame.len()).min(data.len());
            self.frame.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.frame.len() == FRAME {
                self.emit(out);
            }
        }
    }

    pub fn finish(mut self, out: &mut Vec<u8>) {
        if !self.frame.is_empty() {
            self.emit(out);
        }
        for len in &self.table {
            out.extend_from_slice(&len.to_le_bytes());
        }
        out.extend_from_slice(&(self.table.len() as u32).to_le_bytes());
    }

    fn emit(&mut self, out: &mut Vec<u8>) {
        let packed = lz4_flex::block::compress(&self.frame);
        if packed.len() < self.frame.len() {
            self.table.push(packed.len() as u32);
            out.extend_from_slice(&packed);
        } else {
            self.table.push(self.frame.len() as u32 | RAW);
            out.extend_from_slice(&self.frame);
        }
        self.frame.clear();
    }
}

pub struct Frames(Vec<(u64, u32)>);

impl Frames {
    /// Reads the table of a blob of `stored` bytes through `read(at, n)`.
    pub fn load(stored: u64, mut read: impl FnMut(u64, usize) -> io::Result<Bytes>) -> io::Result<Frames> {
        let corrupt = || io::Error::new(io::ErrorKind::InvalidData, "compressed blob has a broken frame table");
        let count = u32::from_le_bytes(read(stored.checked_sub(4).ok_or_else(corrupt)?, 4)?[..].try_into().map_err(|_| corrupt())?) as u64;
        let at = stored.checked_sub(4 + 4 * count).ok_or_else(corrupt)?;
        let table = if count == 0 { Bytes::new() } else { read(at, 4 * count as usize)? };
        if table.len() as u64 != 4 * count {
            return Err(corrupt());
        }
        let mut offset = 0;
        let frames = table
            .as_chunks::<4>()
            .0
            .iter()
            .map(|l| {
                let len = u32::from_le_bytes(*l);
                let start = offset;
                offset += (len & !RAW) as u64;
                (start, len)
            })
            .collect();
        if offset != at {
            return Err(corrupt());
        }
        Ok(Frames(frames))
    }

    #[cfg(any(test, fuzzing))]
    pub fn count(&self) -> usize {
        self.0.len()
    }

    /// Frame `i`'s plaintext, from its stored bytes read through `read(at, n)`; `plain` is its
    /// plaintext length.
    pub fn frame(&self, i: usize, plain: usize, read: impl FnOnce(u64, usize) -> io::Result<Bytes>) -> io::Result<Bytes> {
        let &(at, len) = self.0.get(i).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, format!("compressed blob has no frame {i}")))?;
        let stored = read(at, (len & !RAW) as usize)?;
        let bad = |e: String| io::Error::new(io::ErrorKind::InvalidData, format!("frame {i}: {e}"));
        let frame = if len & RAW != 0 {
            stored
        } else if (POOL_MIN..=FRAME).contains(&plain) {
            let buf = POOL.lock().expect("frame pool").pop().unwrap_or_else(|| vec![0; FRAME]);
            let mut out = Plain { buf, len: 0 };
            out.len = lz4_flex::block::decompress_into(&stored, &mut out.buf[..plain]).map_err(|e| bad(e.to_string()))?;
            Bytes::from_owner(out)
        } else {
            lz4_flex::block::decompress(&stored, plain).map_err(|e| bad(e.to_string()))?.into()
        };
        // Readers slice it by that length, and a damaged frame can decode to fewer bytes.
        if frame.len() != plain {
            return Err(bad(format!("{} bytes, not {plain}", frame.len())));
        }
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        // Compressible frames, an incompressible one, and a short last one.
        let mut plain: Vec<u8> = (0..2 * FRAME).map(|i| (i % 7) as u8).collect();
        let mut x = 1u64;
        plain.extend((0..FRAME).map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8
        }));
        plain.extend_from_slice(b"tail");
        let (mut c, mut stored) = (Compressor::default(), Vec::new());
        for piece in plain.chunks(1000) {
            c.push(piece, &mut stored);
        }
        c.finish(&mut stored);
        assert!(stored.len() < plain.len() * 2 / 3);
        let read = |at: u64, n: usize| Ok(Bytes::copy_from_slice(&stored[at as usize..at as usize + n]));
        let frames = Frames::load(stored.len() as u64, read).unwrap();
        for (i, want) in plain.chunks(FRAME).enumerate() {
            assert_eq!(frames.frame(i, want.len(), read).unwrap(), want);
        }
        assert!(Frames::load(stored.len() as u64 - 1, read).is_err());
        assert!(Frames::load(4, |_, _| Ok(Bytes::new())).is_err());
        assert!(Frames::load(8, |at, _| Ok(if at == 4 { Bytes::from_static(&[1, 0, 0, 0]) } else { Bytes::new() })).is_err());
        assert!(wanted(Some("text/plain; charset=utf-8"), "a") && wanted(None, "logs/x.JSON") && !wanted(Some("image/png"), "a.png") && !wanted(None, "dir.json/x"));
    }

    /// A buffer that held another frame shows none of it, whatever length a frame decodes to.
    #[test]
    fn reused_buffers() {
        let packed = |byte: u8, len: usize| {
            let (mut c, mut stored) = (Compressor::default(), Vec::new());
            c.push(&vec![byte; len], &mut stored);
            c.finish(&mut stored);
            stored
        };
        let read = |stored: &[u8], plain: usize| {
            let read = |at: u64, n: usize| Ok(Bytes::copy_from_slice(&stored[at as usize..at as usize + n]));
            Frames::load(stored.len() as u64, read).unwrap().frame(0, plain, read)
        };
        for len in [100, POOL_MIN - 1, POOL_MIN, FRAME] {
            drop(read(&packed(0xaa, FRAME), FRAME).unwrap());
            let stored = packed(0xbb, len);
            assert_eq!(read(&stored, len).unwrap(), vec![0xbb; len]);
            assert!(read(&stored, len - 1).is_err() && read(&stored, len + 1).is_err());
        }
    }

    /// Random plaintexts, pushed in random pieces, round-trip. Damaged stored bytes make the
    /// table or a frame fail, or still give each frame at its plaintext length: readers slice
    /// frames by that length.
    #[test]
    fn fuzz_frames() {
        crate::fuzz::run("fuzz_frames", 60, |rng| {
            let plain = rng.data(3 * FRAME);
            let (mut c, mut stored) = (Compressor::default(), Vec::new());
            let mut rest = &plain[..];
            while !rest.is_empty() {
                let n = rng.len(rest.len());
                c.push(&rest[..n], &mut stored);
                rest = &rest[n..];
            }
            c.finish(&mut stored);
            let damaged = rng.below(4);
            match damaged {
                0 => {}
                1 => {
                    let at = rng.below(stored.len());
                    stored[at] ^= 1 << rng.below(8);
                }
                2 => stored.truncate(rng.below(stored.len())),
                _ => stored = rng.data(stored.len() + 64),
            }
            let read = |at: u64, n: usize| match stored.get(at as usize..(at as usize).saturating_add(n)) {
                Some(b) => Ok(Bytes::copy_from_slice(b)),
                None => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "past the end")),
            };
            let frames = match Frames::load(stored.len() as u64, read) {
                Ok(f) => f,
                Err(e) => return assert!(damaged != 0, "{e}"),
            };
            for (i, want) in plain.chunks(FRAME).enumerate() {
                match frames.frame(i, want.len(), read) {
                    Ok(got) if damaged == 0 => assert!(got == want, "frame {i}"),
                    Ok(got) => assert_eq!(got.len(), want.len(), "frame {i} length"),
                    Err(e) => assert!(damaged != 0, "frame {i}: {e}"),
                }
            }
        });
    }
}
