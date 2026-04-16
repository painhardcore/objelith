//! LZ4 compression of blobs: a frame per `FRAME` bytes of plaintext, so a ranged read
//! decompresses only the frames it covers. A compressed blob holds its frames, then a table of
//! their stored lengths (u32 LE each, top bit set for a frame kept as is because it did not
//! shrink), then the number of frames (u32 LE).

use std::io;

use bytes::Bytes;

use crate::erasure::BLOCK;

pub const FRAME: usize = BLOCK;
const RAW: u32 = 1 << 31;

pub fn wanted(content_type: Option<&str>, key: &str) -> bool {
    const TYPES: &[&str] = &["application/json", "application/x-ndjson", "application/xml", "application/javascript", "application/yaml", "application/x-yaml", "application/sql", "application/csv"];
    const EXTENSIONS: &[&str] = &["txt", "log", "csv", "tsv", "json", "ndjson", "jsonl", "xml", "html", "htm", "md", "yaml", "yml", "sql", "js", "css", "svg"];
    let ct = content_type.unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    let ext = key.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).filter(|e| !e.contains('/'));
    ct.starts_with("text/") || ct.ends_with("+json") || ct.ends_with("+xml") || TYPES.contains(&ct.as_str()) || ext.is_some_and(|e| EXTENSIONS.contains(&e.as_str()))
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
        let count = u32::from_le_bytes(read(stored.checked_sub(4).ok_or_else(corrupt)?, 4)?[..].try_into().expect("4 bytes")) as u64;
        let at = stored.checked_sub(4 + 4 * count).ok_or_else(corrupt)?;
        let table = if count == 0 { Bytes::new() } else { read(at, 4 * count as usize)? };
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

    /// Frame `i`'s plaintext, from its stored bytes read through `read(at, n)`; `plain` is its
    /// plaintext length.
    pub fn frame(&self, i: usize, plain: usize, read: impl FnOnce(u64, usize) -> io::Result<Bytes>) -> io::Result<Bytes> {
        let &(at, len) = self.0.get(i).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, format!("compressed blob has no frame {i}")))?;
        let stored = read(at, (len & !RAW) as usize)?;
        if len & RAW != 0 {
            return Ok(stored);
        }
        let plain = lz4_flex::block::decompress(&stored, plain).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("frame {i}: {e}")))?;
        Ok(plain.into())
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
        assert!(wanted(Some("text/plain; charset=utf-8"), "a") && wanted(None, "logs/x.JSON") && !wanted(Some("image/png"), "a.png") && !wanted(None, "dir.json/x"));
    }
}
