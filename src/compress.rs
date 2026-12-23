//! LZ4 compression of blobs: a frame per `FRAME` bytes of plaintext, so a ranged read
//! decompresses only the frames it covers. A compressed blob holds its frames, then a table of
//! their stored lengths (u32 LE each, top bit set for a frame kept as is because it did not
//! shrink), then the number of frames (u32 LE).
//!
//! Uses a custom, 100% safe-Rust LZ4 block encoder/decoder with pooled 1 MiB scratch/output
//! buffers (`Bytes::from_owner`) to eliminate `mmap`/`munmap` and 1 MiB zero-fill churn on
//! compressed reads and writes while staying 100% wire-compatible with standard LZ4 blocks.

use std::{cell::RefCell, io, sync::Mutex};

use bytes::Bytes;

use crate::erasure::BLOCK;

pub const FRAME: usize = BLOCK;
const RAW: u32 = 1 << 31;

static LZ4_OUT_POOL: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());
static LZ4_SCRATCH_POOL: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());
const MAX_LZ4_BUFS: usize = 32;

struct Lz4Buf(Vec<u8>);

impl Lz4Buf {
    fn take(cap: usize) -> Vec<u8> {
        let mut pool = LZ4_OUT_POOL.lock().expect("lz4 out pool");
        if let Some(pos) = pool.iter().rposition(|v| v.capacity() >= cap) {
            let mut v = pool.swap_remove(pos);
            v.clear();
            return v;
        }
        drop(pool);
        Vec::with_capacity(cap)
    }
}

impl AsRef<[u8]> for Lz4Buf {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Lz4Buf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if (4096..=FRAME + 4096).contains(&v.capacity()) {
            let mut pool = LZ4_OUT_POOL.lock().expect("lz4 out pool");
            if pool.len() < MAX_LZ4_BUFS {
                pool.push(v);
            }
        }
    }
}

#[derive(Default)]
struct ScratchBuf(Vec<u8>);

impl ScratchBuf {
    fn take(cap: usize) -> Self {
        let mut pool = LZ4_SCRATCH_POOL.lock().expect("lz4 scratch pool");
        if let Some(pos) = pool.iter().rposition(|v| v.capacity() >= cap) {
            let mut v = pool.swap_remove(pos);
            v.clear();
            return ScratchBuf(v);
        }
        drop(pool);
        ScratchBuf(Vec::with_capacity(cap))
    }
}

impl Drop for ScratchBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.0);
        if (4096..=FRAME + (64 << 10)).contains(&v.capacity()) {
            let mut pool = LZ4_SCRATCH_POOL.lock().expect("lz4 scratch pool");
            if pool.len() < MAX_LZ4_BUFS {
                pool.push(v);
            }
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

const HASH_LOG: usize = 12;
const HASH_SIZE: usize = 1 << HASH_LOG;
const MIN_MATCH: usize = 4;
const LAST_LITERALS: usize = 5;
const MF_LIMIT: usize = 12;
const MAX_DISTANCE: usize = 65_535;

thread_local! {
    static LZ4_HASH: RefCell<[u32; HASH_SIZE]> = const { RefCell::new([0; HASH_SIZE]) };
}

#[inline(always)]
fn read_u32_le(src: &[u8], i: usize) -> u32 {
    u32::from_le_bytes([src[i], src[i + 1], src[i + 2], src[i + 3]])
}

#[inline(always)]
fn hash4(val: u32) -> usize {
    (val.wrapping_mul(2_654_435_761) >> (32 - HASH_LOG)) as usize
}

#[inline(always)]
fn push_ext_len(dst: &mut Vec<u8>, mut extra: usize) {
    while extra >= 255 {
        dst.push(255);
        extra -= 255;
    }
    dst.push(extra as u8);
}

#[inline(always)]
fn count_match(src: &[u8], a: usize, b: usize, limit: usize) -> usize {
    let max_len = limit - b;
    let (ca, ra) = src[a..a + max_len].as_chunks::<8>();
    let (cb, rb) = src[b..limit].as_chunks::<8>();
    for (i, (wa, wb)) in ca.iter().zip(cb.iter()).enumerate() {
        let diff = u64::from_le_bytes(*wa) ^ u64::from_le_bytes(*wb);
        if diff != 0 {
            return i * 8 + (diff.trailing_zeros() as usize >> 3);
        }
    }
    let matched = ca.len() * 8;
    for (i, (&xa, &xb)) in ra.iter().zip(rb.iter()).enumerate() {
        if xa != xb {
            return matched + i;
        }
    }
    max_len
}

/// Compresses `src` into `dst` in standard LZ4 block format. Returns `true` only if the
/// compressed block is strictly smaller than `src`, aborting early once output cannot shrink.
fn lz4_compress_into(src: &[u8], dst: &mut Vec<u8>) -> bool {
    dst.clear();
    let len = src.len();
    if len < MF_LIMIT + 1 {
        return false;
    }
    let mflimit = len - MF_LIMIT;
    let match_limit = len - LAST_LITERALS;
    // Budget: compressed output must stay strictly smaller than `len`.
    let budget = len - 1;

    LZ4_HASH.with_borrow_mut(|table| {
        table.fill(0);
        let mut ip = 0usize;
        let mut anchor = 0usize;

        table[hash4(read_u32_le(src, 0))] = 0;
        ip += 1;

        'outer: while ip < mflimit {
            let mut forward_ip = ip;
            let mut step = 1usize;
            let mut search_match_nb = 1usize << 6;
            let mut candidate;
            let mut seq;

            loop {
                ip = forward_ip;
                forward_ip = ip + step;
                step = search_match_nb >> 6;
                search_match_nb += 1;
                if forward_ip > mflimit {
                    break 'outer;
                }
                seq = read_u32_le(src, ip);
                let h = hash4(seq);
                candidate = table[h] as usize;
                table[h] = ip as u32;
                if ip > candidate && ip - candidate <= MAX_DISTANCE && read_u32_le(src, candidate) == seq {
                    break;
                }
            }

            // Catch up backwards while bytes still match.
            while ip > anchor && candidate > 0 && src[ip - 1] == src[candidate - 1] {
                ip -= 1;
                candidate -= 1;
            }

            // Emit literals + match loop.
            loop {
                let lit_len = ip - anchor;
                let offset = ip - candidate;
                let match_len = MIN_MATCH + count_match(src, candidate + MIN_MATCH, ip + MIN_MATCH, match_limit);
                let ml_code = match_len - MIN_MATCH;

                // Worst-case bytes needed for this sequence.
                let seq_bytes = 1 + lit_len + (lit_len / 255) + 1 + 2 + (ml_code / 255) + 1;
                if dst.len() + seq_bytes > budget {
                    return false;
                }

                let token_lit = lit_len.min(15) as u8;
                let token_ml = ml_code.min(15) as u8;
                dst.push((token_lit << 4) | token_ml);
                if lit_len >= 15 {
                    push_ext_len(dst, lit_len - 15);
                }
                dst.extend_from_slice(&src[anchor..ip]);
                dst.extend_from_slice(&(offset as u16).to_le_bytes());
                if ml_code >= 15 {
                    push_ext_len(dst, ml_code - 15);
                }

                ip += match_len;
                anchor = ip;
                if ip >= mflimit {
                    break 'outer;
                }
                // Populate hash table at ip - 2 and check immediate next match at ip.
                table[hash4(read_u32_le(src, ip - 2))] = (ip - 2) as u32;
                let next_seq = read_u32_le(src, ip);
                let h = hash4(next_seq);
                candidate = table[h] as usize;
                table[h] = ip as u32;
                if ip > candidate && ip - candidate <= MAX_DISTANCE && read_u32_le(src, candidate) == next_seq {
                    continue;
                }
                ip += 1;
                break;
            }
        }

        // Emit trailing literals.
        let last_lit = len - anchor;
        let tail_bytes = 1 + last_lit + if last_lit >= 15 { (last_lit - 15) / 255 + 1 } else { 0 };
        if dst.len() + tail_bytes > budget {
            return false;
        }
        if last_lit >= 15 {
            dst.push(0xf0);
            push_ext_len(dst, last_lit - 15);
        } else {
            dst.push((last_lit as u8) << 4);
        }
        dst.extend_from_slice(&src[anchor..len]);
        dst.len() < len
    })
}

/// Decompresses a standard LZ4 block into `dst` (which must be empty and have capacity >= `max_out`),
/// without pre-zeroing `dst`.
fn lz4_decompress_into(src: &[u8], dst: &mut Vec<u8>, max_out: usize) -> Result<(), &'static str> {
    dst.clear();
    let mut ip = 0usize;
    let end = src.len();
    while ip < end {
        let token = src[ip];
        ip += 1;

        // 1. Literal length.
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if ip >= end {
                    return Err("truncated literal length");
                }
                let s = src[ip];
                ip += 1;
                lit_len = lit_len.checked_add(s as usize).ok_or("literal length overflow")?;
                if s != 255 {
                    break;
                }
            }
        }
        let lit_end = ip.checked_add(lit_len).ok_or("literal end overflow")?;
        if lit_end > end {
            return Err("truncated literals");
        }
        if dst.len().checked_add(lit_len).is_none_or(|n| n > max_out) {
            return Err("output exceeds expected size");
        }
        dst.extend_from_slice(&src[ip..lit_end]);
        ip = lit_end;
        if ip == end {
            break;
        }

        // 2. Match offset (2 bytes LE).
        if ip + 2 > end {
            return Err("truncated match offset");
        }
        let offset = u16::from_le_bytes([src[ip], src[ip + 1]]) as usize;
        ip += 2;
        if offset == 0 || offset > dst.len() {
            return Err("invalid match offset");
        }

        // 3. Match length.
        let mut match_len = (token & 0x0f) as usize + MIN_MATCH;
        if (token & 0x0f) == 15 {
            loop {
                if ip >= end {
                    return Err("truncated match length");
                }
                let s = src[ip];
                ip += 1;
                match_len = match_len.checked_add(s as usize).ok_or("match length overflow")?;
                if s != 255 {
                    break;
                }
            }
        }
        if dst.len().checked_add(match_len).is_none_or(|n| n > max_out) {
            return Err("match exceeds expected size");
        }

        let start = dst.len() - offset;
        if offset >= match_len {
            dst.extend_from_within(start..start + match_len);
        } else if offset == 1 {
            let b = dst[start];
            dst.resize(dst.len() + match_len, b);
        } else {
            // Doubling copy turns overlapping matches into fast memcpy chunks.
            let mut rem = match_len;
            let mut avail = offset;
            while rem > 0 {
                let take = rem.min(avail);
                dst.extend_from_within(start..start + take);
                rem -= take;
                avail += take;
            }
        }
    }
    Ok(())
}

#[derive(Default)]
pub struct Compressor {
    frame: ScratchBuf,
    table: Vec<u32>,
    scratch: ScratchBuf,
}

impl Compressor {
    /// Appends to `out` the frames `data` completes.
    pub fn push(&mut self, mut data: &[u8], out: &mut Vec<u8>) {
        while !data.is_empty() {
            if self.frame.0.is_empty() && data.len() >= FRAME {
                self.emit_slice(&data[..FRAME], out);
                data = &data[FRAME..];
                continue;
            }
            if self.frame.0.is_empty() && self.frame.0.capacity() < FRAME && data.len() >= FRAME / 2 {
                self.frame = ScratchBuf::take(FRAME);
            }
            let take = (FRAME - self.frame.0.len()).min(data.len());
            self.frame.0.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.frame.0.len() == FRAME {
                let frame = std::mem::take(&mut self.frame.0);
                self.emit_slice(&frame, out);
                self.frame.0 = frame;
                self.frame.0.clear();
            }
        }
    }

    pub fn finish(mut self, out: &mut Vec<u8>) {
        if !self.frame.0.is_empty() {
            let frame = std::mem::take(&mut self.frame.0);
            self.emit_slice(&frame, out);
            self.frame.0 = frame;
        }
        for len in &self.table {
            out.extend_from_slice(&len.to_le_bytes());
        }
        out.extend_from_slice(&(self.table.len() as u32).to_le_bytes());
    }

    fn emit_slice(&mut self, input: &[u8], out: &mut Vec<u8>) {
        if self.scratch.0.capacity() < input.len() {
            self.scratch = ScratchBuf::take(input.len());
        }
        if lz4_compress_into(input, &mut self.scratch.0) {
            self.table.push(self.scratch.0.len() as u32);
            out.extend_from_slice(&self.scratch.0);
        } else {
            self.table.push(input.len() as u32 | RAW);
            out.extend_from_slice(input);
        }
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
        let bad = |e: String| io::Error::new(io::ErrorKind::InvalidData, format!("frame {i}: {e}"));
        let frame = if len & RAW != 0 {
            stored
        } else {
            let mut out = Lz4Buf::take(plain);
            lz4_decompress_into(&stored, &mut out, plain).map_err(|e| bad(e.to_owned()))?;
            Bytes::from_owner(Lz4Buf(out))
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
        assert!(wanted(Some("text/plain; charset=utf-8"), "a") && wanted(None, "logs/x.JSON") && !wanted(Some("image/png"), "a.png") && !wanted(None, "dir.json/x"));
    }

    #[test]
    fn wire_compatible_with_lz4_flex() {
        let samples: Vec<Vec<u8>> = vec![
            b"{\"id\":1,\"name\":\"objelith\",\"tags\":[\"fast\",\"rust\"]}\n".repeat(4000),
            vec![b'A'; 128_000],
            (0..65_536).map(|i| ((i / 3) % 19) as u8).collect(),
            b"short text repeated short text repeated short text repeated".to_vec(),
        ];
        for s in samples {
            // Our encoder -> lz4_flex decoder
            let mut enc = Vec::new();
            assert!(lz4_compress_into(&s, &mut enc));
            let dec_flex = lz4_flex::block::decompress(&enc, s.len()).unwrap();
            assert_eq!(dec_flex, s);

            // lz4_flex encoder -> our decoder
            let enc_flex = lz4_flex::block::compress(&s);
            let mut dec_ours = Vec::with_capacity(s.len());
            lz4_decompress_into(&enc_flex, &mut dec_ours, s.len()).unwrap();
            assert_eq!(dec_ours, s);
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
