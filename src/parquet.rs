//! A Parquet writer for inventory reports: one row group, each column a single GZIP data page of
//! PLAIN values, every column optional. Page headers and the footer use Thrift's compact protocol.

use std::io::Write;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Text,
    Bool,
    Int,
    /// Unix milliseconds, read as a timestamp.
    Millis,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Text(String),
    Bool(bool),
    Int(i64),
    Millis(i64),
    Null,
}

/// The most rows a file is built from: `write` holds the whole file in memory.
pub const MAX_ROWS_IN_MEMORY: usize = 100_000;

const BOOLEAN: i64 = 0;
const INT64: i64 = 2;
const BYTE_ARRAY: i64 = 6;
const OPTIONAL: i64 = 1;
const UTF8: i64 = 0;
const TIMESTAMP_MILLIS: i64 = 9;
const PLAIN: i64 = 0;
const RLE: i64 = 3;
const GZIP: i64 = 2;
const DATA_PAGE: i64 = 0;

const I32: u8 = 5;
const I64: u8 = 6;
const BINARY: u8 = 8;
const LIST: u8 = 9;
const STRUCT: u8 = 12;

impl Kind {
    fn physical(self) -> i64 {
        match self {
            Kind::Text => BYTE_ARRAY,
            Kind::Bool => BOOLEAN,
            Kind::Int | Kind::Millis => INT64,
        }
    }

    fn converted(self) -> Option<i64> {
        match self {
            Kind::Text => Some(UTF8),
            Kind::Millis => Some(TIMESTAMP_MILLIS),
            Kind::Bool | Kind::Int => None,
        }
    }
}

struct Thrift {
    out: Vec<u8>,
    last_field_ids: Vec<i16>,
}

impl Thrift {
    fn new() -> Thrift {
        Thrift { out: Vec::new(), last_field_ids: vec![0] }
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.out.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.out.push(v as u8);
    }

    fn zigzag(&mut self, v: i64) {
        self.varint(((v << 1) ^ (v >> 63)) as u64);
    }

    fn field(&mut self, id: i16, kind: u8) {
        let last = self.last_field_ids.last_mut().expect("a struct is open");
        let delta = id - *last;
        *last = id;
        if (1..=15).contains(&delta) {
            self.out.push((delta as u8) << 4 | kind);
        } else {
            self.out.push(kind);
            self.zigzag(id.into());
        }
    }

    fn i32(&mut self, id: i16, v: i64) {
        self.field(id, I32);
        self.zigzag(v);
    }

    fn i64(&mut self, id: i16, v: i64) {
        self.field(id, I64);
        self.zigzag(v);
    }

    fn binary(&mut self, id: i16, b: &[u8]) {
        self.field(id, BINARY);
        self.varint(b.len() as u64);
        self.out.extend_from_slice(b);
    }

    fn list(&mut self, id: i16, kind: u8, n: usize) {
        self.field(id, LIST);
        if n < 15 {
            self.out.push((n as u8) << 4 | kind);
        } else {
            self.out.push(0xf0 | kind);
            self.varint(n as u64);
        }
    }

    fn begin_field(&mut self, id: i16) {
        self.field(id, STRUCT);
        self.begin_element();
    }

    fn begin_element(&mut self) {
        self.last_field_ids.push(0);
    }

    fn end(&mut self) {
        self.out.push(0);
        self.last_field_ids.pop();
    }
}

fn rle_definition_levels(present: impl Iterator<Item = bool>) -> Vec<u8> {
    let mut runs = Vec::new();
    let mut run: Option<(bool, u64)> = None;
    for p in present {
        match &mut run {
            Some((v, n)) if *v == p => *n += 1,
            _ => runs.extend(run.replace((p, 1))),
        }
    }
    runs.extend(run);
    let mut t = Thrift::new();
    for (v, n) in runs {
        t.varint(n << 1);
        t.out.push(v as u8);
    }
    [(t.out.len() as u32).to_le_bytes().to_vec(), t.out].concat()
}

fn values(rows: &[Vec<Value>], col: usize, kind: Kind) -> Vec<u8> {
    let mut out = Vec::new();
    let mut bits = 0usize;
    for row in rows {
        match (&row[col], kind) {
            (Value::Null, _) => {}
            (Value::Text(s), Kind::Text) => {
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            (Value::Bool(b), Kind::Bool) => {
                if bits.is_multiple_of(8) {
                    out.push(0);
                }
                *out.last_mut().expect("pushed above") |= (*b as u8) << (bits % 8);
                bits += 1;
            }
            (Value::Int(v), Kind::Int) | (Value::Millis(v), Kind::Millis) => out.extend_from_slice(&v.to_le_bytes()),
            (v, k) => unreachable!("a {v:?} in a {k:?} column"),
        }
    }
    out
}

/// A column's page: where it starts in the file, its size as written, and its size before GZIP.
struct Chunk {
    start: usize,
    packed: usize,
    plain: usize,
}

fn gzip(b: &[u8]) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b).and_then(|()| gz.finish()).expect("writes to memory succeed")
}

pub fn write(columns: &[(String, Kind)], rows: &[Vec<Value>]) -> Vec<u8> {
    let mut out = b"PAR1".to_vec();
    let mut chunks: Vec<Chunk> = Vec::new();
    for (i, (_, kind)) in columns.iter().enumerate() {
        let page = [rle_definition_levels(rows.iter().map(|r| r[i] != Value::Null)), values(rows, i, *kind)].concat();
        let packed = gzip(&page);
        let mut h = Thrift::new();
        h.i32(1, DATA_PAGE);
        h.i32(2, page.len() as i64);
        h.i32(3, packed.len() as i64);
        h.begin_field(5);
        h.i32(1, rows.len() as i64);
        h.i32(2, PLAIN);
        h.i32(3, RLE);
        h.i32(4, RLE);
        h.end();
        h.end();
        let start = out.len();
        out.extend_from_slice(&h.out);
        out.extend_from_slice(&packed);
        chunks.push(Chunk { start, packed: out.len() - start, plain: h.out.len() + page.len() });
    }
    let mut f = Thrift::new();
    f.i32(1, 1);
    f.list(2, STRUCT, columns.len() + 1);
    f.begin_element();
    f.binary(4, b"schema");
    f.i32(5, columns.len() as i64);
    f.end();
    for (name, kind) in columns {
        f.begin_element();
        f.i32(1, kind.physical());
        f.i32(3, OPTIONAL);
        f.binary(4, name.as_bytes());
        if let Some(c) = kind.converted() {
            f.i32(6, c);
        }
        f.end();
    }
    f.i64(3, rows.len() as i64);
    f.list(4, STRUCT, 1);
    f.begin_element();
    f.list(1, STRUCT, columns.len());
    for ((name, kind), Chunk { start, packed, plain }) in columns.iter().zip(&chunks) {
        f.begin_element();
        f.i64(2, *start as i64);
        f.begin_field(3);
        f.i32(1, kind.physical());
        f.list(2, I32, 2);
        f.zigzag(PLAIN);
        f.zigzag(RLE);
        f.list(3, BINARY, 1);
        f.varint(name.len() as u64);
        f.out.extend_from_slice(name.as_bytes());
        f.i32(4, GZIP);
        f.i64(5, rows.len() as i64);
        f.i64(6, *plain as i64);
        f.i64(7, *packed as i64);
        f.i64(9, *start as i64);
        f.end();
        f.end();
    }
    f.i64(2, chunks.iter().map(|c| c.plain as i64).sum());
    f.i64(3, rows.len() as i64);
    f.end();
    f.binary(6, concat!("objelith ", env!("CARGO_PKG_VERSION")).as_bytes());
    f.out.push(0);
    out.extend_from_slice(&f.out);
    out.extend_from_slice(&(f.out.len() as u32).to_le_bytes());
    out.extend_from_slice(b"PAR1");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_run_length_encode() {
        assert_eq!(rle_definition_levels([true, true, true, false, true].into_iter()), [6, 0, 0, 0, 6, 1, 2, 0, 2, 1]);
    }

    #[test]
    fn thrift_fields_take_a_delta_or_a_full_id() {
        let mut t = Thrift::new();
        t.i32(1, 1);
        t.i64(3, -1);
        t.binary(20, b"x");
        assert_eq!(t.out, [0x15, 2, 0x26, 1, 0x08, 40, 1, b'x']);
    }
}
