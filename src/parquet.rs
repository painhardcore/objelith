//! Parquet. A writer for inventory reports: one row group, each column a single GZIP data page of
//! PLAIN values, every column optional. A reader for S3 Select: flat schemas, data pages v1 and
//! v2, PLAIN and dictionary encodings, and the codecs S3 Select reads: none, Snappy and GZIP.
//! Page headers and the footer use Thrift's compact protocol.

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

/// Why a file cannot be read: it is not valid Parquet, or uses what this reader does not.
#[derive(Debug, PartialEq)]
pub enum Error {
    Invalid(String),
    Unsupported(String),
}

fn invalid(m: impl Into<String>) -> Error {
    Error::Invalid(m.into())
}

type Res<T> = Result<T, Error>;

/// The most cells (rows times columns) a row group may decode to: the group is held whole.
const MAX_CELLS: usize = 16 << 20;
/// The most a page may hold once decompressed.
const MAX_PAGE: usize = 256 << 20;
const MAX_GROUP: usize = 512 << 20;

/// A row group's columns. Values of a dictionary stay in it until a row is read: a few bytes of
/// a file can repeat a large one millions of times.
pub struct Table {
    columns: Vec<Cells>,
    rows: usize,
}

struct Cells {
    dict: Vec<serde_json::Value>,
    cells: Vec<Cell>,
}

enum Cell {
    Value(serde_json::Value),
    Dict(u32),
}

impl Table {
    pub fn rows<'a>(&'a self) -> impl Iterator<Item = Vec<&'a serde_json::Value>> {
        let cell = |c: &'a Cells, i: usize| match &c.cells[i] {
            Cell::Value(v) => v,
            Cell::Dict(d) => &c.dict[*d as usize],
        };
        (0..self.rows).map(move |i| self.columns.iter().map(|c| cell(c, i)).collect())
    }
}

struct In<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> In<'a> {
    fn take(&mut self, n: usize) -> Res<&'a [u8]> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.b.len()).ok_or_else(|| invalid("truncated"))?;
        let out = &self.b[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn byte(&mut self) -> Res<u8> {
        Ok(self.take(1)?[0])
    }

    fn left(&self) -> usize {
        self.b.len() - self.at
    }

    fn varint(&mut self) -> Res<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok(v);
            }
        }
        Err(invalid("a varint runs over 64 bits"))
    }

    fn zigzag(&mut self) -> Res<i64> {
        let v = self.varint()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn le(&mut self, n: usize) -> Res<u64> {
        Ok(self.take(n)?.iter().rev().fold(0, |v, b| v << 8 | u64::from(*b)))
    }
}

/// A Thrift compact protocol value; a struct keeps its fields by id.
#[derive(Debug)]
enum T {
    Int(i64),
    Bool(bool),
    /// A double or a map: nothing the reader uses.
    Skipped,
    Bin(Vec<u8>),
    List(Vec<T>),
    Struct(std::collections::BTreeMap<i16, T>),
}

impl T {
    fn get(&self, id: i16) -> Option<&T> {
        match self {
            T::Struct(m) => m.get(&id),
            _ => None,
        }
    }

    fn int(&self, id: i16) -> Option<i64> {
        match self.get(id)? {
            T::Int(v) => Some(*v),
            _ => None,
        }
    }

    fn list(&self, id: i16) -> &[T] {
        match self.get(id) {
            Some(T::List(v)) => v,
            _ => &[],
        }
    }

    fn need(&self, id: i16, what: &str) -> Res<i64> {
        self.int(id).ok_or_else(|| invalid(format!("no {what}")))
    }
}

fn thrift(r: &mut In, kind: u8, depth: usize) -> Res<T> {
    // Nesting is bounded so that a crafted footer cannot overflow the stack.
    if depth > 16 {
        return Err(invalid("the metadata nests too deep"));
    }
    let element = |r: &mut In, kind: u8| -> Res<T> { if kind == 1 || kind == 2 { Ok(T::Bool(r.byte()? == 1)) } else { thrift(r, kind, depth + 1) } };
    Ok(match kind {
        1 => T::Bool(true),
        2 => T::Bool(false),
        3 => T::Int(i64::from(r.byte()? as i8)),
        4..=6 => T::Int(r.zigzag()?),
        7 => {
            r.take(8)?;
            T::Skipped
        }
        8 => {
            let n = usize::try_from(r.varint()?).map_err(|_| invalid("a huge string"))?;
            T::Bin(r.take(n)?.to_vec())
        }
        9 | 10 => {
            let h = r.byte()?;
            let n = if h >> 4 == 15 { usize::try_from(r.varint()?).map_err(|_| invalid("a huge list"))? } else { usize::from(h >> 4) };
            // Every element takes a byte at least.
            if n > r.left() {
                return Err(invalid("a list longer than the metadata"));
            }
            T::List((0..n).map(|_| element(r, h & 15)).collect::<Res<_>>()?)
        }
        11 => {
            let n = usize::try_from(r.varint()?).map_err(|_| invalid("a huge map"))?;
            if n > 0 {
                if n > r.left() {
                    return Err(invalid("a map longer than the metadata"));
                }
                let kv = r.byte()?;
                for _ in 0..n {
                    element(r, kv >> 4)?;
                    element(r, kv & 15)?;
                }
            }
            T::Skipped
        }
        12 => {
            let mut fields = std::collections::BTreeMap::new();
            let mut last = 0i16;
            loop {
                let h = r.byte()?;
                if h == 0 {
                    break T::Struct(fields);
                }
                let id = if h >> 4 == 0 { r.zigzag()? as i16 } else { last.wrapping_add(i16::from(h >> 4)) };
                last = id;
                fields.insert(id, thrift(r, h & 15, depth + 1)?);
            }
        }
        k => return Err(invalid(format!("unknown Thrift type {k}"))),
    })
}

/// How a column's values are shown.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shown {
    Number,
    Unsigned,
    Text,
    Decimal(u32),
    Date,
    /// Timestamps, by how many units make a millisecond, or a millisecond makes.
    Millis,
    Micros,
    Nanos,
}

#[derive(Debug)]
pub struct Column {
    pub name: String,
    physical: i64,
    width: usize,
    optional: bool,
    shown: Shown,
}

#[derive(Debug)]
struct Span {
    start: u64,
    len: u64,
    codec: i64,
}

#[derive(Debug)]
struct Group {
    rows: usize,
    chunks: Vec<Span>,
}

/// A file's schema and row groups, from its footer.
#[derive(Debug)]
pub struct File {
    pub columns: Vec<Column>,
    groups: Vec<Group>,
}

/// The length of the footer that ends a file whose last 8 bytes are `tail`.
pub fn footer_len(tail: &[u8]) -> Res<u64> {
    match tail {
        [a, b, c, d, b'P', b'A', b'R', b'1'] => Ok(u64::from(u32::from_le_bytes([*a, *b, *c, *d]))),
        _ => Err(invalid("not a Parquet file")),
    }
}

/// Reads the footer (the file's metadata, without its length and magic) of a file of `size` bytes.
pub fn footer(b: &[u8], size: u64) -> Res<File> {
    let meta = thrift(&mut In { b, at: 0 }, 12, 0)?;
    let schema = meta.list(2);
    let (root, leaves) = schema.split_first().ok_or_else(|| invalid("no schema"))?;
    if root.int(5).is_some_and(|n| n != leaves.len() as i64) || leaves.iter().any(|e| e.int(5).is_some_and(|n| n > 0) || e.int(3) == Some(2)) {
        return Err(Error::Unsupported("nested or repeated Parquet columns".into()));
    }
    let columns = leaves
        .iter()
        .map(|e| {
            let name = match e.get(4) {
                Some(T::Bin(n)) => String::from_utf8_lossy(n).into_owned(),
                _ => return Err(invalid("a column without a name")),
            };
            let physical = e.need(1, "column type")?;
            let width = usize::try_from(e.int(2).unwrap_or(0)).map_err(|_| invalid("a negative width"))?;
            if physical == 7 && width == 0 {
                return Err(invalid("a fixed-length column without a length"));
            }
            let scale = || u32::try_from(e.int(7).unwrap_or(0)).unwrap_or(0);
            let shown = match (e.get(10), e.int(6)) {
                (Some(l), _) if [1, 4, 12].iter().any(|id| l.get(*id).is_some()) => Shown::Text,
                (Some(l), _) if l.get(5).is_some() => Shown::Decimal(u32::try_from(l.get(5).and_then(|d| d.int(1)).unwrap_or(0)).unwrap_or(0)),
                (Some(l), _) if l.get(6).is_some() => Shown::Date,
                (Some(l), _) if l.get(8).is_some() => match l.get(8).and_then(|t| t.get(2)) {
                    Some(u) if u.get(2).is_some() => Shown::Micros,
                    Some(u) if u.get(3).is_some() => Shown::Nanos,
                    _ => Shown::Millis,
                },
                (Some(l), _) if matches!(l.get(10).and_then(|i| i.get(2)), Some(T::Bool(false))) => Shown::Unsigned,
                (_, Some(11..=14)) => Shown::Unsigned,
                (_, Some(0 | 4 | 19)) => Shown::Text,
                (_, Some(5)) => Shown::Decimal(scale()),
                (_, Some(6)) => Shown::Date,
                (_, Some(9)) => Shown::Millis,
                (_, Some(10)) => Shown::Micros,
                _ if physical == 3 => Shown::Nanos,
                _ => Shown::Number,
            };
            Ok(Column { name, physical, width, optional: e.int(3) == Some(1), shown })
        })
        .collect::<Res<Vec<_>>>()?;
    let groups = meta
        .list(4)
        .iter()
        .map(|g| {
            let chunks = g
                .list(1)
                .iter()
                .map(|c| {
                    let m = c.get(3).ok_or_else(|| invalid("a column chunk without metadata"))?;
                    let start = m.int(11).filter(|o| *o > 0).unwrap_or(m.need(9, "data page offset")?);
                    let (start, len) = (u64::try_from(start), u64::try_from(m.need(7, "column chunk size")?));
                    let (Ok(start), Ok(len)) = (start, len) else { return Err(invalid("a negative offset")) };
                    if start.checked_add(len).is_none_or(|end| end > size) {
                        return Err(invalid("a column chunk beyond the file"));
                    }
                    Ok(Span { start, len, codec: m.need(4, "codec")? })
                })
                .collect::<Res<Vec<_>>>()?;
            if chunks.len() != columns.len() {
                return Err(invalid("a row group without a chunk for each column"));
            }
            let rows = usize::try_from(g.need(3, "row count")?).map_err(|_| invalid("a negative row count"))?;
            if rows.saturating_mul(columns.len()) > MAX_CELLS {
                return Err(Error::Unsupported(format!("row groups over {MAX_CELLS} cells")));
            }
            Ok(Group { rows, chunks })
        })
        .collect::<Res<Vec<_>>>()?;
    Ok(File { columns, groups })
}

impl File {
    pub fn groups(&self) -> usize {
        self.groups.len()
    }

    /// The bytes of the file that row group `g` takes.
    pub fn group_range(&self, g: usize) -> (u64, u64) {
        let chunks = &self.groups[g].chunks;
        (chunks.iter().map(|c| c.start).min().unwrap_or(0), chunks.iter().map(|c| c.start + c.len).max().unwrap_or(0))
    }

    /// Row group `g`, from `bytes`, which start at `base` in the file.
    pub fn group(&self, g: usize, bytes: &[u8], base: u64) -> Res<Table> {
        let group = &self.groups[g];
        let (mut columns, mut left) = (Vec::new(), MAX_GROUP);
        for (col, chunk) in self.columns.iter().zip(&group.chunks) {
            let at = usize::try_from(chunk.start - base).map_err(|_| invalid("a chunk out of range"))?;
            let data = bytes.get(at..at + chunk.len as usize).ok_or_else(|| invalid("a chunk out of range"))?;
            columns.push(column(col, chunk.codec, data, group.rows, &mut left)?);
        }
        Ok(Table { columns, rows: group.rows })
    }
}

fn column(col: &Column, codec: i64, data: &[u8], rows: usize, left: &mut usize) -> Res<Cells> {
    let mut r = In { b: data, at: 0 };
    let mut dict: Option<Vec<serde_json::Value>> = None;
    let mut out = Vec::with_capacity(rows.min(1 << 16));
    while out.len() < rows {
        let h = thrift(&mut r, 12, 0)?;
        let plain_len = usize::try_from(h.need(2, "page size")?).map_err(|_| invalid("a negative page size"))?;
        let packed = r.take(usize::try_from(h.need(3, "page size")?).map_err(|_| invalid("a negative page size"))?)?;
        if plain_len > MAX_PAGE {
            return Err(Error::Unsupported(format!("pages over {MAX_PAGE} bytes")));
        }
        *left = left.checked_sub(plain_len).ok_or_else(|| Error::Unsupported(format!("row groups over {MAX_GROUP} bytes once decompressed")))?;
        let count = |header: &T| -> Res<usize> {
            let n = usize::try_from(header.need(1, "value count")?).map_err(|_| invalid("a negative value count"))?;
            if n > rows - out.len() { Err(invalid("more values than rows")) } else { Ok(n) }
        };
        match h.need(1, "page type")? {
            2 if dict.is_some() => return Err(invalid("a second dictionary in a column chunk")),
            2 => {
                let d = h.get(7).ok_or_else(|| invalid("a dictionary page without its header"))?;
                let n = usize::try_from(d.need(1, "dictionary size")?).map_err(|_| invalid("a negative dictionary size"))?;
                dict = Some(plain(col, &decompress(codec, packed, plain_len)?, n)?);
            }
            0 => {
                let d = h.get(5).ok_or_else(|| invalid("a data page without its header"))?;
                let n = count(d)?;
                let page = decompress(codec, packed, plain_len)?;
                let mut p = In { b: &page, at: 0 };
                let present = if col.optional {
                    let len = p.le(4)? as usize;
                    hybrid(p.take(len)?, 1, n)?.into_iter().map(|l| l == 1).collect()
                } else {
                    vec![true; n]
                };
                merge(&mut out, &present, page_values(col, d.need(2, "encoding")?, &page[p.at..], present.iter().filter(|p| **p).count(), dict.as_deref())?);
            }
            3 => {
                let d = h.get(8).ok_or_else(|| invalid("a data page without its header"))?;
                let n = count(d)?;
                let (rep, def) = (d.need(6, "level size")?, d.need(5, "level size")?);
                let (Ok(rep), Ok(def)) = (usize::try_from(rep), usize::try_from(def)) else { return Err(invalid("a negative level size")) };
                let levels = rep.checked_add(def).and_then(|end| packed.get(..end)).ok_or_else(|| invalid("levels beyond the page"))?;
                let present = if col.optional { hybrid(&levels[rep..], 1, n)?.into_iter().map(|l| l == 1).collect() } else { vec![true; n] };
                let rest = &packed[levels.len()..];
                let compressed = !matches!(d.get(7), Some(T::Bool(false)));
                let page = if compressed { decompress(codec, rest, plain_len.saturating_sub(rep + def))? } else { rest.to_vec() };
                merge(&mut out, &present, page_values(col, d.need(4, "encoding")?, &page, present.iter().filter(|p| **p).count(), dict.as_deref())?);
            }
            _ => {} // index pages
        }
    }
    Ok(Cells { dict: dict.unwrap_or_default(), cells: out })
}

fn merge(out: &mut Vec<Cell>, present: &[bool], values: Vec<Cell>) {
    let mut values = values.into_iter();
    out.extend(present.iter().map(|p| p.then(|| values.next()).flatten().unwrap_or(Cell::Value(serde_json::Value::Null))));
}

fn page_values(col: &Column, encoding: i64, page: &[u8], n: usize, dict: Option<&[serde_json::Value]>) -> Res<Vec<Cell>> {
    let cells = |v: Vec<serde_json::Value>| v.into_iter().map(Cell::Value).collect();
    if n == 0 {
        return Ok(Vec::new());
    }
    match encoding {
        0 => plain(col, page, n).map(cells),
        2 | 8 => {
            let dict = dict.ok_or_else(|| invalid("dictionary indexes without a dictionary"))?;
            let (width, rest) = page.split_first().ok_or_else(|| invalid("an empty page"))?;
            hybrid(rest, *width, n)?.into_iter().map(|i| if (i as usize) < dict.len() { Ok(Cell::Dict(i)) } else { Err(invalid("an index past the dictionary")) }).collect()
        }
        3 if col.physical == BOOLEAN => {
            let mut p = In { b: page, at: 0 };
            let len = p.le(4)? as usize;
            Ok(hybrid(p.take(len)?, 1, n)?.into_iter().map(|b| Cell::Value(serde_json::Value::Bool(b == 1))).collect())
        }
        e => Err(Error::Unsupported(format!("Parquet encoding {e}"))),
    }
}

/// `n` values of the RLE/bit-packing hybrid encoding, each `width` bits.
fn hybrid(b: &[u8], width: u8, n: usize) -> Res<Vec<u32>> {
    if width > 32 {
        return Err(invalid("a bit width over 32"));
    }
    let width = usize::from(width);
    let mut r = In { b, at: 0 };
    let mut out = Vec::with_capacity(n.min(1 << 16));
    while out.len() < n {
        let h = r.varint()?;
        let run = usize::try_from(h >> 1).map_err(|_| invalid("a huge run"))?;
        if run == 0 {
            return Err(invalid("an empty run"));
        }
        if h & 1 == 0 {
            let v = r.le(width.div_ceil(8))? as u32;
            out.extend(std::iter::repeat_n(v, run.min(n - out.len())));
        } else {
            // Groups of 8 values; the last may stop where the data does.
            let bytes = r.take(run.saturating_mul(width).min(r.left()))?;
            let mut bit = 0;
            while out.len() < n && bit < run.saturating_mul(8 * width) {
                let mut v = 0u64;
                for i in 0..width {
                    let byte = *bytes.get((bit + i) / 8).ok_or_else(|| invalid("bit-packed values beyond the data"))?;
                    v |= u64::from(byte >> ((bit + i) % 8) & 1) << i;
                }
                out.push(v as u32);
                bit += width;
            }
            if width == 0 {
                out.extend(std::iter::repeat_n(0, run.saturating_mul(8).min(n - out.len())));
            }
        }
    }
    Ok(out)
}

fn plain(col: &Column, page: &[u8], n: usize) -> Res<Vec<serde_json::Value>> {
    use serde_json::Value as V;
    let mut r = In { b: page, at: 0 };
    let size = match col.physical {
        1 | 4 => 4,
        2 | 5 => 8,
        3 => 12,
        7 => col.width,
        _ => 0,
    };
    if size > 0 && n.checked_mul(size).is_none_or(|need| need > page.len()) {
        return Err(invalid("fewer values than the page says"));
    }
    let mut out = Vec::with_capacity(n.min(1 << 16));
    for i in 0..n {
        out.push(match col.physical {
            0 => V::Bool(page.get(i / 8).ok_or_else(|| invalid("fewer values than the page says"))? >> (i % 8) & 1 == 1),
            1 | 2 if col.shown == Shown::Unsigned => r.le(size)?.into(),
            1 => int(col.shown, r.le(4)? as u32 as i32 as i64),
            2 => int(col.shown, r.le(8)? as i64),
            3 => {
                let (nanos, day) = (r.le(8)? as i64, r.le(4)? as i64);
                crate::s3::iso8601((day - 2_440_588) * 86_400_000 + nanos / 1_000_000).into()
            }
            4 => serde_json::Number::from_f64(f64::from(f32::from_bits(r.le(4)? as u32))).map_or(V::Null, V::Number),
            5 => serde_json::Number::from_f64(f64::from_bits(r.le(8)?)).map_or(V::Null, V::Number),
            6 => {
                let len = r.le(4)? as usize;
                bytes(col.shown, r.take(len)?)
            }
            7 => bytes(col.shown, r.take(col.width)?),
            t => return Err(invalid(format!("unknown column type {t}"))),
        });
    }
    Ok(out)
}

fn int(shown: Shown, v: i64) -> serde_json::Value {
    match shown {
        Shown::Decimal(s) => decimal(i128::from(v), s),
        Shown::Date => crate::s3::iso8601(v.saturating_mul(86_400_000))[..10].into(),
        Shown::Millis => crate::s3::iso8601(v).into(),
        Shown::Micros => crate::s3::iso8601(v.div_euclid(1000)).into(),
        Shown::Nanos => crate::s3::iso8601(v.div_euclid(1_000_000)).into(),
        Shown::Number | Shown::Unsigned | Shown::Text => v.into(),
    }
}

fn decimal(v: i128, scale: u32) -> serde_json::Value {
    serde_json::Number::from_f64(v as f64 / 10f64.powi(scale.min(38) as i32)).map_or(serde_json::Value::Null, serde_json::Value::Number)
}

fn bytes(shown: Shown, b: &[u8]) -> serde_json::Value {
    match shown {
        Shown::Decimal(s) if !b.is_empty() && b.len() <= 16 => {
            // Big-endian two's complement.
            let v = b.iter().fold(if b[0] & 0x80 != 0 { -1i128 } else { 0 }, |v, x| v << 8 | i128::from(*x));
            decimal(v, s)
        }
        _ => match std::str::from_utf8(b) {
            Ok(s) => s.into(),
            Err(_) => base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b).into(),
        },
    }
}

fn decompress(codec: i64, b: &[u8], len: usize) -> Res<Vec<u8>> {
    // A version 2 page of only nulls may hold no bytes, compressed or not.
    let out = match codec {
        _ if b.is_empty() => Vec::new(),
        0 => b.to_vec(),
        1 => snappy(b, len)?,
        2 => {
            let mut out = Vec::with_capacity(len);
            std::io::Read::read_to_end(&mut std::io::Read::take(flate2::read::MultiGzDecoder::new(b), len as u64 + 1), &mut out).map_err(|e| invalid(format!("GZIP: {e}")))?;
            out
        }
        c => return Err(Error::Unsupported(format!("Parquet compression codec {c}; S3 Select reads uncompressed, Snappy and GZIP columns"))),
    };
    if out.len() != len {
        return Err(invalid("a page decompresses to another size than its header says"));
    }
    Ok(out)
}

/// Snappy's raw format: the length, then literals and copies of earlier output.
fn snappy(b: &[u8], limit: usize) -> Res<Vec<u8>> {
    let mut r = In { b, at: 0 };
    let n = usize::try_from(r.varint()?).map_err(|_| invalid("a huge Snappy block"))?;
    if n > limit {
        return Err(invalid("a Snappy block larger than its page"));
    }
    let mut out = Vec::with_capacity(n);
    while r.left() > 0 {
        let tag = r.byte()?;
        let (len, offset) = match tag & 3 {
            0 => {
                let len = match usize::from(tag >> 2) {
                    l @ 60..=63 => r.le(l - 59)? as usize,
                    l => l,
                } + 1;
                out.extend_from_slice(r.take(len)?);
                if out.len() > n {
                    return Err(invalid("Snappy output past its length"));
                }
                continue;
            }
            1 => (usize::from(tag >> 2 & 7) + 4, usize::from(tag >> 5) << 8 | usize::from(r.byte()?)),
            2 => (usize::from(tag >> 2) + 1, r.le(2)? as usize),
            _ => (usize::from(tag >> 2) + 1, r.le(4)? as usize),
        };
        if offset == 0 || offset > out.len() || out.len() + len > n {
            return Err(invalid("a bad Snappy copy"));
        }
        for _ in 0..len {
            out.push(out[out.len() - offset]);
        }
    }
    if out.len() != n {
        return Err(invalid("Snappy output short of its length"));
    }
    Ok(out)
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

    fn read(file: &[u8]) -> Res<(Vec<String>, Vec<Vec<serde_json::Value>>)> {
        let len = footer_len(&file[file.len() - 8..])?;
        let f = footer(&file[file.len() - 8 - len as usize..file.len() - 8], file.len() as u64)?;
        let mut rows = Vec::new();
        for g in 0..f.groups() {
            rows.extend(f.group(g, file, 0)?.rows().map(|r| r.into_iter().cloned().collect::<Vec<_>>()));
        }
        Ok((f.columns.iter().map(|c| c.name.clone()).collect(), rows))
    }

    #[test]
    fn reads_what_pyarrow_writes() {
        // pyarrow 26: Snappy with dictionaries in row groups of 64, GZIP with v2 data pages, and
        // uncompressed PLAIN.
        for name in ["snappy", "gzip-v2", "plain"] {
            let file = std::fs::read(format!("{}/fuzz/seeds/parquet/{name}.parquet", env!("CARGO_MANIFEST_DIR"))).unwrap();
            let (names, rows) = read(&file).unwrap();
            assert_eq!(names, ["id", "name", "city", "score", "small", "ok", "day", "at", "price"], "{name}");
            assert_eq!(rows.len(), 200, "{name}");
            let row = |v: serde_json::Value| v.as_array().unwrap().clone();
            assert_eq!(rows[1], row(serde_json::json!([1, "name 1", "Rome", 0.25, 1, false, "2024-01-02", "2024-01-01T00:00:01.000Z", 0.01])), "{name}");
            assert_eq!(rows[0][1], serde_json::Value::Null, "{name}");
            assert_eq!(rows[199], row(serde_json::json!([199, "name 199", "Rome", 49.75, 99, false, "2024-01-20", "2024-01-01T00:03:19.000Z", 1.99])), "{name}");
        }
    }

    #[test]
    fn unsigned_columns_stay_positive() {
        let file = std::fs::read(concat!(env!("CARGO_MANIFEST_DIR"), "/fuzz/seeds/parquet/unsigned.parquet")).unwrap();
        let (names, rows) = read(&file).unwrap();
        assert_eq!(names[..3], ["u8", "u32", "u64"]);
        assert_eq!(rows[2][..3], [serde_json::json!(255), serde_json::json!(4_000_000_000u32), serde_json::json!(u64::MAX)]);
    }

    #[test]
    fn a_page_of_only_nulls_may_be_empty() {
        for codec in 0..=2 {
            assert_eq!(decompress(codec, &[], 0), Ok(Vec::new()));
            assert!(decompress(codec, &[], 1).is_err());
        }
    }

    #[test]
    fn reads_what_it_writes() {
        let columns = [("t".to_owned(), Kind::Text), ("b".to_owned(), Kind::Bool), ("i".to_owned(), Kind::Int), ("m".to_owned(), Kind::Millis)];
        let rows = vec![vec![Value::Text("é".into()), Value::Bool(true), Value::Int(-5), Value::Millis(0)], vec![Value::Null, Value::Null, Value::Int(7), Value::Null]];
        let (names, got) = read(&write(&columns, &rows)).unwrap();
        assert_eq!(names, ["t", "b", "i", "m"]);
        let row = |v: serde_json::Value| v.as_array().unwrap().clone();
        assert_eq!(got, [row(serde_json::json!(["é", true, -5, "1970-01-01T00:00:00.000Z"])), row(serde_json::json!([null, null, 7, null]))]);
    }

    #[test]
    fn snappy_literals_and_copies() {
        // "abc", then a copy of 9 bytes from 3 back, which overlaps what it writes.
        let block = [12, 2 << 2, b'a', b'b', b'c', (9 - 4) << 2 | 1, 3];
        assert_eq!(snappy(&block, 12).unwrap(), b"abcabcabcabc");
        assert!(snappy(&block, 11).is_err(), "longer than its page");
        assert!(snappy(&[12, 2 << 2, b'a', b'b', b'c', (9 - 4) << 2 | 1, 4], 12).is_err(), "a copy from before the start");
        assert!(snappy(&[13, 2 << 2, b'a', b'b', b'c', (9 - 4) << 2 | 1, 3], 13).is_err(), "short of its length");
    }

    #[test]
    fn hybrid_runs_and_bit_packing() {
        // A run of five 3s, then one group of 8 values 0..8, 3 bits each.
        let mut b = vec![5 << 1, 3, 1 << 1 | 1];
        b.extend([0b10001000, 0b11000110, 0b11111010]);
        assert_eq!(hybrid(&b, 3, 13).unwrap(), [3, 3, 3, 3, 3, 0, 1, 2, 3, 4, 5, 6, 7]);
        assert!(hybrid(&[0], 1, 1).is_err(), "an empty run never ends");
        // A bit-packed run of 2^62 groups (found by fuzzing: its bit count overflowed).
        assert!(hybrid(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f, 0], 32, 4).is_err());
    }
}

