//! An ORC writer for inventory reports: one stripe, uncompressed, each column DIRECT-encoded with
//! run-length encoding version 1, nulls in a PRESENT stream. Metadata is protobuf.

use crate::parquet::{Kind, Value};

/// Protobuf fields.
#[derive(Default)]
struct Pb(Vec<u8>);

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

impl Pb {
    fn uint(mut self, field: u64, v: u64) -> Pb {
        varint(&mut self.0, field << 3);
        varint(&mut self.0, v);
        self
    }

    fn bytes(mut self, field: u64, b: &[u8]) -> Pb {
        varint(&mut self.0, field << 3 | 2);
        varint(&mut self.0, b.len() as u64);
        self.0.extend_from_slice(b);
        self
    }

    fn msg(self, field: u64, m: Pb) -> Pb {
        self.bytes(field, &m.0)
    }

    fn packed(self, field: u64, values: impl IntoIterator<Item = u64>) -> Pb {
        let mut b = Vec::new();
        for v in values {
            varint(&mut b, v);
        }
        self.bytes(field, &b)
    }
}

/// Byte run-length encoding: runs of 3 to 130 equal bytes, or up to 128 literal bytes.
fn byte_rle(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let run = b[i..].iter().take(130).take_while(|x| **x == b[i]).count();
        if run >= 3 {
            out.extend([(run - 3) as u8, b[i]]);
            i += run;
            continue;
        }
        let start = i;
        while i < b.len() && i - start < 128 && !(i + 2 < b.len() && b[i] == b[i + 1] && b[i] == b[i + 2]) {
            i += 1;
        }
        out.push((-((i - start) as i16)) as u8);
        out.extend_from_slice(&b[start..i]);
    }
    out
}

/// Booleans, 8 to a byte from the high bit, then byte run-length encoded.
fn bool_rle(bits: impl Iterator<Item = bool>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (i, bit) in bits.enumerate() {
        if i % 8 == 0 {
            bytes.push(0);
        }
        if bit {
            *bytes.last_mut().expect("pushed above") |= 0x80 >> (i % 8);
        }
    }
    byte_rle(&bytes)
}

/// Integer run-length encoding version 1, as literal groups of up to 128 varints.
fn int_rle(values: &[u64]) -> Vec<u8> {
    let mut out = Vec::new();
    for group in values.chunks(128) {
        out.push((-(group.len() as i16)) as u8);
        for v in group {
            varint(&mut out, *v);
        }
    }
    out
}

/// ORC timestamps count seconds from 2015-01-01 UTC.
const ORC_EPOCH_SECS: i64 = 1_420_070_400;

/// Nanoseconds with their trailing decimal zeros cut: the count cut, less one, in the low 3 bits.
fn nanos(n: u64) -> u64 {
    if n == 0 || !n.is_multiple_of(100) {
        return n << 3;
    }
    let (mut n, mut zeros) = (n / 100, 1);
    while n % 10 == 0 && zeros < 7 {
        n /= 10;
        zeros += 1;
    }
    n << 3 | zeros
}

pub fn write(columns: &[(String, Kind)], rows: &[Vec<Value>]) -> Vec<u8> {
    const PRESENT: u64 = 0;
    const DATA: u64 = 1;
    const LENGTH: u64 = 2;
    const SECONDARY: u64 = 5;
    let mut data = Vec::new();
    let mut streams = Pb::default();
    // Readers want every stream a column's encoding has, even an empty one.
    let mut add = |kind: u64, column: usize, bytes: Vec<u8>| {
        streams = std::mem::take(&mut streams).msg(1, Pb::default().uint(1, kind).uint(2, column as u64).uint(3, bytes.len() as u64));
        data.extend(bytes);
    };
    let mut stats = vec![Pb::default().uint(1, rows.len() as u64)];
    for (i, (_, kind)) in columns.iter().enumerate() {
        let col = i + 1;
        let values: Vec<&Value> = rows.iter().map(|r| &r[i]).filter(|v| **v != Value::Null).collect();
        if values.len() < rows.len() {
            add(PRESENT, col, bool_rle(rows.iter().map(|r| r[i] != Value::Null)));
        }
        match kind {
            Kind::Bool => add(DATA, col, bool_rle(values.iter().map(|v| matches!(v, Value::Bool(true))))),
            Kind::Int => add(DATA, col, int_rle(&values.iter().map(|v| zigzag(if let Value::Int(n) = v { *n } else { 0 })).collect::<Vec<_>>())),
            Kind::Text => {
                let texts: Vec<&str> = values.iter().map(|v| if let Value::Text(s) = v { s.as_str() } else { "" }).collect();
                add(DATA, col, texts.concat().into_bytes());
                add(LENGTH, col, int_rle(&texts.iter().map(|t| t.len() as u64).collect::<Vec<_>>()));
            }
            Kind::Millis => {
                let ms: Vec<i64> = values.iter().map(|v| if let Value::Millis(m) = v { *m } else { 0 }).collect();
                add(DATA, col, int_rle(&ms.iter().map(|m| zigzag(m.div_euclid(1000) - ORC_EPOCH_SECS)).collect::<Vec<_>>()));
                add(SECONDARY, col, int_rle(&ms.iter().map(|m| nanos(m.rem_euclid(1000) as u64 * 1_000_000)).collect::<Vec<_>>()));
            }
        }
        stats.push(Pb::default().uint(1, values.len() as u64).uint(10, u64::from(values.len() < rows.len())));
    }
    // Every column, the root struct included, is DIRECT; timestamps are in UTC.
    let mut stripe_footer = streams;
    for _ in 0..=columns.len() {
        stripe_footer = stripe_footer.msg(2, Pb::default().uint(1, 0));
    }
    let stripe_footer = stripe_footer.bytes(3, b"UTC");

    let mut out = b"ORC".to_vec();
    let data_len = data.len() as u64;
    out.extend(data);
    out.extend_from_slice(&stripe_footer.0);
    let stripe = Pb::default().uint(1, 3).uint(2, 0).uint(3, data_len).uint(4, stripe_footer.0.len() as u64).uint(5, rows.len() as u64);
    let mut footer = Pb::default().uint(1, 3).uint(2, out.len() as u64).msg(3, stripe);
    let mut root = Pb::default().uint(1, 12).packed(2, 1..=columns.len() as u64);
    for (name, _) in columns {
        root = root.bytes(3, name.as_bytes());
    }
    footer = footer.msg(4, root);
    for (_, kind) in columns {
        let orc_kind = match kind {
            Kind::Bool => 0,
            Kind::Int => 4,
            Kind::Text => 7,
            Kind::Millis => 9,
        };
        footer = footer.msg(4, Pb::default().uint(1, orc_kind));
    }
    footer = footer.uint(6, rows.len() as u64);
    for s in stats {
        footer = footer.msg(7, s);
    }
    let footer = footer.uint(8, 0);
    let postscript = Pb::default().uint(1, footer.0.len() as u64).uint(2, 0).packed(4, [0, 12]).uint(5, 0).bytes(8000, b"ORC");
    out.extend_from_slice(&footer.0);
    out.extend_from_slice(&postscript.0);
    out.push(postscript.0.len() as u8);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_runs_and_literals() {
        assert_eq!(byte_rle(&[7, 7, 7, 7]), [1, 7]);
        assert_eq!(byte_rle(&[1, 2, 3, 3, 3]), [0xfe, 1, 2, 0, 3]);
        let long = vec![9; 300];
        assert_eq!(byte_rle(&long), [127, 9, 127, 9, 37, 9]);
        let literals: Vec<u8> = (0..200).map(|i| i as u8).collect();
        let enc = byte_rle(&literals);
        assert_eq!((enc[0], enc[129]), (0x80, (-72i16) as u8));
    }

    #[test]
    fn booleans_fill_bytes_from_the_high_bit() {
        assert_eq!(bool_rle([true, false, true].into_iter()), [0xff, 0b1010_0000]);
    }

    #[test]
    fn nanos_drop_trailing_zeros() {
        assert_eq!(nanos(0), 0);
        assert_eq!(nanos(1), 8);
        assert_eq!(nanos(1000), 1 << 3 | 2);
        assert_eq!(nanos(5_000_000), 5 << 3 | 5);
    }
}
