//! The one encoding of what objelith stores or sends between nodes: table values, logged ops,
//! Raft entries and messages, queued replication jobs. It is MessagePack with structs as arrays
//! of their fields (rmp-serde's compact form), which is what lets records grow without a new
//! storage format version:
//!
//! - A struct may gain fields at its end, each `#[serde(default)]`: older records, shorter
//!   arrays, decode with the defaults. Fields are never removed, reordered or retyped.
//! - An enum may gain variants anywhere. Variants are encoded by name, so they are never renamed.
//! - Byte strings are `#[serde(with = "serde_bytes")]` or `serde_bytes::ByteBuf`, so they encode
//!   as MessagePack bin, not as arrays of numbers (which take two bytes for each byte over 127).
//!
//! Changes that need more than this bump `FORMAT_VERSION` in `store.rs` and come with code that
//! upgrades older disks; see docs/src/content/docs/reference/storage-format.md.

use serde::{Serialize, de::DeserializeOwned};

pub type Error = rmp_serde::decode::Error;

pub fn encode<T: Serialize + ?Sized>(v: &T) -> Vec<u8> {
    // Writing to a Vec fails only for values MessagePack cannot hold, which none of ours are.
    rmp_serde::to_vec(v).expect("objelith's records encode")
}

pub fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, Error> {
    rmp_serde::from_slice(b)
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use serde_bytes::ByteBuf;

    #[derive(Serialize)]
    struct InnerBefore {
        a: u64,
    }
    #[derive(Serialize)]
    struct RecordBefore {
        name: String,
        inner: InnerBefore,
        list: Vec<InnerBefore>,
    }
    #[derive(Serialize)]
    enum OpBefore {
        Put { record: RecordBefore },
        Delete(u64),
    }

    #[derive(Deserialize, Debug, PartialEq)]
    struct Inner {
        a: u64,
        #[serde(default)]
        b: Option<String>,
    }
    #[derive(Deserialize, Debug, PartialEq)]
    struct Record {
        name: String,
        inner: Inner,
        list: Vec<Inner>,
        #[serde(default)]
        flag: bool,
    }
    #[derive(Deserialize, Debug, PartialEq)]
    enum Op {
        Tag(String),
        Put { record: Record },
        Delete(u64),
    }

    #[test]
    fn records_written_before_a_field_was_added_still_decode() {
        let before = OpBefore::Put { record: RecordBefore { name: "k".into(), inner: InnerBefore { a: 7 }, list: vec![InnerBefore { a: 1 }] } };
        let after: Op = super::decode(&super::encode(&before)).unwrap();
        let inner = |a| Inner { a, b: None };
        assert_eq!(after, Op::Put { record: Record { name: "k".into(), inner: inner(7), list: vec![inner(1)], flag: false } });
        // A variant added before others does not shift them: variants go by name.
        assert_eq!(super::decode::<Op>(&super::encode(&OpBefore::Delete(9))).unwrap(), Op::Delete(9));
    }

    #[test]
    fn byte_strings_take_one_byte_per_byte() {
        #[derive(Serialize)]
        struct Raw(#[serde(with = "serde_bytes")] Vec<u8>, ByteBuf);
        let body = vec![0xffu8; 4096];
        assert!(super::encode(&Raw(body.clone(), ByteBuf::from(body))).len() < 2 * 4096 + 16);
    }
}
