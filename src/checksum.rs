//! Additional checksums (`x-amz-checksum-*`) that clients send with uploads and can ask for on
//! reads. CRC32C also guards each blob file at rest.

use aws_lc_rs::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use crc_fast::CrcAlgorithm;
use hyper::header::HeaderName;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Algo {
    Crc32,
    Crc32c,
    Crc64Nvme,
    Sha1,
    Sha256,
}

impl Algo {
    pub const ALL: [Algo; 5] = [Algo::Crc32, Algo::Crc32c, Algo::Crc64Nvme, Algo::Sha1, Algo::Sha256];

    /// From the names S3 uses in headers and XML (`CRC32`, `crc64nvme`, ...).
    pub fn parse(name: &str) -> Option<Algo> {
        Algo::ALL.into_iter().find(|a| a.name().eq_ignore_ascii_case(name))
    }

    pub fn name(self) -> &'static str {
        match self {
            Algo::Crc32 => "CRC32",
            Algo::Crc32c => "CRC32C",
            Algo::Crc64Nvme => "CRC64NVME",
            Algo::Sha1 => "SHA1",
            Algo::Sha256 => "SHA256",
        }
    }

    pub fn header(self) -> &'static str {
        match self {
            Algo::Crc32 => "x-amz-checksum-crc32",
            Algo::Crc32c => "x-amz-checksum-crc32c",
            Algo::Crc64Nvme => "x-amz-checksum-crc64nvme",
            Algo::Sha1 => "x-amz-checksum-sha1",
            Algo::Sha256 => "x-amz-checksum-sha256",
        }
    }

    pub fn header_name(self) -> &'static HeaderName {
        static CRC32: HeaderName = HeaderName::from_static("x-amz-checksum-crc32");
        static CRC32C: HeaderName = HeaderName::from_static("x-amz-checksum-crc32c");
        static CRC64NVME: HeaderName = HeaderName::from_static("x-amz-checksum-crc64nvme");
        static SHA1: HeaderName = HeaderName::from_static("x-amz-checksum-sha1");
        static SHA256: HeaderName = HeaderName::from_static("x-amz-checksum-sha256");
        match self {
            Algo::Crc32 => &CRC32,
            Algo::Crc32c => &CRC32C,
            Algo::Crc64Nvme => &CRC64NVME,
            Algo::Sha1 => &SHA1,
            Algo::Sha256 => &SHA256,
        }
    }

    pub fn xml_tag(self) -> String {
        format!("Checksum{}", self.name())
    }

    fn crc(self) -> Option<(CrcAlgorithm, usize)> {
        match self {
            Algo::Crc32 => Some((CrcAlgorithm::Crc32IsoHdlc, 4)),
            Algo::Crc32c => Some((CrcAlgorithm::Crc32Iscsi, 4)),
            Algo::Crc64Nvme => Some((CrcAlgorithm::Crc64Nvme, 8)),
            Algo::Sha1 | Algo::Sha256 => None,
        }
    }

    pub fn hasher(self) -> Hasher {
        match self.crc() {
            Some((crc, width)) => Hasher::Crc(crc_fast::Digest::new(crc), width),
            None if self == Algo::Sha1 => Hasher::Sha1(Context::new(&SHA1_FOR_LEGACY_USE_ONLY)),
            None => Hasher::Sha256(Sha256::new()),
        }
    }

    /// Whether multipart uploads can have a checksum of the whole object (CRCs combine).
    pub fn combines(self) -> bool {
        self.crc().is_some()
    }
}

pub enum Hasher {
    Crc(crc_fast::Digest, usize),
    Sha1(Context),
    Sha256(Sha256),
}

impl Hasher {
    pub fn update(&mut self, data: &[u8]) {
        match self {
            Hasher::Crc(d, _) => d.update(data),
            Hasher::Sha1(h) => h.update(data),
            Hasher::Sha256(h) => h.update(data),
        }
    }

    /// The raw checksum; CRCs big-endian, as S3 encodes them.
    pub fn finalize(self) -> Vec<u8> {
        match self {
            Hasher::Crc(d, width) => d.finalize().to_be_bytes()[8 - width..].to_vec(),
            Hasher::Sha1(h) => h.finish().as_ref().to_vec(),
            Hasher::Sha256(h) => h.finalize().to_vec(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Checksum {
    pub algo: Algo,
    #[serde(with = "serde_bytes")]
    pub value: Vec<u8>,
    /// For a multipart object's COMPOSITE checksum (a checksum of the part checksums): the part count.
    pub parts: Option<u32>,
}

impl Checksum {
    pub fn encoded(&self) -> String {
        match self.parts {
            Some(n) => format!("{}-{n}", B64.encode(&self.value)),
            None => B64.encode(&self.value),
        }
    }

    pub fn kind(&self) -> &'static str {
        if self.parts.is_some() { "COMPOSITE" } else { "FULL_OBJECT" }
    }

    pub fn of_parts(algo: Algo, full_object: bool, parts: &[(Vec<u8>, u64)]) -> Checksum {
        match algo.crc().filter(|_| full_object) {
            Some((crc, width)) => {
                let raw = |v: &[u8]| v.iter().fold(0u64, |n, b| n << 8 | u64::from(*b));
                let combined = parts.iter().skip(1).fold(raw(&parts[0].0), |acc, (v, len)| crc_fast::checksum_combine(crc, acc, raw(v), *len));
                Checksum { algo, value: combined.to_be_bytes()[8 - width..].to_vec(), parts: None }
            }
            None => {
                let mut h = algo.hasher();
                parts.iter().for_each(|(v, _)| h.update(v));
                Checksum { algo, value: h.finalize(), parts: Some(parts.len() as u32) }
            }
        }
    }
}

pub struct Crc32c(crc_fast::Digest);

impl Crc32c {
    pub fn new() -> Self {
        Crc32c(crc_fast::Digest::new(CrcAlgorithm::Crc32Iscsi))
    }
    pub fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }
    pub fn value(&self) -> u32 {
        self.0.finalize() as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(algo: Algo, data: &[u8]) -> Vec<u8> {
        let mut h = algo.hasher();
        h.update(data);
        h.finalize()
    }

    #[test]
    fn s3_test_vectors() {
        // Values from the Ceph s3-tests suite.
        let a = vec![b'A'; 1024];
        assert_eq!(B64.encode(of(Algo::Sha256, &a)), "arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0=");
        assert_eq!(B64.encode(of(Algo::Sha1, b"abc")), "qZk+NkcGgWq6PiVxeFDCbJzQ2J0=");
        let parts: Vec<Vec<u8>> = b"ABC".iter().map(|c| vec![*c; 5 << 20]).collect();
        let crcs: Vec<(Vec<u8>, u64)> = parts.iter().map(|p| (of(Algo::Crc32, p), p.len() as u64)).collect();
        assert_eq!(crcs.iter().map(|(v, _)| B64.encode(v)).collect::<Vec<_>>(), ["JRTCyQ==", "QoZTGg==", "YAgjqw=="]);
        assert_eq!(Checksum::of_parts(Algo::Crc32, true, &crcs).encoded(), "WgDhBQ==");
        assert_eq!(Checksum::of_parts(Algo::Crc32, true, &crcs).value, of(Algo::Crc32, &parts.concat()));
        let composite = Checksum::of_parts(Algo::Sha256, false, &[(of(Algo::Sha256, &a), 1024)]);
        assert_eq!(composite.encoded(), "Ok6Cs5b96ux6+MWQkJO7UBT5sKPBeXBLwvj/hK89smg=-1");
    }
}
