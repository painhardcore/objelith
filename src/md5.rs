//! MD5, for ETags and Content-MD5, by the assembly in AWS-LC, which TLS already links. It covers
//! every byte uploaded, and is the largest single cost of a big PUT.

use std::mem::MaybeUninit;

use aws_lc_sys::{MD5_CTX, MD5_Final, MD5_Init, MD5_Update};

#[derive(Clone)]
pub struct Md5(MD5_CTX);

impl Md5 {
    pub fn new() -> Md5 {
        let mut ctx = MaybeUninit::zeroed();
        // SAFETY: MD5_Init writes the whole context it is given, and cannot fail.
        unsafe {
            MD5_Init(ctx.as_mut_ptr());
            Md5(ctx.assume_init())
        }
    }

    pub fn update(&mut self, data: impl AsRef<[u8]>) {
        let data = data.as_ref();
        // SAFETY: the context is initialized, and `data` is valid for its length.
        unsafe { MD5_Update(&mut self.0, data.as_ptr().cast(), data.len()) };
    }

    pub fn finalize(mut self) -> [u8; 16] {
        let mut out = [0; 16];
        // SAFETY: the context is initialized, and an MD5 is 16 bytes.
        unsafe { MD5_Final(out.as_mut_ptr(), &mut self.0) };
        out
    }

    pub fn digest(data: impl AsRef<[u8]>) -> [u8; 16] {
        let mut h = Md5::new();
        h.update(data);
        h.finalize()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The MD5 of the MD5s of 0 to 299 bytes, which covers every length of padding; from
    /// Python's hashlib.
    #[test]
    fn every_length_of_padding() {
        let data: Vec<u8> = (0..300).map(|i| i as u8).collect();
        let sums: Vec<u8> = (0..300).flat_map(|n| Md5::digest(&data[..n])).collect();
        assert_eq!(crate::hex::encode(Md5::digest(sums)), "25fecb951fbcca8a0793500af76dfab4");
    }

    /// However data is cut, its MD5 is the same, and a clone goes its own way.
    #[test]
    fn fuzz_md5_pieces() {
        crate::fuzz::run("fuzz_md5_pieces", 200, |rng| {
            let data = rng.data(10_000);
            let (mut h, mut rest) = (Md5::new(), &data[..]);
            while !rest.is_empty() {
                let n = rng.len(rest.len());
                h.update(&rest[..n]);
                rest = &rest[n..];
                if rng.chance(8) {
                    h.clone().update("not part of it");
                }
            }
            assert_eq!(h.finalize(), Md5::digest(&data));
        });
    }

    #[test]
    fn rfc_1321_vectors_whole_and_in_pieces() {
        for (msg, want) in [
            ("", "d41d8cd98f00b204e9800998ecf8427e"),
            ("abc", "900150983cd24fb0d6963f7d28e17f72"),
            ("12345678901234567890123456789012345678901234567890123456789012345678901234567890", "57edf4a22be3c955ac49da2e2107b67a"),
        ] {
            assert_eq!(crate::hex::encode(Md5::digest(msg)), want);
            for size in [1, 7, 63, 64] {
                let mut h = Md5::new();
                msg.as_bytes().chunks(size).for_each(|c| h.update(c));
                assert_eq!(crate::hex::encode(h.clone().finalize()), want);
            }
        }
    }
}
