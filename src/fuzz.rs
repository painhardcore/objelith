//! Seeded random cases for the fuzz tests of the storage code. `cargo test` runs a few cases
//! from a fixed seed; `scripts/fuzz.sh` runs many from a fresh one. A failing case names its
//! seed: `OBJELITH_FUZZ_SEED=<seed> OBJELITH_FUZZ_CASES=1` replays it.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use crate::erasure::BLOCK;

/// splitmix64: small and good enough to pick inputs.
pub struct Rng(u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number in `0..n`; `n` > 0.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }

    pub fn bytes(&mut self, n: usize) -> Vec<u8> {
        // Runs of one byte too, which compress, among random ones, which do not.
        let run = self.chance(3);
        let fill = self.next() as u8;
        (0..n).map(|_| if run { fill } else { self.next() as u8 }).collect()
    }

    /// Bytes of a length [`Rng::len`] picks.
    pub fn data(&mut self, max: usize) -> Vec<u8> {
        let n = self.len(max);
        self.bytes(n)
    }

    /// `seed` changed a few times: bytes flipped, cut, repeated, or added, random or from
    /// `words`.
    pub fn mutate(&mut self, seed: &[u8], words: &[&[u8]]) -> Vec<u8> {
        let mut out = seed.to_vec();
        for _ in 0..self.below(4) + 1 {
            let at = self.below(out.len() + 1);
            match self.below(6) {
                0 if at < out.len() => out[at] ^= 1 << self.below(8),
                1 => out.truncate(at),
                2 => {
                    let end = (at + self.below(16)).min(out.len());
                    out.drain(at..end);
                }
                3 => {
                    let end = (at + self.below(32)).min(out.len());
                    let piece = out[at..end].to_vec();
                    out.splice(at..at, piece);
                }
                4 => {
                    let n = self.below(8);
                    let bytes = self.bytes(n);
                    out.splice(at..at, bytes);
                }
                _ => {
                    let word = words[self.below(words.len())];
                    out.splice(at..at, word.iter().copied());
                }
            }
        }
        out
    }

    /// A length up to `max`, often at or next to the sizes the storage code aligns to: 4 KiB
    /// pages, erasure blocks, and their multiples.
    pub fn len(&mut self, max: usize) -> usize {
        let n = match self.below(4) {
            0 => self.below(64),
            1 => (self.below(4) + 1) * [4096, BLOCK][self.below(2)] + self.below(3) - 1,
            _ => self.below(max + 1),
        };
        n.min(max)
    }
}

/// Runs `case` on `default_cases` seeded inputs, or as many as `OBJELITH_FUZZ_CASES` says.
pub fn run(name: &str, default_cases: u64, mut case: impl FnMut(&mut Rng)) {
    let env = |k: &str| std::env::var(k).ok().and_then(|v| v.parse::<u64>().ok());
    let seed = env("OBJELITH_FUZZ_SEED").unwrap_or(0x0b1e_1174);
    for i in 0..env("OBJELITH_FUZZ_CASES").unwrap_or(default_cases) {
        let s = seed.wrapping_add(i);
        if let Err(e) = catch_unwind(AssertUnwindSafe(|| case(&mut Rng(s)))) {
            eprintln!("{name}: case failed; replay with OBJELITH_FUZZ_SEED={s} OBJELITH_FUZZ_CASES=1");
            resume_unwind(e);
        }
    }
}
