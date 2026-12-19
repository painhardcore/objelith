//! Lowercase hex. Signatures, ETags and ids go through here on every request.

const DIGITS: &[u8; 16] = b"0123456789abcdef";

/// The value of each ASCII hex digit, and 0xff for any other byte.
const VALUES: [u8; 256] = {
    let mut t = [0xff; 256];
    let mut i = 0;
    while i < 16 {
        t[DIGITS[i] as usize] = i as u8;
        t[DIGITS[i].to_ascii_uppercase() as usize] = i as u8;
        i += 1;
    }
    t
};

pub fn encode(data: impl AsRef<[u8]>) -> String {
    let data = data.as_ref();
    let mut out = vec![0; data.len() * 2];
    encode_to_slice(data, &mut out);
    String::from_utf8(out).expect("hex digits are ASCII")
}

/// Panics unless `out` holds exactly two digits a byte.
pub fn encode_to_slice(data: &[u8], out: &mut [u8]) {
    assert_eq!(out.len(), data.len() * 2);
    for (b, o) in data.iter().zip(out.as_chunks_mut::<2>().0) {
        *o = [DIGITS[(b >> 4) as usize], DIGITS[(b & 15) as usize]];
    }
}

/// Digits of either case; None for anything else.
pub fn decode(s: &str) -> Option<Vec<u8>> {
    let mut out = vec![0; s.len() / 2];
    decode_to_slice(s, &mut out).then_some(out)
}

/// Whether `s` is exactly the digits of `out.len()` bytes; if not, `out` holds garbage.
#[must_use]
pub fn decode_to_slice(s: &str, out: &mut [u8]) -> bool {
    if s.len() != out.len() * 2 {
        return false;
    }
    let mut seen = 0;
    for (&[hi, lo], o) in s.as_bytes().as_chunks::<2>().0.iter().zip(out) {
        let (hi, lo) = (VALUES[hi as usize], VALUES[lo as usize]);
        seen |= hi | lo;
        *o = hi << 4 | lo;
    }
    seen < 16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_byte_roundtrips_and_bad_digits_are_refused() {
        let all: Vec<u8> = (0..=255).collect();
        let s = encode(&all);
        assert_eq!(s, all.iter().map(|b| format!("{b:02x}")).collect::<String>());
        assert_eq!(decode(&s), Some(all.clone()));
        assert_eq!(decode(&s.to_uppercase()), Some(all));
        assert_eq!(decode(""), Some(vec![]));
        for b in (0..=127u8).filter(|b| !b.is_ascii_hexdigit()) {
            assert_eq!(decode(&format!("0{}", b as char)), None);
            assert_eq!(decode(&format!("{}0", b as char)), None);
        }
        assert_eq!(decode("abc"), None);
        assert_eq!(decode("é"), None);
        assert!(!decode_to_slice("abcd", &mut [0; 3]));
    }
}
