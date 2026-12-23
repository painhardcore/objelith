//! Server-side encryption (SSE-S3, SSE-KMS, SSE-C).
//!
//! Every encrypted object gets its own random data key. Its body is sealed with AES-256-GCM in
//! CHUNK-sized pieces, so a ranged read decrypts only the chunks it covers. The nonce of a chunk
//! is the low 64 bits of its blob id and the chunk index; blob ids are random and never reused,
//! and inline bodies (blob 0) are the only body under their key. The data key is stored wrapped
//! by a key-encryption key: the client's own key for SSE-C; for SSE-S3 and each SSE-KMS key id,
//! a Vault Transit key, or a key derived from the server secret (`OBJELITH_KMS_SECRET`).

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::{HeaderMap, header::HeaderName};
use crate::md5::Md5;
use serde::{Deserialize, Serialize};

use crate::s3::S3Error;

/// Plaintext bytes per sealed chunk.
pub const CHUNK: usize = 256 << 10;
const TAG: usize = 16;
pub const CUSTOMER: &str = "x-amz-server-side-encryption-customer-";
pub const COPY_SOURCE_CUSTOMER: &str = "x-amz-copy-source-server-side-encryption-customer-";

pub fn stored_len(plain: u64) -> u64 {
    plain + TAG as u64 * plain.div_ceil(CHUNK as u64)
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Mode {
    S3,
    Kms(String),
    Customer,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Sse {
    pub mode: Mode,
    /// A nonce followed by the data key sealed with the key-encryption key.
    #[serde(with = "serde_bytes")]
    wrapped: Vec<u8>,
}

pub enum Request {
    S3,
    Kms(String),
    Customer { key: [u8; 32], md5: String },
}

impl Request {
    pub fn from_mode(mode: &Mode) -> Option<Request> {
        match mode {
            Mode::S3 => Some(Request::S3),
            Mode::Kms(id) => Some(Request::Kms(id.clone())),
            Mode::Customer => None,
        }
    }

    fn mode(&self) -> Mode {
        match self {
            Request::S3 => Mode::S3,
            Request::Kms(id) => Mode::Kms(id.clone()),
            Request::Customer { .. } => Mode::Customer,
        }
    }
}

/// Response headers describing an object's encryption. SSE-C echoes the key MD5 of the request.
pub fn headers(mode: &Mode, req: Option<&Request>) -> Vec<(&'static str, String)> {
    match (mode, req) {
        (Mode::S3, _) => vec![("x-amz-server-side-encryption", "AES256".into())],
        (Mode::Kms(id), _) => vec![("x-amz-server-side-encryption", "aws:kms".into()), ("x-amz-server-side-encryption-aws-kms-key-id", id.clone())],
        (Mode::Customer, Some(Request::Customer { md5, .. })) => vec![("x-amz-server-side-encryption-customer-algorithm", "AES256".into()), ("x-amz-server-side-encryption-customer-key-md5", md5.clone())],
        (Mode::Customer, _) => vec![("x-amz-server-side-encryption-customer-algorithm", "AES256".into())],
    }
}

const H_SSE: HeaderName = HeaderName::from_static("x-amz-server-side-encryption");
const H_SSE_KMS_ID: HeaderName = HeaderName::from_static("x-amz-server-side-encryption-aws-kms-key-id");
const H_SSE_C_ALGO: HeaderName = HeaderName::from_static("x-amz-server-side-encryption-customer-algorithm");
const H_SSE_C_KEY: HeaderName = HeaderName::from_static("x-amz-server-side-encryption-customer-key");
const H_SSE_C_MD5: HeaderName = HeaderName::from_static("x-amz-server-side-encryption-customer-key-md5");
const H_COPY_SSE_C_ALGO: HeaderName = HeaderName::from_static("x-amz-copy-source-server-side-encryption-customer-algorithm");
const H_COPY_SSE_C_KEY: HeaderName = HeaderName::from_static("x-amz-copy-source-server-side-encryption-customer-key");
const H_COPY_SSE_C_MD5: HeaderName = HeaderName::from_static("x-amz-copy-source-server-side-encryption-customer-key-md5");

fn header<'a>(h: &'a HeaderMap, name: &HeaderName) -> Option<&'a str> {
    h.get(name).map(|v| v.to_str().unwrap_or(""))
}

/// The encryption a write (PUT, copy destination, multipart creation) asks for. Part uploads
/// and completions follow their upload and only supply SSE-C keys (`customer`).
pub fn for_write(h: &HeaderMap) -> Result<Option<Request>, S3Error> {
    let customer = customer(h, CUSTOMER)?;
    let kms_id = header(h, &H_SSE_KMS_ID);
    let invalid = S3Error::invalid_argument;
    match (header(h, &H_SSE), kms_id) {
        (Some(_), _) if customer.is_some() => Err(invalid("Server side encryption and customer-provided keys cannot be combined")),
        (Some("AES256"), None) => Ok(Some(Request::S3)),
        // No default KMS key; a key id is required, as on Ceph RGW.
        (Some("aws:kms"), Some(id)) if !id.is_empty() => Ok(Some(Request::Kms(id.to_owned()))),
        (Some("aws:kms"), _) => Err(invalid("Server side encryption with aws:kms needs a key id")),
        (Some(_), Some(_)) | (None, Some(_)) => Err(invalid("A KMS key id needs x-amz-server-side-encryption: aws:kms")),
        (Some(_), None) => Err(invalid("The encryption method specified is not supported")),
        (None, None) => Ok(customer),
    }
}

pub fn supplied(h: &HeaderMap) -> Result<Option<Request>, S3Error> {
    if h.contains_key(&H_SSE) || h.contains_key(&H_SSE_KMS_ID) {
        return Err(S3Error::invalid_argument("Server side encryption headers are only allowed when an object or upload is created"));
    }
    customer(h, CUSTOMER)
}

pub fn customer(h: &HeaderMap, prefix: &str) -> Result<Option<Request>, S3Error> {
    let (algo, key, md5) = if prefix == CUSTOMER {
        (header(h, &H_SSE_C_ALGO), header(h, &H_SSE_C_KEY), header(h, &H_SSE_C_MD5))
    } else if prefix == COPY_SOURCE_CUSTOMER {
        (header(h, &H_COPY_SSE_C_ALGO), header(h, &H_COPY_SSE_C_KEY), header(h, &H_COPY_SSE_C_MD5))
    } else {
        let get = |name: &str| h.get(format!("{prefix}{name}")).map(|v| v.to_str().unwrap_or(""));
        (get("algorithm"), get("key"), get("key-md5"))
    };
    if (algo, key, md5) == (None, None, None) {
        return Ok(None);
    }
    let invalid = S3Error::invalid_argument;
    if algo != Some("AES256") {
        return Err(invalid("The encryption algorithm must be AES256 for customer-provided keys"));
    }
    let key: [u8; 32] = key.and_then(|k| B64.decode(k).ok()).and_then(|k| k.try_into().ok()).ok_or_else(|| invalid("The secret key was invalid for the specified algorithm"))?;
    let actual = B64.encode(Md5::digest(key));
    if md5 != Some(actual.as_str()) {
        return Err(invalid("The calculated MD5 hash of the key did not match the hash that was provided"));
    }
    Ok(Some(Request::Customer { key, md5: actual }))
}

/// The server secret that SSE-S3 and SSE-KMS keys are derived from.
/// Data keys are wrapped by HashiCorp Vault if `OBJELITH_KMS_VAULT_ENDPOINT` is set (see
/// [`crate::kms`]), else with keys derived from `OBJELITH_KMS_SECRET`. With both, keys wrapped
/// either way unwrap, and a rotation batch job moves the others to Vault.
pub struct Keys {
    secret: Option<[u8; 32]>,
    /// Precomputed KEK for SSE-S3 when backed by `OBJELITH_KMS_SECRET`, avoiding HMAC + AES key
    /// schedule setup on every encrypted request.
    s3_kek: Option<LessSafeKey>,
    vault: Option<crate::kms::Vault>,
}

/// Starts a data key Vault wrapped: `transit:<key name>:<Vault's ciphertext>`.
const TRANSIT: &[u8] = b"transit:";

fn transit(wrapped: &[u8]) -> Option<(&str, &[u8])> {
    let rest = wrapped.strip_prefix(TRANSIT)?;
    let colon = rest.iter().position(|b| *b == b':')?;
    Some((std::str::from_utf8(&rest[..colon]).ok()?, &rest[colon + 1..]))
}

impl Keys {
    pub fn from_env() -> Result<Keys, String> {
        let secret: Option<[u8; 32]> = match std::env::var("OBJELITH_KMS_SECRET") {
            Err(_) => None,
            Ok(s) => Some(B64.decode(s.trim()).ok().and_then(|k| k.try_into().ok()).ok_or("OBJELITH_KMS_SECRET must be 32 bytes in base64")?),
        };
        let s3_kek = secret.as_ref().map(|s| aes256(&crate::auth::hmac(s, b"sse-s3")));
        Ok(Keys { secret, s3_kek, vault: crate::kms::Vault::from_env()? })
    }

    #[cfg(test)]
    pub fn new(secret: Option<[u8; 32]>) -> Keys {
        let s3_kek = secret.as_ref().map(|s| aes256(&crate::auth::hmac(s, b"sse-s3")));
        Keys { secret, s3_kek, vault: None }
    }

    pub fn configured(&self) -> bool {
        self.secret.is_some() || self.vault.is_some()
    }

    pub fn vault(&self) -> Option<&crate::kms::Vault> {
        self.vault.as_ref()
    }

    /// Wraps a new SSE-S3 data key and unwraps it again, as every encrypted write and read does.
    pub async fn self_test(&self) -> Result<(), S3Error> {
        let (sse, _) = self.create(&Request::S3).await?;
        self.open(Some(&sse), None).await.map(drop)
    }

    pub fn require_kms(&self) -> Result<(), S3Error> {
        match self.configured() {
            true => Ok(()),
            false => Err(S3Error::new(hyper::StatusCode::NOT_IMPLEMENTED, "NotImplemented", "Server side encryption specified but KMS is not configured")),
        }
    }

    fn with_local_kek<T>(&self, req: &Request, f: impl FnOnce(&LessSafeKey) -> T) -> Result<T, S3Error> {
        match req {
            Request::S3 => {
                let kek = self.s3_kek.as_ref().ok_or_else(|| S3Error::internal("the data key was wrapped with OBJELITH_KMS_SECRET, which is not set"))?;
                Ok(f(kek))
            }
            Request::Customer { key, .. } => Ok(f(&aes256(key))),
            Request::Kms(id) => {
                let secret = self.secret.ok_or_else(|| S3Error::internal("the data key was wrapped with OBJELITH_KMS_SECRET, which is not set"))?;
                let kek = aes256(&crate::auth::hmac(&secret, format!("sse-kms:{id}").as_bytes()));
                Ok(f(&kek))
            }
        }
    }

    pub async fn create(&self, req: &Request) -> Result<(Sse, DataKey), S3Error> {
        let key = random::<32>();
        Ok((self.wrap(&key, req).await?, DataKey::new(&key)))
    }

    async fn wrap(&self, key: &[u8], req: &Request) -> Result<Sse, S3Error> {
        let vault_key = match (req, &self.vault) {
            (Request::S3, Some(v)) => Some((v, v.sse_s3_key.as_str())),
            (Request::Kms(id), Some(v)) => Some((v, id.as_str())),
            _ => None,
        };
        let wrapped = match vault_key {
            Some((v, name)) => [TRANSIT, name.as_bytes(), b":", &v.wrap(name, key).await?].concat(),
            None => {
                if !matches!(req, Request::Customer { .. }) {
                    self.require_kms()?;
                }
                let nonce = random::<12>();
                let mut sealed = Vec::with_capacity(12 + key.len() + TAG);
                sealed.extend_from_slice(&nonce);
                sealed.extend_from_slice(key);
                let tag = self
                    .with_local_kek(req, |kek| kek.seal_in_place_separate_tag(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut sealed[12..]))?
                    .map_err(|_| S3Error::internal("cannot wrap a data key"))?;
                sealed.extend_from_slice(tag.as_ref());
                sealed
            }
        };
        Ok(Sse { mode: req.mode(), wrapped })
    }

    /// The SSE-S3 or SSE-KMS data keys of `from`, each wrapped as `to` asks instead, with a
    /// result for each. With Vault, each Vault key involved takes one call rather than one per
    /// data key, and a data key kept with the same Vault key is wrapped again with that key's
    /// newest version inside Vault.
    pub async fn rewrap_many(&self, from: &[Sse], to: &Request) -> Vec<Result<Sse, S3Error>> {
        let mut out: Vec<Option<Result<Sse, S3Error>>> = (0..from.len()).map(|_| None).collect();
        let target = match (to, &self.vault) {
            (Request::S3, Some(v)) => Some(v.sse_s3_key.as_str()),
            (Request::Kms(id), Some(_)) => Some(id.as_str()),
            _ => None,
        };
        let (mut same, mut by_key, mut plain) = (BTreeMap::<&str, Vec<usize>>::new(), BTreeMap::<&str, Vec<usize>>::new(), Vec::new());
        for (i, sse) in from.iter().enumerate() {
            match (&sse.mode, transit(&sse.wrapped)) {
                (Mode::Customer, _) => out[i] = Some(Err(S3Error::invalid_request("SSE-C keys are the client's to change"))),
                (_, Some((name, _))) if target == Some(name) => same.entry(name).or_default().push(i),
                (_, Some((name, _))) => by_key.entry(name).or_default().push(i),
                (mode, None) => match self.unwrap(sse, &Request::from_mode(mode).expect("not SSE-C")).await {
                    Ok(key) => plain.push((i, key)),
                    Err(e) => out[i] = Some(Err(e)),
                },
            }
        }
        let ciphertexts = |idx: &[usize]| idx.iter().map(|&i| transit(&from[i].wrapped).expect("grouped by it").1).collect::<Vec<_>>();
        let as_sse = |name: &str, ciphertext: Vec<u8>| Sse { mode: to.mode(), wrapped: [TRANSIT, name.as_bytes(), b":", &ciphertext].concat() };
        let no_vault = || S3Error::internal("the data key was wrapped by Vault, which is not configured");
        for (name, idx) in same {
            let v = self.vault.as_ref().expect("a Vault target");
            match v.rewrap_many(name, &ciphertexts(&idx)).await {
                Ok(answers) => idx.into_iter().zip(answers).for_each(|(i, a)| out[i] = Some(a.map(|c| as_sse(name, c)))),
                Err(e) => idx.into_iter().for_each(|i| out[i] = Some(Err(e.clone()))),
            }
        }
        for (name, idx) in by_key {
            match self.vault.as_ref().ok_or_else(no_vault) {
                Ok(v) => match v.unwrap_many(name, &ciphertexts(&idx)).await {
                    Ok(answers) => idx.into_iter().zip(answers).for_each(|(i, a)| match a {
                        Ok(key) => plain.push((i, key)),
                        Err(e) => out[i] = Some(Err(e)),
                    }),
                    Err(e) => idx.into_iter().for_each(|i| out[i] = Some(Err(e.clone()))),
                },
                Err(e) => idx.into_iter().for_each(|i| out[i] = Some(Err(e.clone()))),
            }
        }
        match (target, &self.vault) {
            (Some(name), Some(v)) if !plain.is_empty() => {
                let (idx, keys): (Vec<usize>, Vec<Vec<u8>>) = plain.into_iter().unzip();
                match v.wrap_many(name, &keys).await {
                    Ok(answers) => idx.into_iter().zip(answers).for_each(|(i, a)| out[i] = Some(a.map(|c| as_sse(name, c)))),
                    Err(e) => idx.into_iter().for_each(|i| out[i] = Some(Err(e.clone()))),
                }
            }
            _ => {
                for (i, key) in plain {
                    out[i] = Some(self.wrap(&key, to).await);
                }
            }
        }
        out.into_iter().map(|o| o.expect("every data key has a result")).collect()
    }

    async fn unwrap(&self, sse: &Sse, req: &Request) -> Result<Vec<u8>, S3Error> {
        if let Some((name, ciphertext)) = transit(&sse.wrapped) {
            let v = self.vault.as_ref().ok_or_else(|| S3Error::internal("the data key was wrapped by Vault, which is not configured"))?;
            return v.unwrap(name, ciphertext).await;
        }
        if sse.wrapped.len() != 12 + 32 + TAG {
            return Err(S3Error::internal("stored data key has the wrong length"));
        }
        let (nonce, sealed) = sse.wrapped.split_at(12);
        let mut key = [0u8; 32 + TAG];
        key.copy_from_slice(sealed);
        let nonce = Nonce::try_assume_unique_for_key(nonce).expect("12 bytes");
        match self.with_local_kek(req, |kek| kek.open_in_place(nonce, Aad::empty(), &mut key))? {
            Ok(plain) => Ok(plain.to_vec()),
            Err(_) if matches!(req, Request::Customer { .. }) => Err(S3Error::invalid_argument("The provided encryption key does not match the object's key")),
            Err(_) => Err(S3Error::internal("cannot unwrap a data key: was OBJELITH_KMS_SECRET changed?")),
        }
    }

    pub async fn open(&self, sse: Option<&Sse>, req: Option<&Request>) -> Result<Option<DataKey>, S3Error> {
        let req = match (sse.map(|s| &s.mode), req) {
            (None, None) => return Ok(None),
            (Some(Mode::Customer), Some(r @ Request::Customer { .. })) => r,
            (Some(Mode::Customer), _) => return Err(S3Error::invalid_request("The object was stored using a form of Server Side Encryption. The correct parameters must be provided to retrieve the object.")),
            (None | Some(_), Some(_)) => return Err(S3Error::invalid_request("The encryption parameters are not applicable to this object.")),
            (Some(Mode::S3), None) => &Request::S3,
            (Some(Mode::Kms(id)), None) => &Request::Kms(id.clone()),
        };
        let key = self.unwrap(sse.expect("matched above"), req).await?;
        let key = key.as_slice().try_into().map_err(|_| S3Error::internal("the data key has the wrong length"))?;
        Ok(Some(DataKey::new(key)))
    }
}

pub const NONCE_BITS: u128 = u64::MAX as u128;

fn aes256(key: &[u8; 32]) -> LessSafeKey {
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).expect("an AES-256 key is 32 bytes"))
}

fn random<const N: usize>() -> [u8; N] {
    const { assert!(N <= 256, "getrandom never returns fewer bytes than asked, up to 256") }
    let mut out = [0; N];
    loop {
        // SAFETY: `out` is writable for `N` bytes.
        match unsafe { libc::getrandom(out.as_mut_ptr().cast(), N, 0) } {
            n if n == N as isize => return out,
            // Only before the kernel's generator is seeded, early in boot.
            _ if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted => {}
            _ => panic!("getrandom: {}", io::Error::last_os_error()),
        }
    }
}

#[derive(Clone)]
pub struct DataKey(Arc<LessSafeKey>);

impl DataKey {
    fn new(key: &[u8; 32]) -> DataKey {
        DataKey(Arc::new(aes256(key)))
    }

    fn nonce(blob: u128, chunk: u64) -> Nonce {
        let mut n = [0; 12];
        n[..8].copy_from_slice(&((blob & NONCE_BITS) as u64).to_be_bytes());
        // A blob is at most 5 GiB, far below 2^32 chunks.
        n[8..].copy_from_slice(&(chunk as u32).to_be_bytes());
        Nonce::assume_unique_for_key(n)
    }

    fn seal_into(&self, blob: u128, chunk: u64, plain: &[u8], out: &mut Vec<u8>) {
        let at = out.len();
        out.extend_from_slice(plain);
        let tag = self.0.seal_in_place_separate_tag(Self::nonce(blob, chunk), Aad::empty(), &mut out[at..]).expect("chunks are far below the GCM length limit");
        out.extend_from_slice(tag.as_ref());
    }

    pub fn open(&self, blob: u128, chunk: u64, buf: &mut Vec<u8>) -> io::Result<()> {
        self.open_from(blob, chunk, buf, 0)
    }

    /// Opens in place the sealed chunk that ends `buf`, from byte `at`.
    fn open_from(&self, blob: u128, chunk: u64, buf: &mut Vec<u8>, at: usize) -> io::Result<()> {
        let plain = self.0.open_in_place(Self::nonce(blob, chunk), Aad::empty(), &mut buf[at..]).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("blob {blob:032x} chunk {chunk} failed authentication")))?.len();
        buf.truncate(at + plain);
        Ok(())
    }

    pub fn seal_all(&self, blob: u128, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(stored_len(data.len() as u64) as usize);
        for (i, c) in data.chunks(CHUNK).enumerate() {
            let at = out.len();
            out.extend_from_slice(c);
            let tag = self.0.seal_in_place_separate_tag(Self::nonce(blob, i as u64), Aad::empty(), &mut out[at..]).expect("chunks are far below the GCM length limit");
            out.extend_from_slice(tag.as_ref());
        }
        out
    }

    pub fn open_all(&self, blob: u128, stored: &[u8]) -> io::Result<Vec<u8>> {
        let mut out = Vec::with_capacity(stored.len());
        for (i, c) in stored.chunks(CHUNK + TAG).enumerate() {
            let at = out.len();
            out.extend_from_slice(c);
            self.open_from(blob, i as u64, &mut out, at)?;
        }
        Ok(out)
    }
}

/// Where chunk `i` of a sealed blob of `len` plaintext bytes lies: its stored offset and length,
/// and its plaintext offset and length.
pub fn chunk_at(len: u64, i: u64) -> (u64, usize, u64, usize) {
    let plain = (CHUNK as u64).min(len - i * CHUNK as u64) as usize;
    (i * (CHUNK + TAG) as u64, plain + TAG, i * CHUNK as u64, plain)
}

pub struct Sealer<'a> {
    key: &'a DataKey,
    blob: u128,
    next: u64,
    buf: Vec<u8>,
}

impl<'a> Sealer<'a> {
    pub fn new(key: &'a DataKey, blob: u128) -> Self {
        Sealer { key, blob, next: 0, buf: Vec::new() }
    }

    /// Seals complete chunks directly into `out`, avoiding per-chunk heap allocations and copies.
    pub fn push_into(&mut self, mut data: &[u8], out: &mut Vec<u8>) {
        if !self.buf.is_empty() {
            let n = (CHUNK - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.buf.len() == CHUNK {
                self.key.seal_into(self.blob, self.next, &self.buf, out);
                self.next += 1;
                self.buf.clear();
            }
        }
        while data.len() >= CHUNK {
            let (chunk, rest) = data.split_at(CHUNK);
            self.key.seal_into(self.blob, self.next, chunk, out);
            self.next += 1;
            data = rest;
        }
        if !data.is_empty() {
            if self.buf.capacity() < CHUNK {
                self.buf.reserve(CHUNK - self.buf.len());
            }
            self.buf.extend_from_slice(data);
        }
    }

    pub fn finish_into(self, out: &mut Vec<u8>) {
        if !self.buf.is_empty() {
            self.key.seal_into(self.blob, self.next, &self.buf, out);
        }
    }

    #[cfg(test)]
    pub fn push(&mut self, data: &[u8]) -> Vec<Vec<u8>> {
        let mut flat = Vec::new();
        self.push_into(data, &mut flat);
        flat.chunks(CHUNK + TAG).map(|c| c.to_vec()).collect()
    }

    #[cfg(test)]
    pub fn finish(self) -> Option<Vec<u8>> {
        if self.buf.is_empty() {
            return None;
        }
        let mut out = Vec::with_capacity(self.buf.len() + TAG);
        self.finish_into(&mut out);
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn chunks_roundtrip_and_detect_tampering() {
        let keys = Keys::new(Some([7; 32]));
        let (sse, key) = keys.create(&Request::Kms("k1".into())).await.unwrap();
        let data: Vec<u8> = (0..CHUNK * 2 + 1000).map(|i| i as u8).collect();
        let mut sealed = key.seal_all(42, &data);
        assert_eq!(sealed.len() as u64, stored_len(data.len() as u64));
        let mut s = Sealer::new(&key, 42);
        let mut streamed: Vec<u8> = data.chunks(77_777).flat_map(|c| s.push(c).concat()).collect();
        streamed.extend(s.finish().unwrap());
        assert_eq!(streamed, sealed);
        let again = keys.open(Some(&sse), None).await.unwrap().unwrap();
        assert_eq!(again.open_all(42, &sealed).unwrap(), data);
        let (off, slen, poff, plen) = chunk_at(data.len() as u64, 2);
        let mut last = sealed[off as usize..off as usize + slen].to_vec();
        again.open(42, 2, &mut last).unwrap();
        assert_eq!(last, &data[poff as usize..poff as usize + plen]);
        assert!(again.open_all(43, &sealed).is_err());
        sealed[5] ^= 1;
        assert!(again.open_all(42, &sealed).is_err());
        let other = Sse { mode: Mode::Kms("k2".into()), ..sse.clone() };
        assert!(keys.open(Some(&other), None).await.is_err());
        assert!(Keys::new(None).open(Some(&sse), None).await.is_err());
    }

    #[tokio::test]
    async fn customer_keys() {
        let keys = Keys::new(None);
        let req = |k: u8| Request::Customer { key: [k; 32], md5: String::new() };
        let (sse, _) = keys.create(&req(1)).await.unwrap();
        assert!(keys.open(Some(&sse), Some(&req(1))).await.unwrap().is_some());
        assert_eq!(keys.open(Some(&sse), Some(&req(2))).await.err().unwrap().code, "InvalidArgument");
        assert_eq!(keys.open(Some(&sse), None).await.err().unwrap().code, "InvalidRequest");
        assert_eq!(keys.open(None, Some(&req(1))).await.err().unwrap().code, "InvalidRequest");
        assert!(keys.create(&Request::S3).await.is_err(), "SSE-S3 needs the server secret");
    }

    /// Sealed by the aes-gcm crate, which wrote objects up to 1.0.1.
    #[test]
    fn opens_what_older_versions_sealed() {
        let key = DataKey::new(&std::array::from_fn(|i| i as u8));
        let (blob, plain) = (0xffff << 64 | 0x0102_0304_0506_0708, b"twenty bytes of text");
        let sealed = crate::hex::decode("fe684bdef96ed509f5bcb12e5491a976d5cb9e2ceb3e2b317c17e235bd62ff6211522407").unwrap();
        assert_eq!(key.seal_all(blob, plain), sealed);
        assert_eq!(key.open_all(blob, &sealed).unwrap(), plain);
    }

    #[test]
    fn fuzz_sealed() {
        crate::fuzz::run("fuzz_sealed", 40, |rng| {
            let (key, blob) = (DataKey::new(&random()), u128::from(rng.next()));
            let edge = CHUNK * (1 + rng.below(2)) + rng.below(3) - 1;
            let data = if rng.chance(3) { rng.bytes(edge) } else { rng.data(2 * CHUNK) };
            let mut sealed = key.seal_all(blob, &data);
            assert_eq!(sealed.len() as u64, stored_len(data.len() as u64));
            let (mut s, mut pieces, mut rest) = (Sealer::new(&key, blob), Vec::new(), &data[..]);
            while !rest.is_empty() {
                let n = rng.len(rest.len());
                pieces.extend(s.push(&rest[..n]).concat());
                rest = &rest[n..];
            }
            pieces.extend(s.finish().unwrap_or_default());
            assert!(pieces == sealed);
            assert!(key.open_all(blob, &sealed).unwrap() == data);
            if data.is_empty() {
                return;
            }
            assert!(DataKey::new(&random()).open_all(blob, &sealed).is_err());
            assert!(key.open_all(blob ^ 1, &sealed).is_err());
            match rng.below(3) {
                0 => {
                    let at = rng.below(sealed.len());
                    sealed[at] ^= 1 << rng.below(8);
                }
                1 => drop(sealed.pop()),
                _ => sealed.push(0),
            }
            assert!(key.open_all(blob, &sealed).is_err());
        });
    }

    #[test]
    fn vault_wrapped_keys_name_their_key() {
        assert_eq!(transit(b"transit:app-key:vault:v2:abc"), Some(("app-key", b"vault:v2:abc".as_slice())));
        assert_eq!(transit(&[7; 60]), None);
    }
}
