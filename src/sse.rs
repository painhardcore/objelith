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

use aes_gcm::aead::{AeadInOut, Generate};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::HeaderMap;
use md5::{Digest, Md5};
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

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).map(|v| v.to_str().unwrap_or(""))
}

/// The encryption a write (PUT, copy destination, multipart creation) asks for. Part uploads
/// and completions follow their upload and only supply SSE-C keys (`customer`).
pub fn for_write(h: &HeaderMap) -> Result<Option<Request>, S3Error> {
    let customer = customer(h, CUSTOMER)?;
    let kms_id = header(h, "x-amz-server-side-encryption-aws-kms-key-id");
    let invalid = S3Error::invalid_argument;
    match (header(h, "x-amz-server-side-encryption"), kms_id) {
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
    if h.contains_key("x-amz-server-side-encryption") || h.contains_key("x-amz-server-side-encryption-aws-kms-key-id") {
        return Err(S3Error::invalid_argument("Server side encryption headers are only allowed when an object or upload is created"));
    }
    customer(h, CUSTOMER)
}

pub fn customer(h: &HeaderMap, prefix: &str) -> Result<Option<Request>, S3Error> {
    let get = |name: &str| header(h, &format!("{prefix}{name}"));
    let (algo, key, md5) = (get("algorithm"), get("key"), get("key-md5"));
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
        let secret = match std::env::var("OBJELITH_KMS_SECRET") {
            Err(_) => None,
            Ok(s) => Some(B64.decode(s.trim()).ok().and_then(|k| k.try_into().ok()).ok_or("OBJELITH_KMS_SECRET must be 32 bytes in base64")?),
        };
        Ok(Keys { secret, vault: crate::kms::Vault::from_env()? })
    }

    #[cfg(test)]
    pub fn new(secret: Option<[u8; 32]>) -> Keys {
        Keys { secret, vault: None }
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

    fn local_kek(&self, req: &Request) -> Result<Aes256Gcm, S3Error> {
        let label = match req {
            Request::Customer { key, .. } => return Ok(Aes256Gcm::new(key.into())),
            Request::S3 => "sse-s3".to_owned(),
            Request::Kms(id) => format!("sse-kms:{id}"),
        };
        let secret = self.secret.ok_or_else(|| S3Error::internal("the data key was wrapped with OBJELITH_KMS_SECRET, which is not set"))?;
        Ok(Aes256Gcm::new(&crate::auth::hmac(&secret, label.as_bytes()).into()))
    }

    pub async fn create(&self, req: &Request) -> Result<(Sse, DataKey), S3Error> {
        let key = Key::<Aes256Gcm>::generate();
        Ok((self.wrap(&key, req).await?, DataKey(Aes256Gcm::new(&key))))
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
                let nonce = Nonce::generate();
                let mut wrapped = key.to_vec();
                self.local_kek(req)?.encrypt_in_place(&nonce, b"", &mut wrapped).map_err(|_| S3Error::internal("cannot wrap a data key"))?;
                wrapped.splice(0..0, nonce);
                wrapped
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
        let mut key = sealed.to_vec();
        let nonce = Nonce::try_from(nonce).expect("12 bytes");
        match self.local_kek(req)?.decrypt_in_place(&nonce, b"", &mut key) {
            Ok(()) => Ok(key),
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
        Ok(Some(DataKey(Aes256Gcm::new_from_slice(&key).expect("32 bytes"))))
    }
}

pub const NONCE_BITS: u128 = u64::MAX as u128;

#[derive(Clone)]
pub struct DataKey(Aes256Gcm);

impl DataKey {
    fn nonce(blob: u128, chunk: u64) -> Nonce<aes_gcm::aead::consts::U12> {
        let mut n = [0; 12];
        n[..8].copy_from_slice(&((blob & NONCE_BITS) as u64).to_be_bytes());
        // A blob is at most 5 GiB, far below 2^32 chunks.
        n[8..].copy_from_slice(&(chunk as u32).to_be_bytes());
        n.into()
    }

    fn seal(&self, blob: u128, chunk: u64, buf: &mut Vec<u8>) {
        self.0.encrypt_in_place(&Self::nonce(blob, chunk), b"", buf).expect("chunks are far below the GCM length limit");
    }

    pub fn open(&self, blob: u128, chunk: u64, buf: &mut Vec<u8>) -> io::Result<()> {
        self.0.decrypt_in_place(&Self::nonce(blob, chunk), b"", buf).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("blob {blob:032x} chunk {chunk} failed authentication")))
    }

    pub fn seal_all(&self, blob: u128, data: &[u8]) -> Vec<u8> {
        let mut s = Sealer::new(self, blob);
        let mut out: Vec<u8> = s.push(data).concat();
        out.extend(s.finish().unwrap_or_default());
        out
    }

    pub fn open_all(&self, blob: u128, stored: &[u8]) -> io::Result<Vec<u8>> {
        let mut out = Vec::with_capacity(stored.len());
        for (i, c) in stored.chunks(CHUNK + TAG).enumerate() {
            let mut buf = c.to_vec();
            self.open(blob, i as u64, &mut buf)?;
            out.extend_from_slice(&buf);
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

    pub fn push(&mut self, mut data: &[u8]) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let n = (CHUNK - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.buf.len() == CHUNK {
                let mut chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(CHUNK + TAG));
                self.key.seal(self.blob, self.next, &mut chunk);
                self.next += 1;
                out.push(chunk);
            }
        }
        out
    }

    pub fn finish(mut self) -> Option<Vec<u8>> {
        if self.buf.is_empty() {
            return None;
        }
        self.key.seal(self.blob, self.next, &mut self.buf);
        Some(self.buf)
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

    #[test]
    fn vault_wrapped_keys_name_their_key() {
        assert_eq!(transit(b"transit:app-key:vault:v2:abc"), Some(("app-key", b"vault:v2:abc".as_slice())));
        assert_eq!(transit(&[7; 60]), None);
    }
}
