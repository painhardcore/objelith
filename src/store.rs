//! Storage engine: a redb database holds buckets, object metadata, small object bodies and
//! multipart state; larger bodies live in immutable blob files referenced from the metadata.
//!
//! Layout of the data directory:
//!   meta.redb            all metadata, plus bodies of objects up to `INLINE_MAX` bytes
//!   blobs/<xx>/<id>      one file per large object or multipart part, `xx` = low byte of id
//!
//! Crash consistency: blob files are written and fsynced (with their directory) before the
//! transaction that references them commits, so committed metadata never points at missing data.
//! A crash can only leave unreferenced blob files behind.

use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
};

use md5::{Digest, Md5};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::s3::{S3Error, unix_ms};

/// Bump when the encoding of any table changes; `open` refuses versions it does not know.
const FORMAT_VERSION: u32 = 1;
pub const INLINE_MAX: usize = 128 << 10;
const MIN_PART: u64 = 5 << 20;

const META: TableDefinition<&str, u32> = TableDefinition::new("meta");
/// bucket -> creation time (unix ms)
const BUCKETS: TableDefinition<&str, i64> = TableDefinition::new("buckets");
/// (bucket, key) -> ObjectMeta
const OBJECTS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("objects");
/// (bucket, key) -> body, for objects without blobs
const INLINE: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("inline");
/// upload id -> Upload
const UPLOADS: TableDefinition<&str, &[u8]> = TableDefinition::new("uploads");
/// (upload id, part number) -> Part
const PARTS: TableDefinition<(&str, u32), &[u8]> = TableDefinition::new("parts");

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ObjectMeta {
    pub size: u64,
    /// Hex, without quotes.
    pub etag: String,
    pub mtime: i64,
    /// Content-Type, Cache-Control, x-amz-meta-*, ... returned verbatim on GET/HEAD.
    pub headers: Vec<(String, String)>,
    /// Concatenated in order to form the body. Empty: the body is in the INLINE table.
    pub blobs: Vec<Blob>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug)]
pub struct Blob {
    pub id: u128,
    pub len: u64,
}

#[derive(Serialize, Deserialize)]
struct Upload {
    bucket: String,
    key: String,
    headers: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
pub struct Part {
    pub blob: Blob,
    pub md5: [u8; 16],
}

#[derive(Default)]
pub struct Listing {
    pub objects: Vec<(String, ObjectMeta)>,
    pub prefixes: Vec<String>,
    pub truncated: bool,
    /// Last key or common prefix returned; resume after it.
    pub last: Option<String>,
}

#[derive(Clone)]
pub struct Store {
    db: Arc<Database>,
    dir: PathBuf,
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, S3Error> {
    Ok(postcard::to_allocvec(v)?)
}

fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, S3Error> {
    Ok(postcard::from_bytes(b)?)
}

fn require_bucket(tx: &WriteTransaction, bucket: &str) -> Result<(), S3Error> {
    match tx.open_table(BUCKETS)?.get(bucket)? {
        Some(_) => Ok(()),
        None => Err(S3Error::no_such_bucket()),
    }
}

fn upload(t: &impl ReadableTable<&'static str, &'static [u8]>, id: &str, bucket: &str, key: &str) -> Result<Upload, S3Error> {
    let up: Upload = match t.get(id)? {
        Some(g) => decode(g.value())?,
        None => return Err(S3Error::no_such_upload()),
    };
    if up.bucket != bucket || up.key != key {
        return Err(S3Error::no_such_upload());
    }
    Ok(up)
}

/// Removes all parts of an upload and returns them by part number.
fn take_parts(tx: &WriteTransaction, id: &str) -> Result<BTreeMap<u32, Part>, S3Error> {
    let mut t = tx.open_table(PARTS)?;
    let mut parts = BTreeMap::new();
    for e in t.range((id, 0)..=(id, u32::MAX))? {
        let (k, v) = e?;
        parts.insert(k.value().1, decode::<Part>(v.value())?);
    }
    for n in parts.keys() {
        t.remove((id, *n))?;
    }
    Ok(parts)
}

/// Writes an object's metadata (and inline body) and returns the blobs of the version it replaced.
fn replace(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta, inline: Option<&[u8]>) -> Result<Vec<Blob>, S3Error> {
    let mut objs = tx.open_table(OBJECTS)?;
    let old = match objs.insert((bucket, key), encode(meta)?.as_slice())? {
        Some(g) => decode::<ObjectMeta>(g.value())?.blobs,
        None => Vec::new(),
    };
    let mut inl = tx.open_table(INLINE)?;
    match inline {
        Some(data) => inl.insert((bucket, key), data)?,
        None => inl.remove((bucket, key))?,
    };
    Ok(old)
}

impl Store {
    pub fn open(dir: &Path) -> Result<Store, Box<dyn Error>> {
        for i in 0..=255u8 {
            fs::create_dir_all(dir.join("blobs").join(format!("{i:02x}")))?;
        }
        let db = Database::create(dir.join("meta.redb"))?;
        let tx = db.begin_write()?;
        {
            let mut meta = tx.open_table(META)?;
            let version = meta.get("format")?.map(|g| g.value());
            match version {
                None => {
                    meta.insert("format", FORMAT_VERSION)?;
                }
                Some(FORMAT_VERSION) => {}
                Some(v) => return Err(format!("unsupported storage format version {v} (this build reads {FORMAT_VERSION})").into()),
            }
            // Create every table up front so read transactions can always open them.
            tx.open_table(BUCKETS)?;
            tx.open_table(OBJECTS)?;
            tx.open_table(INLINE)?;
            tx.open_table(UPLOADS)?;
            tx.open_table(PARTS)?;
        }
        tx.commit()?;
        Ok(Store { db: Arc::new(db), dir: dir.to_owned() })
    }

    pub fn blob_path(&self, id: u128) -> PathBuf {
        self.dir.join("blobs").join(format!("{:02x}", id as u8)).join(format!("{id:032x}"))
    }

    // No sweep for blobs orphaned by crashes; add a mark-and-sweep pass when it matters.
    pub fn remove_blobs(&self, blobs: &[Blob]) {
        for b in blobs {
            let path = self.blob_path(b.id);
            if let Err(e) = fs::remove_file(&path)
                && e.kind() != ErrorKind::NotFound
            {
                eprintln!("objelith: cannot remove {}: {e}", path.display());
            }
        }
    }

    pub fn list_buckets(&self) -> Result<Vec<(String, i64)>, S3Error> {
        let tx = self.db.begin_read()?;
        let t = tx.open_table(BUCKETS)?;
        let mut out = Vec::new();
        for e in t.iter()? {
            let (k, v) = e?;
            out.push((k.value().to_owned(), v.value()));
        }
        Ok(out)
    }

    pub fn head_bucket(&self, bucket: &str) -> Result<(), S3Error> {
        let tx = self.db.begin_read()?;
        match tx.open_table(BUCKETS)?.get(bucket)? {
            Some(_) => Ok(()),
            None => Err(S3Error::no_such_bucket()),
        }
    }

    pub fn create_bucket(&self, bucket: &str) -> Result<(), S3Error> {
        let tx = self.db.begin_write()?;
        {
            let mut t = tx.open_table(BUCKETS)?;
            if t.get(bucket)?.is_some() {
                return Err(S3Error::bucket_exists());
            }
            t.insert(bucket, unix_ms())?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn delete_bucket(&self, bucket: &str) -> Result<(), S3Error> {
        let tx = self.db.begin_write()?;
        {
            let objs = tx.open_table(OBJECTS)?;
            if let Some(e) = objs.range((bucket, "")..)?.next()
                && e?.0.value().0 == bucket
            {
                return Err(S3Error::bucket_not_empty());
            }
            if tx.open_table(BUCKETS)?.remove(bucket)?.is_none() {
                return Err(S3Error::no_such_bucket());
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Object metadata and, if requested, its inline body.
    pub fn get(&self, bucket: &str, key: &str, with_data: bool) -> Result<(ObjectMeta, Option<Vec<u8>>), S3Error> {
        let tx = self.db.begin_read()?;
        let objs = tx.open_table(OBJECTS)?;
        let Some(g) = objs.get((bucket, key))? else {
            return Err(match tx.open_table(BUCKETS)?.get(bucket)? {
                Some(_) => S3Error::no_such_key(),
                None => S3Error::no_such_bucket(),
            });
        };
        let meta: ObjectMeta = decode(g.value())?;
        let data = if with_data && meta.blobs.is_empty() {
            let inl = tx.open_table(INLINE)?;
            let body = inl.get((bucket, key))?.ok_or_else(|| S3Error::internal(format!("inline body missing for {bucket}/{key}")))?;
            Some(body.value().to_vec())
        } else {
            None
        };
        Ok((meta, data))
    }

    /// Returns the blobs of the replaced version, which the caller should remove.
    pub fn put(&self, bucket: &str, key: &str, meta: &ObjectMeta, inline: Option<&[u8]>) -> Result<Vec<Blob>, S3Error> {
        let tx = self.db.begin_write()?;
        require_bucket(&tx, bucket)?;
        let old = replace(&tx, bucket, key, meta, inline)?;
        tx.commit()?;
        Ok(old)
    }

    /// Deletes the keys that exist; returns their blobs.
    pub fn delete(&self, bucket: &str, keys: &[String]) -> Result<Vec<Blob>, S3Error> {
        let tx = self.db.begin_write()?;
        require_bucket(&tx, bucket)?;
        let mut garbage = Vec::new();
        {
            let mut objs = tx.open_table(OBJECTS)?;
            let mut inl = tx.open_table(INLINE)?;
            for key in keys {
                if let Some(g) = objs.remove((bucket, key.as_str()))? {
                    garbage.extend(decode::<ObjectMeta>(g.value())?.blobs);
                }
                inl.remove((bucket, key.as_str()))?;
            }
        }
        tx.commit()?;
        Ok(garbage)
    }

    /// Keys after `marker` starting with `prefix`, with keys sharing a `delimiter`-terminated
    /// prefix rolled up into common prefixes. Returns at most `max` entries.
    pub fn list(&self, bucket: &str, prefix: &str, delimiter: Option<&str>, marker: &str, max: usize) -> Result<Listing, S3Error> {
        let tx = self.db.begin_read()?;
        if tx.open_table(BUCKETS)?.get(bucket)?.is_none() {
            return Err(S3Error::no_such_bucket());
        }
        let objs = tx.open_table(OBJECTS)?;
        let rollup = |key: &str| -> Option<String> {
            let d = delimiter?;
            let i = key.get(prefix.len()..)?.find(d)?;
            Some(key[..prefix.len() + i + d.len()].to_owned())
        };
        let mut out = Listing::default();
        // A marker inside a common prefix means that prefix was already returned.
        let mut skip = if marker.starts_with(prefix) { rollup(marker) } else { None };
        let mut start = marker.max(prefix).to_owned();
        let mut count = 0;
        'scan: loop {
            let mut reseek = None;
            for e in objs.range((bucket, start.as_str())..)? {
                let (k, v) = e?;
                let (b, key) = k.value();
                if b != bucket || !key.starts_with(prefix) {
                    break 'scan;
                }
                if key <= marker || skip.as_deref().is_some_and(|s| key.starts_with(s)) {
                    continue;
                }
                if count == max {
                    out.truncated = true;
                    break 'scan;
                }
                count += 1;
                if let Some(cp) = rollup(key) {
                    // Jump past every key under this prefix instead of scanning them.
                    reseek = Some(format!("{cp}\u{10FFFF}"));
                    out.last = Some(cp.clone());
                    out.prefixes.push(cp.clone());
                    skip = Some(cp);
                    break;
                }
                out.last = Some(key.to_owned());
                out.objects.push((key.to_owned(), decode(v.value())?));
            }
            match reseek {
                Some(s) => start = s,
                None => break,
            }
        }
        Ok(out)
    }

    pub fn create_upload(&self, bucket: &str, key: &str, headers: Vec<(String, String)>) -> Result<String, S3Error> {
        let id = uuid::Uuid::new_v4().simple().to_string();
        let tx = self.db.begin_write()?;
        require_bucket(&tx, bucket)?;
        let up = Upload { bucket: bucket.to_owned(), key: key.to_owned(), headers };
        tx.open_table(UPLOADS)?.insert(id.as_str(), encode(&up)?.as_slice())?;
        tx.commit()?;
        Ok(id)
    }

    pub fn check_upload(&self, id: &str, bucket: &str, key: &str) -> Result<(), S3Error> {
        let tx = self.db.begin_read()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key).map(drop)
    }

    /// Returns the blob of the part this one replaced, if any.
    pub fn put_part(&self, id: &str, bucket: &str, key: &str, n: u32, part: &Part) -> Result<Vec<Blob>, S3Error> {
        let tx = self.db.begin_write()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
        let old = match tx.open_table(PARTS)?.insert((id, n), encode(part)?.as_slice())? {
            Some(g) => vec![decode::<Part>(g.value())?.blob],
            None => Vec::new(),
        };
        tx.commit()?;
        Ok(old)
    }

    /// Turns the chosen parts into an object without copying data: the object references the
    /// part blobs directly. Returns the new metadata and the blobs no longer referenced.
    pub fn complete_upload(&self, id: &str, bucket: &str, key: &str, chosen: &[(u32, String)]) -> Result<(ObjectMeta, Vec<Blob>), S3Error> {
        if chosen.is_empty() {
            return Err(S3Error::malformed_xml());
        }
        let tx = self.db.begin_write()?;
        let up = {
            let mut uploads = tx.open_table(UPLOADS)?;
            let up = upload(&uploads, id, bucket, key)?;
            uploads.remove(id)?;
            up
        };
        require_bucket(&tx, bucket)?;
        let mut parts = take_parts(&tx, id)?;
        let (mut blobs, mut md5s, mut size, mut prev) = (Vec::new(), Md5::new(), 0, 0);
        for (i, (n, etag)) in chosen.iter().enumerate() {
            if *n <= prev {
                return Err(S3Error::invalid_part_order());
            }
            prev = *n;
            let part = parts
                .remove(n)
                .filter(|p| hex::encode(p.md5).eq_ignore_ascii_case(etag))
                .ok_or_else(S3Error::invalid_part)?;
            if i + 1 < chosen.len() && part.blob.len < MIN_PART {
                return Err(S3Error::entity_too_small());
            }
            md5s.update(part.md5);
            size += part.blob.len;
            blobs.push(part.blob);
        }
        let meta = ObjectMeta {
            size,
            etag: format!("{}-{}", hex::encode(md5s.finalize()), chosen.len()),
            mtime: unix_ms(),
            headers: up.headers,
            blobs,
        };
        let mut garbage: Vec<Blob> = parts.into_values().map(|p| p.blob).collect();
        garbage.extend(replace(&tx, bucket, key, &meta, None)?);
        tx.commit()?;
        Ok((meta, garbage))
    }

    /// Returns the blobs of all uploaded parts.
    pub fn abort_upload(&self, id: &str, bucket: &str, key: &str) -> Result<Vec<Blob>, S3Error> {
        let tx = self.db.begin_write()?;
        {
            let mut uploads = tx.open_table(UPLOADS)?;
            upload(&uploads, id, bucket, key)?;
            uploads.remove(id)?;
        }
        let parts = take_parts(&tx, id)?;
        tx.commit()?;
        Ok(parts.into_values().map(|p| p.blob).collect())
    }
}
