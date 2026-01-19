//! Storage engine: a redb database holds buckets, object metadata and multipart state. Bodies of
//! objects up to `INLINE_MAX` bytes are packed into append-only segment files; larger bodies live
//! in immutable blob files.
//!
//! Layout of the data directory:
//!   meta.redb            all metadata
//!   segments/<id>.seg    small object bodies, see `segment.rs`
//!   blobs/<xx>/<id>      one file per large object or multipart part, `xx` = low byte of id
//!
//! Versions: every write gets a sequence number (`seq`) that orders versions and identifies them.
//! The newest version of a key (possibly a delete marker) lives in OBJECTS, so plain reads and
//! listings need one lookup; older versions live in VERSIONS, newest first. A key has entries in
//! VERSIONS only if it has one in OBJECTS.
//!
//! Crash consistency: segment records and blob files are made durable before the transaction that
//! references them commits, so committed metadata never points at missing data. A crash can only
//! leave unreferenced bytes behind: segment garbage is reclaimed by compaction, blob files are not.
//!
//! Writes go through a single committer thread (see [`Store::write`]) that applies every
//! operation queued during the previous commit in one transaction: one fsync of the active
//! segment and one commit for many requests.

use std::{
    collections::{BTreeMap, HashMap},
    error::Error,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use md5::{Digest, Md5};
use redb::{Builder, Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::{mpsc, oneshot};

use crate::{
    checksum::{Algo, Checksum},
    s3::{S3Error, unix_ms},
    segment::{self, Loc, Segments, Writer},
};

/// Bump when the encoding of any table changes; `open` refuses versions it does not know.
const FORMAT_VERSION: u64 = 5;
pub const INLINE_MAX: usize = 128 << 10;
const MIN_PART: u64 = 5 << 20;
const MAX_BATCH: usize = 1024;
const COMPACT_EVERY: Duration = Duration::from_secs(10);
/// Compaction copies this many bytes of live records per round of commits.
const COMPACT_CHUNK: usize = 8 << 20;

/// "format" -> FORMAT_VERSION, "seq" -> highest sequence number used
const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
/// bucket -> BucketMeta
const BUCKETS: TableDefinition<&str, &[u8]> = TableDefinition::new("buckets");
/// (bucket, key) -> ObjectMeta of the newest version
const OBJECTS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("objects");
/// (bucket, key, u64::MAX - seq) -> ObjectMeta of an older version
const VERSIONS: TableDefinition<(&str, &str, u64), &[u8]> = TableDefinition::new("versions");
/// segment id -> bytes of records still referenced by object versions
const SEGMENTS: TableDefinition<u64, u64> = TableDefinition::new("segments");
/// upload id -> Upload
const UPLOADS: TableDefinition<&str, &[u8]> = TableDefinition::new("uploads");
/// (upload id, part number) -> Part
const PARTS: TableDefinition<(&str, u32), &[u8]> = TableDefinition::new("parts");

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Versioning {
    Unversioned,
    Enabled,
    Suspended,
}

#[derive(Serialize, Deserialize)]
pub struct BucketMeta {
    pub created: i64,
    pub versioning: Versioning,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ObjectMeta {
    /// Write order; identifies the version unless it is the null version.
    pub seq: u64,
    /// Written while versioning was off or suspended: version id "null".
    pub null_version: bool,
    pub delete_marker: bool,
    pub size: u64,
    /// Hex, without quotes.
    pub etag: String,
    pub mtime: i64,
    /// Content-Type, Cache-Control, x-amz-meta-*, ... returned verbatim on GET/HEAD.
    pub headers: Vec<(String, String)>,
    pub data: Data,
    /// The additional checksum the client sent or asked for, if any.
    pub checksum: Option<Checksum>,
    /// For multipart objects with a checksum: each part's checksum, raw, in part order.
    pub part_checksums: Vec<Vec<u8>>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Data {
    /// A record in a segment file; its MD5 is the object's ETag.
    Segment(Loc),
    /// Concatenated in order to form the body.
    Blobs(Vec<Blob>),
}

impl ObjectMeta {
    /// A new version without a body yet; the caller fills in size, etag and data.
    pub fn new(seq: u64, headers: Vec<(String, String)>) -> Self {
        ObjectMeta { seq, null_version: false, delete_marker: false, size: 0, etag: String::new(), mtime: unix_ms(), headers, data: Data::Blobs(vec![]), checksum: None, part_checksums: Vec::new() }
    }

    pub fn blobs(&self) -> &[Blob] {
        match &self.data {
            Data::Blobs(b) => b,
            Data::Segment(_) => &[],
        }
    }

    pub fn version_id(&self) -> String {
        if self.null_version { "null".into() } else { format!("{:016x}", self.seq) }
    }

    fn is(&self, v: VersionRef) -> bool {
        match v {
            VersionRef::Null => self.null_version,
            VersionRef::Seq(seq) => !self.null_version && self.seq == seq,
        }
    }
}

/// A version id as clients send it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VersionRef {
    Null,
    Seq(u64),
}

impl VersionRef {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "null" => Some(VersionRef::Null),
            _ if s.len() == 16 => u64::from_str_radix(s, 16).ok().map(VersionRef::Seq),
            _ => None,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Blob {
    pub id: u128,
    pub len: u64,
    /// CRC32C of the contents, verified whenever the blob is read in full.
    pub crc: u32,
}

#[derive(Serialize, Deserialize)]
pub struct Upload {
    pub bucket: String,
    pub key: String,
    pub headers: Vec<(String, String)>,
    pub created: i64,
    /// The checksum algorithm every part carries, and whether the object gets a FULL_OBJECT
    /// checksum (CRCs only) rather than a COMPOSITE one.
    pub checksum: Option<(Algo, bool)>,
}

#[derive(Serialize, Deserialize)]
pub struct Part {
    pub blob: Blob,
    pub md5: [u8; 16],
    pub mtime: i64,
    pub checksum: Option<Checksum>,
}

#[derive(Default)]
pub struct Listing {
    pub objects: Vec<(String, ObjectMeta)>,
    pub prefixes: Vec<String>,
    pub truncated: bool,
    /// Last key or common prefix returned; resume after it.
    pub last: Option<String>,
}

pub enum VersionEntry {
    Version { key: String, meta: ObjectMeta, latest: bool },
    Prefix(String),
}

#[derive(Default)]
pub struct VersionListing {
    pub entries: Vec<VersionEntry>,
    pub truncated: bool,
}

/// Conditions on the version a write replaces or deletes. They are checked inside the write
/// transaction, so a conditional write is atomic.
#[derive(Default, Clone, Debug)]
pub struct Expect {
    /// If-Match: an ETag, or "*" for any.
    pub if_match: Option<String>,
    /// If-None-Match: an ETag, or "*" for any.
    pub if_none_match: Option<String>,
    /// Last-modified time in whole seconds.
    pub mtime: Option<i64>,
    pub size: Option<u64>,
}

impl Expect {
    pub fn is_empty(&self) -> bool {
        self.if_match.is_none() && self.if_none_match.is_none() && self.mtime.is_none() && self.size.is_none()
    }

    /// Checks an existing version; whether a missing one is acceptable is up to the operation.
    fn check(&self, cur: &ObjectMeta) -> Result<(), S3Error> {
        // A delete marker exists for "*" but has no ETag.
        let matches = |etag: &str| etag == "*" || (!cur.delete_marker && etag.trim_matches('"') == cur.etag);
        let ok = self.if_match.as_deref().is_none_or(matches)
            && !self.if_none_match.as_deref().is_some_and(matches)
            && self.mtime.is_none_or(|t| t == cur.mtime.div_euclid(1000))
            && self.size.is_none_or(|n| n == cur.size);
        if ok { Ok(()) } else { Err(S3Error::precondition_failed()) }
    }

    /// For a write that creates a new version: If-Match needs a current object.
    fn check_replace(&self, tx: &WriteTransaction, bucket: &str, key: &str) -> Result<(), S3Error> {
        if self.is_empty() {
            return Ok(());
        }
        match latest_in(&tx.open_table(OBJECTS)?, bucket, key)?.filter(|m| !m.delete_marker) {
            Some(cur) => self.check(&cur),
            None if self.if_match.is_some() => Err(S3Error::no_such_key()),
            None => Ok(()),
        }
    }
}

pub struct Deleted {
    pub version_id: Option<String>,
    pub delete_marker: bool,
    pub garbage: Vec<Blob>,
}

#[derive(Clone)]
pub struct Store {
    db: Arc<Database>,
    dir: PathBuf,
    segments: Arc<Segments>,
    jobs: mpsc::UnboundedSender<Box<dyn Job>>,
    compacting: Arc<Mutex<()>>,
    seq: Arc<AtomicU64>,
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, S3Error> {
    Ok(postcard::to_allocvec(v)?)
}

fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, S3Error> {
    Ok(postcard::from_bytes(b)?)
}

/// VERSIONS keys sort newest first.
fn vkey(seq: u64) -> u64 {
    u64::MAX - seq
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

fn bucket_meta(t: &impl ReadableTable<&'static str, &'static [u8]>, bucket: &str) -> Result<BucketMeta, S3Error> {
    match t.get(bucket)? {
        Some(g) => decode(g.value()),
        None => Err(S3Error::no_such_bucket()),
    }
}

fn latest_in(objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>, bucket: &str, key: &str) -> Result<Option<ObjectMeta>, S3Error> {
    objs.get((bucket, key))?.map(|g| decode(g.value())).transpose()
}

/// Older versions of a key, newest first.
fn older_in(versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>, bucket: &str, key: &str) -> Result<Vec<ObjectMeta>, S3Error> {
    let mut out = Vec::new();
    for e in versions.range((bucket, key, 0)..=(bucket, key, u64::MAX))? {
        out.push(decode(e?.1.value())?);
    }
    Ok(out)
}

fn find_version(objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>, versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>, bucket: &str, key: &str, v: VersionRef) -> Result<Option<ObjectMeta>, S3Error> {
    if let Some(l) = latest_in(objs, bucket, key)?
        && l.is(v)
    {
        return Ok(Some(l));
    }
    match v {
        VersionRef::Seq(seq) => versions.get((bucket, key, vkey(seq)))?.map(|g| decode::<ObjectMeta>(g.value())).transpose().map(|m| m.filter(|m| m.is(v))),
        VersionRef::Null => Ok(older_in(versions, bucket, key)?.into_iter().find(|m| m.null_version)),
    }
}

enum Item {
    Key(String, ObjectMeta),
    Prefix(String),
}

/// Visits the newest version of each key under `prefix` after `marker` (or from it, if
/// `inclusive`), in order, rolling keys that contain `delimiter` after the prefix up into common
/// prefixes. Stops when `visit` returns false.
#[allow(clippy::too_many_arguments)]
fn walk(
    objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    marker: &str,
    inclusive: bool,
    skip_delete_markers: bool,
    mut visit: impl FnMut(Item) -> Result<bool, S3Error>,
) -> Result<(), S3Error> {
    let rollup = |key: &str| -> Option<String> {
        let d = delimiter?;
        let i = key.get(prefix.len()..)?.find(d)?;
        Some(key[..prefix.len() + i + d.len()].to_owned())
    };
    // A marker inside a common prefix means that prefix was already returned.
    let mut skip = if marker.starts_with(prefix) && !inclusive { rollup(marker) } else { None };
    let mut start = marker.max(prefix).to_owned();
    loop {
        let mut reseek = None;
        for e in objs.range((bucket, start.as_str())..)? {
            let (k, v) = e?;
            let (b, key) = k.value();
            if b != bucket || !key.starts_with(prefix) {
                return Ok(());
            }
            if key < marker || (key == marker && !inclusive) || skip.as_deref().is_some_and(|s| key.starts_with(s)) {
                continue;
            }
            let meta: ObjectMeta = decode(v.value())?;
            if skip_delete_markers && meta.delete_marker {
                continue;
            }
            if let Some(cp) = rollup(key) {
                if !visit(Item::Prefix(cp.clone()))? {
                    return Ok(());
                }
                // Jump past every key under this prefix instead of scanning them.
                reseek = Some(format!("{cp}\u{10FFFF}"));
                skip = Some(cp);
                break;
            }
            if !visit(Item::Key(key.to_owned(), meta))? {
                return Ok(());
            }
        }
        match reseek {
            Some(s) => start = s,
            None => return Ok(()),
        }
    }
}

impl Store {
    /// Opens or creates a data directory. `cache_bytes` bounds the metadata page cache.
    pub fn open(dir: &Path, cache_bytes: usize) -> Result<Store, Box<dyn Error>> {
        for i in 0..=255u8 {
            fs::create_dir_all(dir.join("blobs").join(format!("{i:02x}")))?;
        }
        let db = Builder::new().set_cache_size(cache_bytes).create(dir.join("meta.redb"))?;
        let tx = db.begin_write()?;
        let seq = {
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
            tx.open_table(VERSIONS)?;
            tx.open_table(SEGMENTS)?;
            tx.open_table(UPLOADS)?;
            tx.open_table(PARTS)?;
            meta.get("seq")?.map_or(0, |g| g.value())
        };
        tx.commit()?;
        let db = Arc::new(db);
        let segments = Arc::new(Segments::open(dir.join("segments"))?);
        let writer = segments.writer()?;
        let (jobs, queue) = mpsc::unbounded_channel();
        let committer_db = db.clone();
        std::thread::Builder::new().name("committer".into()).spawn(move || committer(&committer_db, writer, queue))?;
        let store = Store { db, dir: dir.to_owned(), segments, jobs, compacting: Arc::default(), seq: Arc::new(AtomicU64::new(seq)) };
        let compactor = store.clone();
        std::thread::Builder::new().name("compactor".into()).spawn(move || {
            // Fixed polling interval; trigger from the live-bytes accounting if churn outpaces it.
            loop {
                std::thread::sleep(COMPACT_EVERY);
                if let Err(e) = compactor.compact() {
                    eprintln!("objelith: compaction: {e:?}");
                }
            }
        })?;
        Ok(store)
    }

    /// A sequence number for a new version. Each write persists the highest one it used.
    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Runs `op` in a write transaction shared with other concurrent writers and returns its
    /// result once that transaction is durable. `op` must not write anything before it fails
    /// with a client error, because the rest of the batch still commits.
    pub async fn write<T: Send + 'static>(&self, op: impl FnOnce(&WriteTransaction) -> Result<T, S3Error> + Send + 'static) -> Result<T, S3Error> {
        self.submit(None, move |tx, _| op(tx))?.await.map_err(|_| stopped())?
    }

    /// Like `write`, but first appends `record` (see `segment::encode`) to the active segment and
    /// passes its location to `op`.
    pub async fn write_record<T: Send + 'static>(
        &self,
        record: Vec<u8>,
        op: impl FnOnce(&WriteTransaction, Loc) -> Result<T, S3Error> + Send + 'static,
    ) -> Result<T, S3Error> {
        self.submit(Some(record), move |tx, loc| op(tx, loc.expect("jobs with a record get its location")))?
            .await
            .map_err(|_| stopped())?
    }

    fn submit<T: Send + 'static>(
        &self,
        record: Option<Vec<u8>>,
        op: impl FnOnce(&WriteTransaction, Option<Loc>) -> Result<T, S3Error> + Send + 'static,
    ) -> Result<oneshot::Receiver<Result<T, S3Error>>, S3Error> {
        let (reply, result) = oneshot::channel();
        self.jobs.send(Box::new(Pending { record, op: Some(op), result: None, reply })).map_err(|_| stopped())?;
        Ok(result)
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
            out.push((k.value().to_owned(), decode::<BucketMeta>(v.value())?.created));
        }
        Ok(out)
    }

    pub fn bucket(&self, bucket: &str) -> Result<BucketMeta, S3Error> {
        let tx = self.db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)
    }

    /// A version's metadata (the newest if `version` is None) and, if requested, the body of a
    /// segment-stored object, verified against its ETag. Also says whether the bucket has ever
    /// had versioning enabled. Delete markers come back as errors, as S3 reports them.
    pub fn get(&self, bucket: &str, key: &str, version: Option<VersionRef>, with_data: bool) -> Result<(ObjectMeta, Option<Vec<u8>>, bool), S3Error> {
        // Compaction can move the body and delete its segment between our metadata read and body
        // read; a fresh snapshot then has the new location.
        for _ in 0..3 {
            let tx = self.db.begin_read()?;
            let versioned = bucket_meta(&tx.open_table(BUCKETS)?, bucket)?.versioning != Versioning::Unversioned;
            let objs = tx.open_table(OBJECTS)?;
            let meta = match version {
                None => latest_in(&objs, bucket, key)?.ok_or_else(S3Error::no_such_key)?,
                Some(v) => find_version(&objs, &tx.open_table(VERSIONS)?, bucket, key, v)?.ok_or_else(S3Error::no_such_version)?,
            };
            if meta.delete_marker {
                let err = if version.is_some() { S3Error::method_not_allowed() } else { S3Error::no_such_key() };
                return Err(err.with_header("x-amz-delete-marker", "true").with_header("x-amz-version-id", meta.version_id()));
            }
            let Data::Segment(loc) = meta.data else { return Ok((meta, None, versioned)) };
            if !with_data {
                return Ok((meta, None, versioned));
            }
            match self.segments.read_body(loc, bucket, key, meta.size) {
                Ok(body) => {
                    check_body(bucket, key, &meta, &body)?;
                    return Ok((meta, Some(body), versioned));
                }
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(S3Error::internal(format!("{bucket}/{key}: segment kept moving during the read")))
    }

    /// Keys after `marker` starting with `prefix` whose newest version is not a delete marker,
    /// with keys sharing a `delimiter`-terminated prefix rolled up. Returns at most `max` entries.
    pub fn list(&self, bucket: &str, prefix: &str, delimiter: Option<&str>, marker: &str, max: usize) -> Result<Listing, S3Error> {
        let tx = self.db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        let mut out = Listing::default();
        if max == 0 {
            return Ok(out); // S3 reports an empty, untruncated page
        }
        walk(&tx.open_table(OBJECTS)?, bucket, prefix, delimiter, marker, false, true, |item| {
            if out.objects.len() + out.prefixes.len() == max {
                out.truncated = true;
                return Ok(false);
            }
            match item {
                Item::Key(key, meta) => {
                    out.last = Some(key.clone());
                    out.objects.push((key, meta));
                }
                Item::Prefix(cp) => {
                    out.last = Some(cp.clone());
                    out.prefixes.push(cp);
                }
            }
            Ok(true)
        })?;
        Ok(out)
    }

    /// Every version of the keys after `key_marker` (resuming inside it after `version_marker`),
    /// newest first per key, delete markers included.
    pub fn list_versions(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        key_marker: &str,
        version_marker: Option<VersionRef>,
        max: usize,
    ) -> Result<VersionListing, S3Error> {
        let tx = self.db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
        // Versions of the marker key at or above this seq were already returned. The marker
        // version may have been deleted since; a null marker that is gone skips the whole key.
        let resume_below = match version_marker {
            None => None,
            Some(VersionRef::Seq(seq)) => Some(seq),
            Some(VersionRef::Null) => Some(find_version(&objs, &versions, bucket, key_marker, VersionRef::Null)?.map_or(0, |m| m.seq)),
        };
        let mut out = VersionListing::default();
        let mut count = 0;
        walk(&objs, bucket, prefix, delimiter, key_marker, resume_below.is_some(), false, |item| {
            let (key, latest) = match item {
                Item::Prefix(cp) => {
                    if count == max {
                        out.truncated = true;
                        return Ok(false);
                    }
                    count += 1;
                    out.entries.push(VersionEntry::Prefix(cp));
                    return Ok(true);
                }
                Item::Key(key, meta) => (key, meta),
            };
            let all = std::iter::once(latest).chain(older_in(&versions, bucket, &key)?);
            for (i, meta) in all.enumerate() {
                if key == key_marker && resume_below.is_some_and(|below| meta.seq >= below) {
                    continue;
                }
                if count == max {
                    out.truncated = true;
                    return Ok(false);
                }
                count += 1;
                out.entries.push(VersionEntry::Version { key: key.clone(), meta, latest: i == 0 });
            }
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn upload(&self, id: &str, bucket: &str, key: &str) -> Result<Upload, S3Error> {
        let tx = self.db.begin_read()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key)
    }

    /// Parts numbered above `marker`, at most `max`; true if more follow.
    pub fn list_parts(&self, id: &str, bucket: &str, key: &str, marker: u32, max: usize) -> Result<(Vec<(u32, Part)>, bool), S3Error> {
        let tx = self.db.begin_read()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
        let mut out = Vec::new();
        for e in tx.open_table(PARTS)?.range((id, marker.saturating_add(1))..=(id, u32::MAX))? {
            if out.len() == max {
                return Ok((out, true));
            }
            let (k, v) = e?;
            out.push((k.value().1, decode(v.value())?));
        }
        Ok((out, false))
    }

    /// In-progress uploads of a bucket under `prefix`, ordered by key, then upload id.
    // Scans every upload in the store; index uploads by (bucket, key) if many stay open.
    pub fn list_uploads(&self, bucket: &str, prefix: &str) -> Result<Vec<(String, Upload)>, S3Error> {
        let tx = self.db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        let mut out = Vec::new();
        for e in tx.open_table(UPLOADS)?.iter()? {
            let (k, v) = e?;
            let up: Upload = decode(v.value())?;
            if up.bucket == bucket && up.key.starts_with(prefix) {
                out.push((k.value().to_owned(), up));
            }
        }
        out.sort_by(|a, b| (&a.1.key, &a.0).cmp(&(&b.1.key, &b.0)));
        Ok(out)
    }

    /// Rewrites every immutable segment that is less than half live, then deletes it.
    /// Blocking: call from a plain thread.
    pub fn compact(&self) -> Result<(), S3Error> {
        let _one_at_a_time = self.compacting.lock().expect("compaction lock");
        let live: HashMap<u64, u64> = {
            let tx = self.db.begin_read()?;
            let t = tx.open_table(SEGMENTS)?;
            let mut live = HashMap::new();
            for e in t.iter()? {
                let (k, v) = e?;
                live.insert(k.value(), v.value());
            }
            live
        };
        let active = self.segments.active();
        for seg in self.segments.ids()? {
            if seg < active && live.get(&seg).copied().unwrap_or(0) * 2 < self.segments.size(seg)? {
                self.compact_segment(seg)?;
            }
        }
        Ok(())
    }

    fn compact_segment(&self, seg: u64) -> Result<(), S3Error> {
        let mut pending = Vec::new();
        let mut pending_bytes = 0;
        segment::scan(&self.segments.path(seg), |rec| -> Result<(), S3Error> {
            let old = Loc { seg, offset: rec.offset };
            let tx = self.db.begin_read()?;
            let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
            let Some(current) = find_seq(&objs, &versions, &rec.bucket, &rec.key, rec.version)? else { return Ok(()) };
            if current.data != Data::Segment(old) {
                return Ok(()); // garbage: deleted, or a record whose write never committed
            }
            // Refuse to propagate a corrupt body; the segment stays until someone looks at it.
            check_body(&rec.bucket, &rec.key, &current, &rec.body)?;
            pending_bytes += rec.body.len();
            let record = segment::encode(&rec.bucket, &rec.key, rec.version, &rec.body);
            let (bucket, key, seq) = (rec.bucket, rec.key, rec.version);
            pending.push(self.submit(Some(record), move |tx, new| relocate(tx, &bucket, &key, seq, old, new.expect("record job")))?);
            if pending_bytes > COMPACT_CHUNK {
                wait_all(&mut pending)?;
                pending_bytes = 0;
            }
            Ok(())
        })?;
        wait_all(&mut pending)?;
        let retired = self.submit(None, move |tx, _| retire(tx, seg))?.blocking_recv().map_err(|_| stopped())??;
        if retired {
            self.segments.remove(seg)?;
        } else {
            eprintln!("objelith: segment {seg:016x} still has live records after compaction; keeping it");
        }
        Ok(())
    }
}

/// The version with sequence number `seq`, null or not.
fn find_seq(objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>, versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>, bucket: &str, key: &str, seq: u64) -> Result<Option<ObjectMeta>, S3Error> {
    if let Some(l) = latest_in(objs, bucket, key)?
        && l.seq == seq
    {
        return Ok(Some(l));
    }
    versions.get((bucket, key, vkey(seq)))?.map(|g| decode(g.value())).transpose()
}

fn stopped() -> S3Error {
    S3Error::internal("committer thread stopped")
}

fn wait_all(pending: &mut Vec<oneshot::Receiver<Result<(), S3Error>>>) -> Result<(), S3Error> {
    for rx in pending.drain(..) {
        rx.blocking_recv().map_err(|_| stopped())??;
    }
    Ok(())
}

/// Detects corruption of segment-stored bodies: their ETag is their MD5.
fn check_body(bucket: &str, key: &str, meta: &ObjectMeta, body: &[u8]) -> Result<(), S3Error> {
    if hex::encode(Md5::digest(body)) != meta.etag {
        return Err(S3Error::internal(format!("{bucket}/{key}: stored body does not match its checksum")));
    }
    Ok(())
}

// ---------- write operations, run through Store::write ----------
//
// Each one checks everything that can fail with a client error before its first write.

fn require_bucket(tx: &WriteTransaction, bucket: &str) -> Result<BucketMeta, S3Error> {
    bucket_meta(&tx.open_table(BUCKETS)?, bucket)
}

fn parts(tx: &WriteTransaction, id: &str) -> Result<BTreeMap<u32, Part>, S3Error> {
    let t = tx.open_table(PARTS)?;
    let mut parts = BTreeMap::new();
    for e in t.range((id, 0)..=(id, u32::MAX))? {
        let (k, v) = e?;
        parts.insert(k.value().1, decode::<Part>(v.value())?);
    }
    Ok(parts)
}

fn remove_upload(tx: &WriteTransaction, id: &str, part_numbers: impl Iterator<Item = u32>) -> Result<(), S3Error> {
    tx.open_table(UPLOADS)?.remove(id)?;
    let mut t = tx.open_table(PARTS)?;
    for n in part_numbers {
        t.remove((id, n))?;
    }
    Ok(())
}

/// Tracks how many bytes of a segment are still referenced, which drives compaction.
fn count_live(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta, add: bool) -> Result<(), S3Error> {
    if let Data::Segment(loc) = meta.data {
        let len = segment::record_len(bucket, key, meta.size);
        let mut t = tx.open_table(SEGMENTS)?;
        let live = t.get(loc.seg)?.map_or(0, |g| g.value());
        t.insert(loc.seg, if add { live + len } else { live.saturating_sub(len) })?;
    }
    Ok(())
}

/// Forgets a version's data: its segment bytes become garbage and its blobs are returned.
fn release(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta, garbage: &mut Vec<Blob>) -> Result<(), S3Error> {
    count_live(tx, bucket, key, meta, false)?;
    garbage.extend_from_slice(meta.blobs());
    Ok(())
}

fn set_latest(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    tx.open_table(OBJECTS)?.insert((bucket, key), encode(meta)?.as_slice())?;
    Ok(())
}

fn set_older(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    tx.open_table(VERSIONS)?.insert((bucket, key, vkey(meta.seq)), encode(meta)?.as_slice())?;
    Ok(())
}

/// Adds a version as the newest one, replacing the null version if `meta` is one. Returns the
/// blobs of a replaced version.
fn add_version(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<Vec<Blob>, S3Error> {
    let mut garbage = Vec::new();
    count_live(tx, bucket, key, meta, true)?;
    let mut m = tx.open_table(META)?;
    let highest = m.get("seq")?.map_or(0, |g| g.value());
    m.insert("seq", highest.max(meta.seq))?;
    drop(m);

    let mut old = latest_in(&tx.open_table(OBJECTS)?, bucket, key)?;
    if meta.null_version {
        if let Some(null) = old.take_if(|o| o.null_version) {
            release(tx, bucket, key, &null, &mut garbage)?;
        } else {
            let older_null = older_in(&tx.open_table(VERSIONS)?, bucket, key)?.into_iter().find(|o| o.null_version);
            if let Some(null) = older_null {
                tx.open_table(VERSIONS)?.remove((bucket, key, vkey(null.seq)))?;
                release(tx, bucket, key, &null, &mut garbage)?;
            }
        }
    }
    match old {
        // A write with a higher seq committed first (concurrent PUTs): it stays the newest.
        Some(o) if o.seq > meta.seq => set_older(tx, bucket, key, meta)?,
        Some(o) => {
            set_older(tx, bucket, key, &o)?;
            set_latest(tx, bucket, key, meta)?;
        }
        None => set_latest(tx, bucket, key, meta)?,
    }
    Ok(garbage)
}

/// Removes one version; if it was the newest, the next newer one takes its place.
fn remove_version(tx: &WriteTransaction, bucket: &str, key: &str, v: VersionRef) -> Result<Option<ObjectMeta>, S3Error> {
    let Some(latest) = latest_in(&tx.open_table(OBJECTS)?, bucket, key)? else { return Ok(None) };
    let older = older_in(&tx.open_table(VERSIONS)?, bucket, key)?;
    if latest.is(v) {
        match older.into_iter().next() {
            Some(next) => {
                tx.open_table(VERSIONS)?.remove((bucket, key, vkey(next.seq)))?;
                set_latest(tx, bucket, key, &next)?;
            }
            None => {
                tx.open_table(OBJECTS)?.remove((bucket, key))?;
            }
        }
        return Ok(Some(latest));
    }
    let found = older.into_iter().find(|m| m.is(v));
    if let Some(m) = &found {
        tx.open_table(VERSIONS)?.remove((bucket, key, vkey(m.seq)))?;
    }
    Ok(found)
}

/// Points a version at the copy of its record that compaction wrote, if it still uses the old one.
fn relocate(tx: &WriteTransaction, bucket: &str, key: &str, seq: u64, old: Loc, new: Loc) -> Result<(), S3Error> {
    let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
    let latest = latest_in(&objs, bucket, key)?.is_some_and(|l| l.seq == seq);
    let Some(current) = find_seq(&objs, &versions, bucket, key, seq)? else { return Ok(()) };
    drop((objs, versions));
    if current.data != Data::Segment(old) {
        return Ok(());
    }
    count_live(tx, bucket, key, &current, false)?;
    let moved = ObjectMeta { data: Data::Segment(new), ..current };
    count_live(tx, bucket, key, &moved, true)?;
    if latest { set_latest(tx, bucket, key, &moved) } else { set_older(tx, bucket, key, &moved) }
}

/// Forgets a compacted segment; false if something still references it.
fn retire(tx: &WriteTransaction, seg: u64) -> Result<bool, S3Error> {
    let mut t = tx.open_table(SEGMENTS)?;
    if t.get(seg)?.is_some_and(|g| g.value() > 0) {
        return Ok(false);
    }
    t.remove(seg)?;
    Ok(true)
}

pub fn create_bucket(tx: &WriteTransaction, bucket: &str) -> Result<(), S3Error> {
    let mut t = tx.open_table(BUCKETS)?;
    if t.get(bucket)?.is_some() {
        return Err(S3Error::bucket_exists());
    }
    t.insert(bucket, encode(&BucketMeta { created: unix_ms(), versioning: Versioning::Unversioned })?.as_slice())?;
    Ok(())
}

pub fn delete_bucket(tx: &WriteTransaction, bucket: &str) -> Result<(), S3Error> {
    require_bucket(tx, bucket)?;
    let objs = tx.open_table(OBJECTS)?;
    if let Some(e) = objs.range((bucket, "")..)?.next()
        && e?.0.value().0 == bucket
    {
        return Err(S3Error::bucket_not_empty());
    }
    tx.open_table(BUCKETS)?.remove(bucket)?;
    Ok(())
}

/// Versioning can be enabled or suspended, never turned back off.
pub fn set_versioning(tx: &WriteTransaction, bucket: &str, versioning: Versioning) -> Result<(), S3Error> {
    let mut meta = require_bucket(tx, bucket)?;
    meta.versioning = versioning;
    tx.open_table(BUCKETS)?.insert(bucket, encode(&meta)?.as_slice())?;
    Ok(())
}

pub fn put(tx: &WriteTransaction, bucket: &str, key: &str, mut meta: ObjectMeta, expect: &Expect) -> Result<(Vec<Blob>, Option<String>), S3Error> {
    let versioning = require_bucket(tx, bucket)?.versioning;
    expect.check_replace(tx, bucket, key)?;
    meta.null_version = versioning != Versioning::Enabled;
    let garbage = add_version(tx, bucket, key, &meta)?;
    Ok((garbage, (versioning == Versioning::Enabled).then(|| meta.version_id())))
}

/// Deletes one version, or without `version`, the key: outright in an unversioned bucket, by
/// adding a delete marker (with sequence number `seq`) otherwise. With conditions, the target
/// must meet them, and a missing target makes the delete a no-op.
pub fn delete(tx: &WriteTransaction, bucket: &str, key: &str, version: Option<VersionRef>, seq: u64, expect: &Expect) -> Result<Deleted, S3Error> {
    let versioning = require_bucket(tx, bucket)?.versioning;
    if !expect.is_empty() {
        let target = match version {
            Some(v) => find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, v)?,
            None => latest_in(&tx.open_table(OBJECTS)?, bucket, key)?,
        };
        match target {
            Some(t) => expect.check(&t)?,
            None => return Ok(Deleted { version_id: None, delete_marker: false, garbage: Vec::new() }),
        }
    }
    let mut garbage = Vec::new();
    match (version, versioning) {
        (Some(v), _) => {
            let removed = remove_version(tx, bucket, key, v)?;
            if let Some(m) = &removed {
                release(tx, bucket, key, m, &mut garbage)?;
            }
            let version_id = removed.as_ref().map_or_else(|| if v == VersionRef::Null { "null".into() } else { format!("{:016x}", seq_of(v)) }, ObjectMeta::version_id);
            Ok(Deleted { version_id: Some(version_id), delete_marker: removed.is_some_and(|m| m.delete_marker), garbage })
        }
        (None, Versioning::Unversioned) => {
            if let Some(m) = remove_version(tx, bucket, key, VersionRef::Null)? {
                release(tx, bucket, key, &m, &mut garbage)?;
            }
            Ok(Deleted { version_id: None, delete_marker: false, garbage })
        }
        (None, _) => {
            let marker = ObjectMeta { null_version: versioning == Versioning::Suspended, delete_marker: true, etag: String::new(), ..ObjectMeta::new(seq, vec![]) };
            let garbage = add_version(tx, bucket, key, &marker)?;
            Ok(Deleted { version_id: Some(marker.version_id()), delete_marker: true, garbage })
        }
    }
}

fn seq_of(v: VersionRef) -> u64 {
    match v {
        VersionRef::Seq(s) => s,
        VersionRef::Null => 0,
    }
}

pub fn create_upload(tx: &WriteTransaction, bucket: &str, key: &str, headers: Vec<(String, String)>, checksum: Option<(Algo, bool)>) -> Result<String, S3Error> {
    require_bucket(tx, bucket)?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    let up = Upload { bucket: bucket.to_owned(), key: key.to_owned(), headers, created: unix_ms(), checksum };
    tx.open_table(UPLOADS)?.insert(id.as_str(), encode(&up)?.as_slice())?;
    Ok(id)
}

/// Returns the blob of the part this one replaced, if any.
pub fn put_part(tx: &WriteTransaction, id: &str, bucket: &str, key: &str, n: u32, part: &Part) -> Result<Vec<Blob>, S3Error> {
    upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
    let old = match tx.open_table(PARTS)?.insert((id, n), encode(part)?.as_slice())? {
        Some(g) => vec![decode::<Part>(g.value())?.blob],
        None => Vec::new(),
    };
    Ok(old)
}

/// The ETag of a multipart object: the MD5 of its parts' MD5s, and the part count.
fn multipart_etag<'a>(part_md5s: impl ExactSizeIterator<Item = &'a [u8]>) -> String {
    let n = part_md5s.len();
    let mut md5s = Md5::new();
    part_md5s.for_each(|m| md5s.update(m));
    format!("{}-{n}", hex::encode(md5s.finalize()))
}

/// A part named in CompleteMultipartUpload.
pub struct ChosenPart {
    pub number: u32,
    pub etag: String,
    /// Base64 checksum, if the client listed one.
    pub checksum: Option<String>,
}

pub struct Completed {
    pub etag: String,
    /// Blobs no longer referenced.
    pub garbage: Vec<Blob>,
    pub version_id: Option<String>,
    pub checksum: Option<Checksum>,
}

/// Turns the chosen parts into a new version (sequence number `seq`) without copying data: it
/// references the part blobs directly. `want` is the object checksum the client expects.
#[allow(clippy::too_many_arguments)]
pub fn complete_upload(
    tx: &WriteTransaction,
    id: &str,
    bucket: &str,
    key: &str,
    chosen: &[ChosenPart],
    want: Option<&str>,
    seq: u64,
    expect: &Expect,
) -> Result<Completed, S3Error> {
    if chosen.is_empty() {
        return Err(S3Error::malformed_xml());
    }
    let up = match upload(&tx.open_table(UPLOADS)?, id, bucket, key) {
        Ok(up) => up,
        Err(e) => {
            // A retried completion (the response was lost) finds the object it created.
            let md5s: Vec<Vec<u8>> = chosen.iter().filter_map(|p| hex::decode(&p.etag).ok()).collect();
            let etag = multipart_etag(md5s.iter().map(Vec::as_slice));
            return match latest_in(&tx.open_table(OBJECTS)?, bucket, key)? {
                Some(cur) if md5s.len() == chosen.len() && cur.etag == etag && !cur.delete_marker => {
                    Ok(Completed { etag, garbage: Vec::new(), version_id: None, checksum: cur.checksum })
                }
                _ => Err(e),
            };
        }
    };
    require_bucket(tx, bucket)?;
    expect.check_replace(tx, bucket, key)?;
    let mut parts = parts(tx, id)?;
    let part_numbers: Vec<u32> = parts.keys().copied().collect();
    let (mut blobs, mut md5s, mut sums, mut size, mut prev) = (Vec::new(), Vec::new(), Vec::new(), 0, 0);
    for (i, c) in chosen.iter().enumerate() {
        if c.number <= prev {
            return Err(S3Error::invalid_part_order());
        }
        prev = c.number;
        let part = parts
            .remove(&c.number)
            .filter(|p| hex::encode(p.md5).eq_ignore_ascii_case(&c.etag))
            .filter(|p| c.checksum.as_ref().is_none_or(|want| p.checksum.as_ref().is_some_and(|have| have.encoded() == *want)))
            .ok_or_else(S3Error::invalid_part)?;
        if i + 1 < chosen.len() && part.blob.len < MIN_PART {
            return Err(S3Error::entity_too_small());
        }
        if let Some((algo, _)) = up.checksum {
            let sum = part.checksum.filter(|s| s.algo == algo).ok_or_else(S3Error::invalid_part)?;
            sums.push((sum.value, part.blob.len));
        }
        md5s.push(part.md5);
        size += part.blob.len;
        blobs.push(part.blob);
    }
    let etag = multipart_etag(md5s.iter().map(|m| m.as_slice()));
    let checksum = up.checksum.map(|(algo, full_object)| Checksum::of_parts(algo, full_object, &sums));
    if let Some(want) = want
        && checksum.as_ref().is_none_or(|c| c.encoded() != want)
    {
        return Err(S3Error::new(hyper::StatusCode::BAD_REQUEST, "BadDigest", "The checksum you specified did not match the calculated checksum."));
    }
    let part_checksums = sums.into_iter().map(|(v, _)| v).collect();
    let meta = ObjectMeta { size, etag: etag.clone(), data: Data::Blobs(blobs), checksum: checksum.clone(), part_checksums, ..ObjectMeta::new(seq, up.headers) };
    remove_upload(tx, id, part_numbers.into_iter())?;
    let mut garbage: Vec<Blob> = parts.into_values().map(|p| p.blob).collect();
    let (replaced, version_id) = put(tx, bucket, key, meta, &Expect::default())?;
    garbage.extend(replaced);
    Ok(Completed { etag, garbage, version_id, checksum })
}

/// Returns the blobs of all uploaded parts.
pub fn abort_upload(tx: &WriteTransaction, id: &str, bucket: &str, key: &str) -> Result<Vec<Blob>, S3Error> {
    upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
    let parts = parts(tx, id)?;
    remove_upload(tx, id, parts.keys().copied())?;
    Ok(parts.into_values().map(|p| p.blob).collect())
}

// ---------- group commit ----------

/// A write queued for the committer, type-erased so one queue carries every operation.
trait Job: Send {
    /// Segment record to append before the operation runs.
    fn record(&self) -> Option<&[u8]>;
    /// Applies the operation; false if it failed internally and the batch must not commit.
    fn run(&mut self, tx: &WriteTransaction, loc: Option<Loc>) -> bool;
    /// Delivers the result once the batch has committed or failed.
    fn finish(self: Box<Self>, batch: &Result<(), S3Error>);
}

struct Pending<F, T> {
    record: Option<Vec<u8>>,
    op: Option<F>,
    result: Option<Result<T, S3Error>>,
    reply: oneshot::Sender<Result<T, S3Error>>,
}

impl<F, T> Job for Pending<F, T>
where
    F: FnOnce(&WriteTransaction, Option<Loc>) -> Result<T, S3Error> + Send,
    T: Send,
{
    fn record(&self) -> Option<&[u8]> {
        self.record.as_deref()
    }

    fn run(&mut self, tx: &WriteTransaction, loc: Option<Loc>) -> bool {
        let op = self.op.take().expect("a job runs once");
        let result = op(tx, loc);
        let ok = !matches!(&result, Err(e) if e.is_internal());
        self.result = Some(result);
        ok
    }

    fn finish(self: Box<Self>, batch: &Result<(), S3Error>) {
        let result = match (batch, self.result) {
            (Ok(()), Some(r)) => r,
            (_, Some(Err(own))) if own.is_internal() => Err(own),
            (Err(e), _) => Err(e.clone()),
            (Ok(()), None) => unreachable!("a committed batch ran every job"),
        };
        let _ = self.reply.send(result);
    }
}

fn committer(db: &Database, mut writer: Writer, mut queue: mpsc::UnboundedReceiver<Box<dyn Job>>) {
    while let Some(first) = queue.blocking_recv() {
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH
            && let Ok(job) = queue.try_recv()
        {
            batch.push(job);
        }
        let outcome = apply(db, &mut writer, &mut batch);
        for job in batch {
            job.finish(&outcome);
        }
    }
}

fn apply(db: &Database, writer: &mut Writer, batch: &mut [Box<dyn Job>]) -> Result<(), S3Error> {
    let records: Vec<&[u8]> = batch.iter().filter_map(|j| j.record()).collect();
    let mut locs = if records.is_empty() { Vec::new() } else { writer.append(&records)? }.into_iter();
    let tx = db.begin_write()?;
    for job in batch.iter_mut() {
        let loc = if job.record().is_some() { locs.next() } else { None };
        if !job.run(&tx, loc) {
            // Dropping `tx` aborts the whole batch.
            return Err(S3Error::internal("write batch aborted by a failed operation"));
        }
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_store() -> (PathBuf, Store) {
        let dir = std::env::temp_dir().join(format!("objelith-test-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(&dir, 1 << 20).unwrap();
        (dir, store)
    }

    async fn put_small(store: &Store, bucket: &'static str, key: String, body: Vec<u8>) -> Result<Option<String>, S3Error> {
        let seq = store.next_seq();
        let meta = ObjectMeta { size: body.len() as u64, etag: hex::encode(Md5::digest(&body)), ..ObjectMeta::new(seq, vec![]) };
        let record = segment::encode(bucket, &key, seq, &body);
        let (_, version) = store.write_record(record, move |tx, loc| put(tx, bucket, &key, ObjectMeta { data: Data::Segment(loc), ..meta }, &Expect::default())).await?;
        Ok(version)
    }

    fn body(store: &Store, key: &str, version: Option<&str>) -> Result<Vec<u8>, S3Error> {
        Ok(store.get("b", key, version.map(|v| VersionRef::parse(v).unwrap()), true)?.1.unwrap())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn batched_writes_fail_independently() {
        let (dir, store) = temp_store();
        store.write(|tx| create_bucket(tx, "b")).await.unwrap();

        // Every 10th write targets a missing bucket; the others share its batches and must land.
        let writes: Vec<_> = (0..200)
            .map(|i| {
                let store = store.clone();
                let bucket = if i % 10 == 0 { "missing" } else { "b" };
                tokio::spawn(async move { put_small(&store, bucket, format!("k{i:03}"), vec![b'x']).await })
            })
            .collect();
        for (i, w) in writes.into_iter().enumerate() {
            assert_eq!(w.await.unwrap().is_ok(), i % 10 != 0, "write {i}");
        }
        assert_eq!(store.list("b", "", None, "", 1000).unwrap().objects.len(), 180);
        assert_eq!(body(&store, "k001", None).unwrap(), b"x");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_reclaims_overwritten_records() {
        let (dir, store) = temp_store();
        store.write(|tx| create_bucket(tx, "b")).await.unwrap();
        let key = |i: u32| format!("k{i:03}");
        let data = |i: u32, generation: u32| vec![(i + generation) as u8; 1000];
        // ~200 KiB of records over 64 KiB test segments, then overwrite 9 in 10 objects.
        for i in 0..200 {
            put_small(&store, "b", key(i), data(i, 0)).await.unwrap();
        }
        for i in (0..200).filter(|i| i % 10 != 0) {
            put_small(&store, "b", key(i), data(i, 1)).await.unwrap();
        }
        let first = store.segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();

        assert!(!store.segments.ids().unwrap().contains(&first), "mostly-dead segment was not compacted");
        for i in 0..200 {
            assert_eq!(body(&store, &key(i), None).unwrap(), data(i, if i % 10 == 0 { 0 } else { 1 }), "object {i}");
        }
        let tx = store.db.begin_read().unwrap();
        let live: u64 = tx.open_table(SEGMENTS).unwrap().iter().unwrap().map(|e| e.unwrap().1.value()).sum();
        assert_eq!(live, (0..200).map(|i| segment::record_len("b", &key(i), 1000)).sum::<u64>());
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_moves_older_versions() {
        let (dir, store) = temp_store();
        store.write(|tx| create_bucket(tx, "b")).await.unwrap();
        store.write(|tx| set_versioning(tx, "b", Versioning::Enabled)).await.unwrap();
        let key = |i: u32| format!("k{i:03}");
        // Two versions per key; then delete the older version of 9 in 10 keys, leaving the
        // first segments mostly garbage but still holding the surviving older versions.
        let mut first_versions = Vec::new();
        for i in 0..150 {
            first_versions.push(put_small(&store, "b", key(i), vec![i as u8; 1000]).await.unwrap().unwrap());
        }
        for i in 0..150 {
            put_small(&store, "b", key(i), vec![i as u8 + 1; 1000]).await.unwrap();
        }
        for i in (0..150).filter(|i| i % 10 != 0) {
            let (k, v, seq) = (key(i), VersionRef::parse(&first_versions[i as usize]).unwrap(), store.next_seq());
            store.write(move |tx| delete(tx, "b", &k, Some(v), seq, &Expect::default())).await.unwrap();
        }
        let first = store.segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();

        assert!(!store.segments.ids().unwrap().contains(&first), "mostly-dead segment was not compacted");
        for i in (0..150).step_by(10) {
            assert_eq!(body(&store, &key(i), Some(&first_versions[i as usize])).unwrap(), vec![i as u8; 1000], "older version of {i}");
            assert_eq!(body(&store, &key(i), None).unwrap(), vec![i as u8 + 1; 1000], "newest version of {i}");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn versioning_lifecycle() {
        let (dir, store) = temp_store();
        store.write(|tx| create_bucket(tx, "b")).await.unwrap();
        assert_eq!(put_small(&store, "b", "k".into(), b"v0".to_vec()).await.unwrap(), None);
        store.write(|tx| set_versioning(tx, "b", Versioning::Enabled)).await.unwrap();
        let v1 = put_small(&store, "b", "k".into(), b"v1".to_vec()).await.unwrap().unwrap();
        let v2 = put_small(&store, "b", "k".into(), b"v2".to_vec()).await.unwrap().unwrap();
        assert_eq!(body(&store, "k", None).unwrap(), b"v2");
        assert_eq!(body(&store, "k", Some(&v1)).unwrap(), b"v1");
        assert_eq!(body(&store, "k", Some("null")).unwrap(), b"v0", "pre-versioning object survives as the null version");

        let seq = store.next_seq();
        let marker = store.write(move |tx| delete(tx, "b", "k", None, seq, &Expect::default())).await.unwrap();
        assert!(marker.delete_marker);
        assert!(store.get("b", "k", None, false).is_err());
        assert!(store.list("b", "", None, "", 10).unwrap().objects.is_empty());
        let ids = |l: VersionListing| -> Vec<(String, bool)> {
            l.entries
                .into_iter()
                .map(|e| match e {
                    VersionEntry::Version { meta, latest, .. } => (meta.version_id(), latest),
                    VersionEntry::Prefix(p) => (p, false),
                })
                .collect()
        };
        let all = ids(store.list_versions("b", "", None, "", None, 10).unwrap());
        let marker_id = marker.version_id.unwrap();
        assert_eq!(all, [(marker_id.clone(), true), (v2.clone(), false), (v1.clone(), false), ("null".into(), false)]);
        let page = store.list_versions("b", "", None, "k", Some(VersionRef::parse(&v2).unwrap()), 10).unwrap();
        assert_eq!(ids(page), [(v1.clone(), false), ("null".into(), false)]);

        let seq = store.next_seq();
        let m = VersionRef::parse(&marker_id).unwrap();
        store.write(move |tx| delete(tx, "b", "k", Some(m), seq, &Expect::default())).await.unwrap();
        assert_eq!(body(&store, "k", None).unwrap(), b"v2");

        store.write(|tx| set_versioning(tx, "b", Versioning::Suspended)).await.unwrap();
        assert_eq!(put_small(&store, "b", "k".into(), b"s1".to_vec()).await.unwrap(), None, "suspended buckets report no version id");
        let all = ids(store.list_versions("b", "", None, "", None, 10).unwrap());
        assert_eq!(all, [("null".into(), true), (v2.clone(), false), (v1, false)]);
        assert_eq!(body(&store, "k", Some("null")).unwrap(), b"s1");
        fs::remove_dir_all(dir).unwrap();
    }
}
