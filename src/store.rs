//! Storage engine: a redb database holds buckets, object metadata and multipart state. Bodies of
//! objects up to `INLINE_MAX` bytes are packed into append-only segment files; larger bodies live
//! in immutable blob files.
//!
//! Layout of the data directory:
//!   meta.redb            all metadata
//!   segments/<id>.seg    small object bodies, see `segment.rs`
//!   blobs/<xx>/<id>      one file per large object or multipart part, `xx` = low byte of id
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
    sync::{Arc, Mutex},
    time::Duration,
};

use md5::{Digest, Md5};
use redb::{Builder, Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::{mpsc, oneshot};

use crate::{
    s3::{S3Error, unix_ms},
    segment::{self, Loc, Segments, Writer},
};

/// Bump when the encoding of any table changes; `open` refuses versions it does not know.
const FORMAT_VERSION: u32 = 2;
pub const INLINE_MAX: usize = 128 << 10;
const MIN_PART: u64 = 5 << 20;
const MAX_BATCH: usize = 1024;
const COMPACT_EVERY: Duration = Duration::from_secs(10);
/// Compaction copies this many bytes of live records per round of commits.
const COMPACT_CHUNK: usize = 8 << 20;

const META: TableDefinition<&str, u32> = TableDefinition::new("meta");
/// bucket -> creation time (unix ms)
const BUCKETS: TableDefinition<&str, i64> = TableDefinition::new("buckets");
/// (bucket, key) -> ObjectMeta
const OBJECTS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("objects");
/// segment id -> bytes of records still referenced by objects
const SEGMENTS: TableDefinition<u64, u64> = TableDefinition::new("segments");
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
    pub data: Data,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Data {
    /// A record in a segment file; its MD5 is the object's ETag.
    Segment(Loc),
    /// Concatenated in order to form the body.
    Blobs(Vec<Blob>),
}

impl ObjectMeta {
    pub fn blobs(&self) -> &[Blob] {
        match &self.data {
            Data::Blobs(b) => b,
            Data::Segment(_) => &[],
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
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
    segments: Arc<Segments>,
    jobs: mpsc::UnboundedSender<Box<dyn Job>>,
    compacting: Arc<Mutex<()>>,
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, S3Error> {
    Ok(postcard::to_allocvec(v)?)
}

fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, S3Error> {
    Ok(postcard::from_bytes(b)?)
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

impl Store {
    /// Opens or creates a data directory. `cache_bytes` bounds the metadata page cache.
    pub fn open(dir: &Path, cache_bytes: usize) -> Result<Store, Box<dyn Error>> {
        for i in 0..=255u8 {
            fs::create_dir_all(dir.join("blobs").join(format!("{i:02x}")))?;
        }
        let db = Builder::new().set_cache_size(cache_bytes).create(dir.join("meta.redb"))?;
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
            tx.open_table(SEGMENTS)?;
            tx.open_table(UPLOADS)?;
            tx.open_table(PARTS)?;
        }
        tx.commit()?;
        let db = Arc::new(db);
        let segments = Arc::new(Segments::open(dir.join("segments"))?);
        let writer = segments.writer()?;
        let (jobs, queue) = mpsc::unbounded_channel();
        let committer_db = db.clone();
        std::thread::Builder::new().name("committer".into()).spawn(move || committer(&committer_db, writer, queue))?;
        let store = Store { db, dir: dir.to_owned(), segments, jobs, compacting: Arc::default() };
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

    /// Object metadata and, if requested, the body of a segment-stored object, verified against its ETag.
    pub fn get(&self, bucket: &str, key: &str, with_data: bool) -> Result<(ObjectMeta, Option<Vec<u8>>), S3Error> {
        // Compaction can move the body and delete its segment between our metadata read and body
        // read; a fresh snapshot then has the new location.
        for _ in 0..3 {
            let tx = self.db.begin_read()?;
            let objs = tx.open_table(OBJECTS)?;
            let Some(g) = objs.get((bucket, key))? else {
                return Err(match tx.open_table(BUCKETS)?.get(bucket)? {
                    Some(_) => S3Error::no_such_key(),
                    None => S3Error::no_such_bucket(),
                });
            };
            let meta: ObjectMeta = decode(g.value())?;
            let Data::Segment(loc) = meta.data else { return Ok((meta, None)) };
            if !with_data {
                return Ok((meta, None));
            }
            match self.segments.read_body(loc, bucket, key, meta.size) {
                Ok(body) => {
                    check_body(bucket, key, &meta, &body)?;
                    return Ok((meta, Some(body)));
                }
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(S3Error::internal(format!("{bucket}/{key}: segment kept moving during the read")))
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

    pub fn check_upload(&self, id: &str, bucket: &str, key: &str) -> Result<(), S3Error> {
        let tx = self.db.begin_read()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key).map(drop)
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
            let current = match tx.open_table(OBJECTS)?.get((rec.bucket.as_str(), rec.key.as_str()))? {
                Some(g) => decode::<ObjectMeta>(g.value())?,
                None => return Ok(()),
            };
            if current.data != Data::Segment(old) {
                return Ok(()); // overwritten or deleted: garbage
            }
            // Refuse to propagate a corrupt body; the segment stays until someone looks at it.
            check_body(&rec.bucket, &rec.key, &current, &rec.body)?;
            pending_bytes += rec.body.len();
            let record = segment::encode(&rec.bucket, &rec.key, rec.version, &rec.body);
            let (bucket, key) = (rec.bucket, rec.key);
            pending.push(self.submit(Some(record), move |tx, new| relocate(tx, &bucket, &key, old, new.expect("record job")))?);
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

fn require_bucket(tx: &WriteTransaction, bucket: &str) -> Result<(), S3Error> {
    match tx.open_table(BUCKETS)?.get(bucket)? {
        Some(_) => Ok(()),
        None => Err(S3Error::no_such_bucket()),
    }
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

/// Writes an object's metadata and returns the blobs of the version it replaced.
fn replace(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<Vec<Blob>, S3Error> {
    let old = match tx.open_table(OBJECTS)?.insert((bucket, key), encode(meta)?.as_slice())? {
        Some(g) => Some(decode::<ObjectMeta>(g.value())?),
        None => None,
    };
    count_live(tx, bucket, key, meta, true)?;
    let Some(old) = old else { return Ok(Vec::new()) };
    count_live(tx, bucket, key, &old, false)?;
    Ok(old.blobs().to_vec())
}

/// Points an object at the copy of its record that compaction wrote, if it still uses the old one.
fn relocate(tx: &WriteTransaction, bucket: &str, key: &str, old: Loc, new: Loc) -> Result<(), S3Error> {
    let current = match tx.open_table(OBJECTS)?.get((bucket, key))? {
        Some(g) => decode::<ObjectMeta>(g.value())?,
        None => return Ok(()),
    };
    if current.data == Data::Segment(old) {
        replace(tx, bucket, key, &ObjectMeta { data: Data::Segment(new), ..current })?;
    }
    Ok(())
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
    t.insert(bucket, unix_ms())?;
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

/// Returns the blobs of the replaced version, which the caller should remove.
pub fn put(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<Vec<Blob>, S3Error> {
    require_bucket(tx, bucket)?;
    replace(tx, bucket, key, meta)
}

/// Deletes the keys that exist; returns their blobs.
pub fn delete(tx: &WriteTransaction, bucket: &str, keys: &[String]) -> Result<Vec<Blob>, S3Error> {
    require_bucket(tx, bucket)?;
    let mut garbage = Vec::new();
    for key in keys {
        let old = match tx.open_table(OBJECTS)?.remove((bucket, key.as_str()))? {
            Some(g) => decode::<ObjectMeta>(g.value())?,
            None => continue,
        };
        count_live(tx, bucket, key, &old, false)?;
        garbage.extend_from_slice(old.blobs());
    }
    Ok(garbage)
}

pub fn create_upload(tx: &WriteTransaction, bucket: &str, key: &str, headers: Vec<(String, String)>) -> Result<String, S3Error> {
    require_bucket(tx, bucket)?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    let up = Upload { bucket: bucket.to_owned(), key: key.to_owned(), headers };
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

/// Turns the chosen parts into an object without copying data: the object references the
/// part blobs directly. Returns the new metadata and the blobs no longer referenced.
pub fn complete_upload(tx: &WriteTransaction, id: &str, bucket: &str, key: &str, chosen: &[(u32, String)]) -> Result<(ObjectMeta, Vec<Blob>), S3Error> {
    if chosen.is_empty() {
        return Err(S3Error::malformed_xml());
    }
    let up = upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
    require_bucket(tx, bucket)?;
    let mut parts = parts(tx, id)?;
    let part_numbers: Vec<u32> = parts.keys().copied().collect();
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
        data: Data::Blobs(blobs),
    };
    remove_upload(tx, id, part_numbers.into_iter())?;
    let mut garbage: Vec<Blob> = parts.into_values().map(|p| p.blob).collect();
    garbage.extend(replace(tx, bucket, key, &meta)?);
    Ok((meta, garbage))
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

    async fn put_small(store: &Store, bucket: &'static str, key: String, body: Vec<u8>) -> Result<Vec<Blob>, S3Error> {
        let meta = ObjectMeta { size: body.len() as u64, etag: hex::encode(Md5::digest(&body)), mtime: 0, headers: vec![], data: Data::Blobs(vec![]) };
        let record = segment::encode(bucket, &key, 0, &body);
        store.write_record(record, move |tx, loc| put(tx, bucket, &key, &ObjectMeta { data: Data::Segment(loc), ..meta })).await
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
        assert_eq!(store.get("b", "k001", true).unwrap().1.as_deref(), Some(&b"x"[..]));
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_reclaims_overwritten_records() {
        let (dir, store) = temp_store();
        store.write(|tx| create_bucket(tx, "b")).await.unwrap();
        let key = |i: u32| format!("k{i:03}");
        let body = |i: u32, generation: u32| vec![(i + generation) as u8; 1000];
        // ~200 KiB of records over 64 KiB test segments, then overwrite 9 in 10 objects.
        for i in 0..200 {
            put_small(&store, "b", key(i), body(i, 0)).await.unwrap();
        }
        for i in (0..200).filter(|i| i % 10 != 0) {
            put_small(&store, "b", key(i), body(i, 1)).await.unwrap();
        }
        let first = store.segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();

        assert!(!store.segments.ids().unwrap().contains(&first), "mostly-dead segment was not compacted");
        for i in 0..200 {
            let got = store.get("b", &key(i), true).unwrap().1.unwrap();
            assert_eq!(got, body(i, if i % 10 == 0 { 0 } else { 1 }), "object {i}");
        }
        let tx = store.db.begin_read().unwrap();
        let live: u64 = tx.open_table(SEGMENTS).unwrap().iter().unwrap().map(|e| e.unwrap().1.value()).sum();
        assert_eq!(live, (0..200).map(|i| segment::record_len("b", &key(i), 1000)).sum::<u64>());
        fs::remove_dir_all(dir).unwrap();
    }
}
