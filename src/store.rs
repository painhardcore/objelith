//! Storage engine: a redb database holds buckets, object metadata and multipart state. Bodies of
//! objects up to `INLINE_MAX` bytes are packed into append-only segment files; larger bodies are
//! erasure-coded blobs (see `erasure.rs`).
//!
//! Layout of each disk:
//!   meta.redb            all metadata
//!   segments/<id>.seg    small object bodies, see `segment.rs`
//!   blobs/<xx>/<id>      one shard of each large object or multipart part, `xx` = low byte of id
//!
//! Disks: every disk holds the same metadata and segments. The committer logs and applies each
//! batch on every online disk, in parallel; a disk that fails drops out of the metadata, and writes
//! stop while fewer than a write quorum remain. A local disk that comes back (see
//! `Disks::probe`) holds shards again, and the healer copies a current disk's metadata onto it
//! (see `Store::refresh_meta`). At startup a disk whose log ends early (it missed writes while
//! offline, or is new) gets a copy of the most complete disk's metadata. Either way the healer
//! then checks every blob's shards.
//!
//! Versions: every write gets a sequence number (`seq`) that orders versions and identifies them.
//! The newest version of a key (possibly a delete marker) lives in OBJECTS, so plain reads and
//! listings need one lookup; older versions live in VERSIONS, newest first. A key has entries in
//! VERSIONS only if it has one in OBJECTS.
//!
//! Writes: every metadata change is an [`Op`], logged in the active segment before it is applied.
//! A single committer thread takes every op queued during the previous commit, appends their
//! records with one fsync, and applies them in one redb transaction that commits without an
//! fsync of its own. About once a second, and before compaction deletes a segment, a commit is
//! made durable and records the log position it covers (the checkpoint). On startup the ops
//! logged after the checkpoint are applied again; ops are deterministic, so this reproduces the
//! state the crash lost. Blob files are made durable before the op that references them is
//! logged, so committed metadata never points at missing data. A crash can leave unreferenced
//! bytes behind: segment garbage is reclaimed by compaction, blob files by the healer.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    error::Error,
    fs,
    io::ErrorKind,
    path::Path,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use crate::md5::Md5;
use redb::{Builder, Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, WriteTransaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::oneshot;

use crate::consensus::Input;

use crate::{
    batch,
    access::Acl,
    codec,
    checksum::{Algo, Checksum},
    cors,
    erasure::Disks,
    lifecycle,
    metrics::METRICS,
    notify::{self, Source, Written},
    replicate,
    policy::{Policy, PublicBlock},
    s3::{S3Error, unix_ms},
    threads,
    sse::{self, Sse},
    segment::{self, Loc, Segments, Writer},
};

/// The storage format, frozen at 1: see docs/src/content/docs/reference/storage-format.md. Records grow without a bump (see
/// `codec.rs`); a change that needs one comes with code in `open` that upgrades older disks,
/// and scripts/upgrade-test.sh checks that data an older build wrote still opens and reads.
/// `open` refuses versions it does not know.
const FORMAT_VERSION: u64 = 1;
pub const INLINE_MAX: usize = 128 << 10;
const MIN_PART: u64 = 5 << 20;
const MAX_BATCH: usize = 1024;
const LAST_SCRUB: &str = "last-scrub";
const MIB: f64 = (1 << 20) as f64;
const COMPACT_EVERY: Duration = Duration::from_secs(10);
/// How often the healer probes failed local disks and looks for writes that missed a disk now
/// back.
const MISSED_EVERY: Duration = Duration::from_secs(5);
const REFRESH_RETRY: Duration = Duration::from_secs(60);

/// How long a shard file no metadata references must have gone unwritten before the healer
/// removes it, as well as a temporary one. A write adds to temporary files block by block, and
/// makes them durable under their final names before it logs the record that references them.
/// So an old shard file nothing references is of a deleted blob, one whose shards a disk missed
/// removing while offline, or a write that died after its last rename; an old temporary file is
/// of a write that died or stalled for an hour, which then fails.
const ORPHAN_AGE: Duration = Duration::from_secs(3600);
/// Default seconds a removed blob's shards stay (`OBJELITH_REMOVE_GRACE_SECS`), and another
/// grace each time a read that chose the blob before still streams it, on any node. Zero removes
/// them at once.
pub const REMOVE_GRACE: u64 = 300;
/// Compaction copies at most this many bytes or records of live data per commit round, paced so
/// it does not stall the Raft thread or saturate CPU on busy nodes.
const COMPACT_CHUNK: usize = 512 << 10;
const COMPACT_OPS: usize = 32;
#[cfg(not(test))]
const COMPACT_MIBPS: f64 = 32.0;
/// How much logged work a crash can make startup replay.
#[cfg(not(test))]
const CHECKPOINT_EVERY: Duration = Duration::from_secs(1);
/// Tests checkpoint only when compaction forces it, so they can capture states that need replay.
#[cfg(test)]
const CHECKPOINT_EVERY: Duration = Duration::from_secs(3600);

/// "format" -> FORMAT_VERSION, "seq" -> highest sequence number used,
/// "checkpoint_seg"/"checkpoint_offset" -> where replay starts, "ops" -> ops applied ever,
/// which tells how complete a disk's copy is, "events" -> event records ever queued
const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
/// META keys of pools being emptied: this, then the pool's tag in hex.
const DRAIN: &str = "drain-";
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
/// (bucket, key, upload id)
const UPLOAD_KEYS: TableDefinition<(&str, &str, &str), ()> = TableDefinition::new("upload_keys");
/// (upload id, part number) -> Part
const PARTS: TableDefinition<(&str, u32), &[u8]> = TableDefinition::new("parts");
/// (webhook ARN, number) -> event record to deliver
const EVENTS: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("events");
/// user id -> IamUser added through the admin API
const IAM_USERS: TableDefinition<&str, &[u8]> = TableDefinition::new("iam_users");
/// policy name -> IAM policy document, as sent
const IAM_POLICIES: TableDefinition<&str, &str> = TableDefinition::new("iam_policies");
/// group name -> IamGroup
const IAM_GROUPS: TableDefinition<&str, &[u8]> = TableDefinition::new("iam_groups");
/// setting name, such as OBJELITH_REMOTE_ENDPOINT_<ID> -> value: remotes, tiers and event targets
/// added through the admin API, read like the environment's settings
const SETTINGS: TableDefinition<&str, &str> = TableDefinition::new("settings");
/// The setting naming the remote this site mirrors its buckets, users and policies to; see
/// `site.rs`. Stored only, never from the environment, so every node applies it alike.
pub const SITE: &str = "OBJELITH_SITE";
/// The users, policies and groups last taken in from the peer site; see `site.rs`.
pub const SITE_SYNCED: &str = "OBJELITH_SITE_SYNCED";
/// Set once no node runs 1.0.2 or older; see `replicate::note_upgrade`. Nodes that applied the same
/// ops differently would drift apart, so until then they are applied as 1.0.2 does.
pub const PAST_1_0_2: &str = "OBJELITH_PAST_1_0_2";
/// bucket -> (bytes, object versions) its versions hold, delete markers included
const USAGE: TableDefinition<&str, (u64, u64)> = TableDefinition::new("usage");
/// bucket -> its website configuration, if it has one; apart from `buckets` to keep that
/// table's format
const WEBSITES: TableDefinition<&str, &[u8]> = TableDefinition::new("websites");
/// (target ARN, number) -> Parked: a record of `events` set aside
const PARKED: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("parked_events");
/// upload id -> id of the user who started it; apart from `uploads` to keep that table's format.
/// Uploads started anonymously, or before this table, have no entry.
const INITIATORS: TableDefinition<&str, &str> = TableDefinition::new("upload_initiators");
/// bucket -> Ownership, for buckets given ownership controls; apart from `buckets` to keep that
/// table's format.
const OWNERSHIP: TableDefinition<&str, &[u8]> = TableDefinition::new("ownership");
/// bucket -> Logging, for buckets with server access logging on; apart from `buckets` to keep
/// that table's format.
const LOGGING: TableDefinition<&str, &[u8]> = TableDefinition::new("logging");
/// id -> batch::Job.
const JOBS: TableDefinition<&str, &[u8]> = TableDefinition::new("batch_jobs");

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Logging {
    pub target: String,
    pub prefix: String,
    /// For PartitionedPrefix keys, whether their date is the records' (EventTime) rather than
    /// the delivery's; none for SimplePrefix keys.
    pub partitioned: Option<bool>,
    /// Unix ms of the last change to the configuration.
    pub changed: i64,
}

const OBJ_SHARDS: usize = 16;
const OBJ_SHARD_MAX: usize = 256;
/// Objects of more parts are not cached: with up to 10,000 parts, metadata can take a megabyte.
const OBJ_PARTS_MAX: usize = 64;

/// Cached latest object metadata with pre-formatted response header values for ETag and
/// Last-Modified, avoiding repeated date/ETag formatting on hot HEAD and GET requests.
#[derive(Clone)]
pub struct CachedObject {
    pub meta: Arc<ObjectMeta>,
    pub etag: Option<hyper::header::HeaderValue>,
    pub last_modified: hyper::header::HeaderValue,
}

impl CachedObject {
    fn from_meta(meta: Arc<ObjectMeta>) -> Self {
        let etag = crate::s3::etag_header(&meta.etag).ok();
        let last_modified = crate::s3::http_date_header(meta.mtime);
        CachedObject { meta, etag, last_modified }
    }
}

struct ObjectShard {
    epoch: AtomicU64,
    map: std::sync::RwLock<HashMap<String, HashMap<String, CachedObject>>>,
    count: AtomicU64,
}

impl Default for ObjectShard {
    fn default() -> Self {
        ObjectShard { epoch: AtomicU64::new(0), map: std::sync::RwLock::default(), count: AtomicU64::new(0) }
    }
}

/// Sharded, bounded, linearizable cache of latest `ObjectMeta` by `(bucket, key)`.
/// Never caches object bodies: segment reads always hit disk and check their CRC32C.
struct ObjectCache {
    shards: [ObjectShard; OBJ_SHARDS],
}

impl Default for ObjectCache {
    fn default() -> Self {
        ObjectCache { shards: std::array::from_fn(|_| ObjectShard::default()) }
    }
}

enum ObjectInvalidation {
    Keys(Vec<(String, String)>),
    All,
}

impl ObjectInvalidation {
    fn push(&mut self, bucket: &str, key: &str) {
        if let ObjectInvalidation::Keys(keys) = self {
            if keys.len() >= 128 {
                *self = ObjectInvalidation::All;
            } else {
                keys.push((bucket.to_owned(), key.to_owned()));
            }
        }
    }

    fn clear_all(&mut self) {
        *self = ObjectInvalidation::All;
    }
}

impl ObjectCache {
    #[inline]
    fn shard_idx(bucket: &str, key: &str) -> usize {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in bucket.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100000001b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x100000001b3);
        for b in key.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100000001b3);
        }
        (h as usize) & (OBJ_SHARDS - 1)
    }

    #[inline]
    fn epoch(&self, bucket: &str, key: &str) -> u64 {
        self.shards[Self::shard_idx(bucket, key)].epoch.load(Ordering::Acquire)
    }

    #[inline]
    fn get(&self, bucket: &str, key: &str) -> Option<CachedObject> {
        let shard = &self.shards[Self::shard_idx(bucket, key)];
        shard.map.read().expect("object cache lock").get(bucket)?.get(key).cloned()
    }

    fn insert(&self, bucket: &str, key: &str, meta: Arc<ObjectMeta>, epoch: u64) {
        let parts = match &meta.data {
            Data::Segment(_) => 1,
            Data::Blobs(b) => b.len(),
            Data::Remote(t) => t.parts.len(),
        };
        if parts > OBJ_PARTS_MAX {
            return;
        }
        let cached = CachedObject::from_meta(meta);
        let shard = &self.shards[Self::shard_idx(bucket, key)];
        let mut map = shard.map.write().expect("object cache lock");
        if shard.epoch.load(Ordering::Acquire) != epoch {
            return;
        }
        if shard.count.load(Ordering::Relaxed) >= OBJ_SHARD_MAX as u64 {
            map.clear();
            shard.count.store(0, Ordering::Relaxed);
        }
        let bucket_map = match map.get_mut(bucket) {
            Some(m) => m,
            None => map.entry(bucket.to_owned()).or_default(),
        };
        if bucket_map.insert(key.to_owned(), cached).is_none() {
            shard.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn apply_invalidation(&self, inv: ObjectInvalidation) {
        match inv {
            ObjectInvalidation::All => {
                for shard in &self.shards {
                    let mut map = shard.map.write().expect("object cache lock");
                    map.clear();
                    shard.count.store(0, Ordering::Relaxed);
                    shard.epoch.fetch_add(1, Ordering::Release);
                }
            }
            ObjectInvalidation::Keys(keys) => {
                for (bucket, key) in keys {
                    let shard = &self.shards[Self::shard_idx(&bucket, &key)];
                    let mut map = shard.map.write().expect("object cache lock");
                    if let Some(bm) = map.get_mut(&bucket)
                        && bm.remove(&key).is_some()
                    {
                        shard.count.fetch_sub(1, Ordering::Relaxed);
                    }
                    shard.epoch.fetch_add(1, Ordering::Release);
                }
            }
        }
    }
}

const LIST_CACHE_MAX_BYTES: usize = 4 << 20;
const LIST_CACHE_MAX_ENTRIES: usize = 64;

/// Cache key covering every parameter that affects a `ListObjects` / `ListObjectsV2` XML response.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ListCacheKey {
    pub bucket: String,
    pub v2: bool,
    pub prefix: String,
    pub delimiter: Option<String>,
    pub marker: String,
    pub max: usize,
    pub url: bool,
    pub fetch_owner: bool,
    pub token: Option<String>,
    pub start_after: Option<String>,
    pub owner: String,
}

#[derive(Default)]
struct ListCacheState {
    global_epoch: u64,
    bucket_epochs: HashMap<String, u64>,
    entries: HashMap<ListCacheKey, (u64, u64, Bytes)>,
    total_bytes: usize,
}

/// Bounded (<= 4 MiB), per-bucket linearizable cache of rendered S3 `LIST` XML responses.
/// Invalidated atomically on any write/delete/expiration/transition in the bucket.
#[derive(Default)]
struct ListPageCache {
    state: std::sync::RwLock<ListCacheState>,
}

impl ListPageCache {
    #[inline]
    fn epoch(&self, bucket: &str) -> (u64, u64) {
        let s = self.state.read().expect("list cache lock");
        (s.global_epoch, s.bucket_epochs.get(bucket).copied().unwrap_or(0))
    }

    #[inline]
    fn get(&self, key: &ListCacheKey) -> Option<Bytes> {
        let s = self.state.read().expect("list cache lock");
        let (ge, be, body) = s.entries.get(key)?;
        let cur_be = s.bucket_epochs.get(&key.bucket).copied().unwrap_or(0);
        if *ge == s.global_epoch && *be == cur_be { Some(body.clone()) } else { None }
    }

    fn insert(&self, key: ListCacheKey, body: Bytes, epoch: (u64, u64)) {
        if body.len() > LIST_CACHE_MAX_BYTES / 2 {
            return;
        }
        let mut s = self.state.write().expect("list cache lock");
        let cur_be = s.bucket_epochs.get(&key.bucket).copied().unwrap_or(0);
        if s.global_epoch != epoch.0 || cur_be != epoch.1 {
            return;
        }
        if let Some((_, _, old)) = s.entries.remove(&key) {
            s.total_bytes = s.total_bytes.saturating_sub(old.len());
        }
        if s.entries.len() >= LIST_CACHE_MAX_ENTRIES || s.total_bytes + body.len() > LIST_CACHE_MAX_BYTES {
            s.entries.clear();
            s.total_bytes = 0;
        }
        s.total_bytes += body.len();
        s.entries.insert(key, (epoch.0, epoch.1, body));
    }

    fn invalidate(&self, inv: &ObjectInvalidation, buckets_changed: bool) {
        if buckets_changed || matches!(inv, ObjectInvalidation::All) {
            let mut s = self.state.write().expect("list cache lock");
            s.global_epoch = s.global_epoch.wrapping_add(1);
            s.entries.clear();
            s.total_bytes = 0;
            return;
        }
        let ObjectInvalidation::Keys(keys) = inv else { return };
        if keys.is_empty() {
            return;
        }
        let mut s = self.state.write().expect("list cache lock");
        let mut seen = Vec::<&str>::new();
        for (bucket, _) in keys {
            if seen.contains(&bucket.as_str()) {
                continue;
            }
            seen.push(bucket.as_str());
            if let Some(ep) = s.bucket_epochs.get_mut(bucket) {
                *ep = ep.wrapping_add(1);
            } else {
                s.bucket_epochs.insert(bucket.clone(), 1);
            }
        }
        if !s.entries.is_empty() {
            let mut removed = 0usize;
            s.entries.retain(|k, (_, _, b)| {
                if seen.contains(&k.bucket.as_str()) {
                    removed += b.len();
                    false
                } else {
                    true
                }
            });
            s.total_bytes = s.total_bytes.saturating_sub(removed);
        }
    }
}

/// The configuration and ownership of the buckets requests asked for, each until it changes.
#[derive(Default)]
struct BucketCache(std::sync::RwLock<CachedBuckets>);

#[derive(Default)]
struct CachedBuckets {
    /// Counts applied changes, so a read from before one is not cached after it.
    epoch: u64,
    map: HashMap<String, CachedBucket>,
}

type CachedBucket = (Arc<BucketMeta>, Option<Ownership>);

#[derive(Default)]
struct BucketInvalidation {
    names: Vec<String>,
    all: bool,
}

impl BucketInvalidation {
    fn note(&mut self, op: &Op) {
        match op {
            Op::CreateBucket { bucket, .. } | Op::CreateBucketOwned { bucket, .. } | Op::DeleteBucket { bucket } | Op::UpdateBucket { bucket, .. } => self.names.push(bucket.clone()),
            // Can set SITE, which turns versioning on in every bucket.
            Op::PutSettings { .. } => self.all = true,
            _ => {}
        }
    }

    fn any(&self) -> bool {
        self.all || !self.names.is_empty()
    }
}

impl BucketCache {
    fn invalidate(&self, inv: &BucketInvalidation) {
        let mut cached = self.0.write().expect("buckets lock poisoned");
        cached.epoch += 1;
        if inv.all {
            cached.map.clear();
        }
        for name in &inv.names {
            cached.map.remove(name);
        }
    }
}

/// Every bucket's logging configuration, cached for requests and reloaded when one changes.
#[derive(Default)]
struct LogConfigs {
    /// Counts applied changes to logging configurations, on any node.
    applied: AtomicU64,
    /// The `applied` count `map` was loaded at, plus one: 0 before the first load.
    loaded: AtomicU64,
    /// Whether `map` has anything, so requests skip its lock when no bucket logs.
    any: AtomicBool,
    map: std::sync::RwLock<HashMap<String, Logging>>,
}

/// A bucket's object ownership setting. Under BucketOwnerEnforced and BucketOwnerPreferred the
/// bucket owner owns every object, and under BucketOwnerEnforced ACLs are also off. Under
/// ObjectWriter, an object written by another account than the bucket owner's is that
/// account's ([`ObjectMeta::owner`]).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Ownership {
    BucketOwnerEnforced,
    BucketOwnerPreferred,
    ObjectWriter,
}

impl Ownership {
    pub fn name(self) -> &'static str {
        match self {
            Ownership::BucketOwnerEnforced => "BucketOwnerEnforced",
            Ownership::BucketOwnerPreferred => "BucketOwnerPreferred",
            Ownership::ObjectWriter => "ObjectWriter",
        }
    }

    pub fn parse(s: &str) -> Result<Ownership, S3Error> {
        match s {
            "BucketOwnerEnforced" => Ok(Ownership::BucketOwnerEnforced),
            "BucketOwnerPreferred" => Ok(Ownership::BucketOwnerPreferred),
            "ObjectWriter" => Ok(Ownership::ObjectWriter),
            _ => Err(S3Error::invalid_argument("Invalid object ownership")),
        }
    }
}

/// Refuses BucketOwnerEnforced for a bucket whose ACL grants anything beyond its owner's full
/// control, as S3 does.
fn check_ownership(ownership: Option<Ownership>, acl: Option<&Acl>, owner: &str) -> Result<(), S3Error> {
    if ownership == Some(Ownership::BucketOwnerEnforced) && acl.is_some_and(|a| *a != crate::access::default_acl(owner)) {
        return Err(S3Error::new(
            hyper::StatusCode::BAD_REQUEST,
            "InvalidBucketAclWithObjectOwnership",
            "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting",
        ));
    }
    Ok(())
}

/// A queued event record or replication job set aside after its target refused it again and
/// again; see [`notify::PARK_AFTER`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Parked {
    #[serde(with = "serde_bytes")]
    pub record: Vec<u8>,
    pub attempts: u32,
    pub error: String,
    /// When it was set aside, in Unix milliseconds.
    pub at: i64,
}

/// Each bucket's default encryption; versions and bytes per encryption and key id.
pub type EncryptionUsage = (Vec<(String, sse::Mode)>, BTreeMap<(String, Option<String>), (u64, u64)>);
pub type QueueStatus = (BTreeMap<String, u64>, BTreeMap<String, u64>, Vec<(String, u64, Parked)>);

pub type Named = (String, String);

/// What the admin API stored: users, policies (name, document) and groups.
#[derive(Serialize, Deserialize, Default)]
pub struct Iam {
    pub users: Vec<IamUser>,
    pub policies: Vec<Named>,
    pub groups: Vec<IamGroup>,
}

/// A user added through the admin API.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct IamUser {
    pub id: String,
    pub email: Option<String>,
    pub access_key: String,
    pub secret_key: String,
    pub policies: Vec<String>,
    /// More keys that act as this user, such as one per application, each revocable alone.
    #[serde(default)]
    pub keys: Vec<AccessKey>,
    /// Turned off: none of its keys work, but it keeps them, its policies and its groups.
    #[serde(default)]
    pub disabled: bool,
    /// Requests per second its own access key may make to the cluster.
    #[serde(default)]
    pub rate: Option<u32>,
    #[serde(default)]
    pub limits: crate::rate::Limits,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct AccessKey {
    pub access_key: String,
    pub secret_key: String,
    pub name: String,
    pub created: i64,
    /// When it stops working, in Unix milliseconds; None for never.
    #[serde(default)]
    pub expires: Option<i64>,
    /// The only policies of its user's, own or from groups, that apply to requests it signs;
    /// None for all of them.
    #[serde(default)]
    pub policies: Option<Vec<String>>,
    /// Requests per second it may make to the cluster.
    #[serde(default)]
    pub rate: Option<u32>,
    #[serde(default)]
    pub limits: crate::rate::Limits,
}

/// Users whose members get the group's policies, on top of their own.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct IamGroup {
    pub name: String,
    pub members: Vec<String>,
    pub policies: Vec<String>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Versioning {
    Unversioned,
    Enabled,
    Suspended,
}

/// Tags, sorted by key, keys unique.
pub type Tags = Vec<(String, String)>;

#[derive(Serialize, Deserialize)]
pub struct BucketMeta {
    pub created: i64,
    pub versioning: Versioning,
    pub tags: Tags,
    /// Object lock: versions can carry retention and legal holds. Implies versioning.
    pub object_lock: bool,
    pub default_retention: Option<DefaultRetention>,
    pub lifecycle: Vec<lifecycle::Rule>,
    /// Default encryption for writes that ask for none: SSE-S3 or SSE-KMS.
    pub encryption: Option<sse::Mode>,
    pub cors: Vec<cors::Rule>,
    /// `None`: the default, owner-only ACL.
    pub acl: Option<Acl>,
    pub policy: Option<Policy>,
    pub public_block: Option<PublicBlock>,
    /// The id of the user who created the bucket.
    pub owner: String,
    pub notification: Vec<notify::Rule>,
    pub replication: Vec<replicate::Rule>,
    /// Writes that would take the bucket's usage past this many bytes are refused.
    pub quota: Option<u64>,
    #[serde(default)]
    pub versioning_exclusions: Exclusions,
    /// Requests per second the cluster serves the bucket.
    #[serde(default)]
    pub rate: Option<u32>,
    #[serde(default)]
    pub inventory: Vec<crate::inventory::Config>,
    #[serde(default)]
    pub limits: crate::rate::Limits,
}

/// Keys that versioning, while enabled, leaves out: each keeps a single null version, as under
/// suspended versioning. MinIO's `ExcludedPrefixes` and `ExcludeFolders`.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Exclusions {
    /// Key prefixes; `*` matches any run of characters.
    pub prefixes: Vec<String>,
    /// Keys ending in `/`.
    pub folders: bool,
}

impl Exclusions {
    pub fn is_empty(&self) -> bool {
        self.prefixes.is_empty() && !self.folders
    }

    fn excludes(&self, key: &str) -> bool {
        (self.folders && key.ends_with('/')) || self.prefixes.iter().any(|p| crate::policy::glob(&format!("{p}*"), key))
    }
}

impl BucketMeta {
    pub fn versioning_of(&self, key: &str) -> Versioning {
        match self.versioning {
            Versioning::Enabled if self.versioning_exclusions.excludes(key) => Versioning::Suspended,
            v => v,
        }
    }

    /// Whether versioning was ever enabled: version ids are reported then.
    pub fn versioned(&self) -> bool {
        self.versioning != Versioning::Unversioned
    }

    /// Whether writes queue event records or replication jobs.
    pub fn queues_events(&self) -> bool {
        !self.notification.is_empty() || !self.replication.is_empty()
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum LockMode {
    /// Users with the bypass permission can shorten or remove the retention.
    Governance,
    /// Nobody can shorten or remove the retention.
    Compliance,
}

/// Until when a version cannot be deleted, overwritten or have its retention weakened.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Retention {
    pub mode: LockMode,
    /// Unix milliseconds.
    pub until: i64,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Period {
    Days(u32),
    Years(u32),
}

/// The retention a lock-enabled bucket gives new versions that ask for none.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct DefaultRetention {
    pub mode: LockMode,
    pub period: Period,
}

impl DefaultRetention {
    fn from(&self, mtime: i64) -> Retention {
        // A year is 365 days; leap days only matter at the end of multi-year periods.
        let days = match self.period {
            Period::Days(d) => i64::from(d),
            Period::Years(y) => i64::from(y) * 365,
        };
        Retention { mode: self.mode, until: mtime + days * 86_400_000 }
    }
}

impl ObjectMeta {
    /// Whether deleting this version, or weakening its retention, is refused at time `now`.
    fn locked(&self, bypass_governance: bool, now: i64) -> bool {
        self.legal_hold || self.retention.as_ref().is_some_and(|r| r.until > now && (r.mode == LockMode::Compliance || !bypass_governance))
    }
}

#[derive(Serialize, Deserialize)]
pub enum BucketChange {
    /// Versioning can be enabled or suspended, never turned back off.
    Versioning(Versioning),
    /// As `Versioning`, replacing the keys it leaves out.
    VersioningExcluding(Versioning, Exclusions),
    Tags(Tags),
    /// Enables object lock, with this default retention.
    ObjectLock(Option<DefaultRetention>),
    /// Replaces the lifecycle rules; none removes the configuration.
    Lifecycle(Vec<lifecycle::Rule>),
    Encryption(Option<sse::Mode>),
    /// Replaces the CORS rules; none removes the configuration.
    Cors(Vec<cors::Rule>),
    Acl(Option<Acl>),
    Policy(Option<Policy>),
    PublicBlock(Option<PublicBlock>),
    /// Replaces the notification rules; none removes the configuration.
    Notification(Vec<notify::Rule>),
    /// Replaces the replication rules; none removes the configuration.
    Replication(Vec<replicate::Rule>),
    Quota(Option<u64>),
    Website(Option<crate::website::Website>),
    Ownership(Option<Ownership>),
    /// Server access logging; a configuration that differs only in `changed` keeps the old one.
    Logging(Option<Logging>),
    /// Requests per second the cluster serves; None for no limit.
    Rate(Option<u32>),
    /// Adds or replaces the inventory configuration of that id; a replaced one keeps when it last ran.
    PutInventory(crate::inventory::Config),
    DeleteInventory(String),
    InventoryRan { id: String, at: i64 },
    Limits { rate: Option<u32>, limits: crate::rate::Limits },
}

#[derive(Serialize, Deserialize)]
pub enum VersionChange {
    Tags(Tags),
    /// Shortening or removing an active retention needs GOVERNANCE mode and `bypass`.
    Retention { retention: Retention, bypass: bool, now: i64 },
    LegalHold(bool),
    Acl(Option<Acl>),
    /// The data key wrapped another way, if the version still has sequence number `seq` and
    /// data key `from`.
    Rewrap { seq: u64, from: Sse, to: Sse },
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
    pub tags: Tags,
    pub retention: Option<Retention>,
    pub legal_hold: bool,
    pub data: Data,
    /// The additional checksum the client sent or asked for, if any.
    pub checksum: Option<Checksum>,
    /// For multipart objects with a checksum: each part's checksum, raw, in part order.
    pub part_checksums: Vec<serde_bytes::ByteBuf>,
    /// Encrypted bodies are sealed in chunks; `size` stays the plaintext size.
    pub sse: Option<Sse>,
    /// `None`: the default, owner-only ACL.
    pub acl: Option<Acl>,
    /// The account that owns the version, when not the bucket owner: one that wrote it into a
    /// bucket whose ownership is ObjectWriter.
    #[serde(default)]
    pub owner: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Data {
    /// A record in a segment file; its MD5 is the object's ETag.
    Segment(Loc),
    /// Concatenated in order to form the body.
    Blobs(Vec<Blob>),
    /// Moved to a remote tier by a lifecycle transition.
    Remote(Box<Tiered>),
}

/// Where a tiered version's body went: the plaintext, as one object on a remote S3 server.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Tiered {
    pub class: String,
    pub remote: String,
    pub bucket: String,
    pub key: String,
    /// The lengths of the parts of a multipart upload.
    pub parts: Vec<u64>,
}

impl ObjectMeta {
    /// A new version without a body yet; the caller fills in size, etag and data.
    pub fn new(seq: u64, headers: Vec<(String, String)>) -> Self {
        ObjectMeta { seq, null_version: false, delete_marker: false, size: 0, etag: String::new(), mtime: unix_ms(), headers, tags: Vec::new(), retention: None, legal_hold: false, data: Data::Blobs(vec![]), checksum: None, part_checksums: Vec::new(), sse: None, acl: None, owner: None }
    }

    /// Bytes the body takes on disk.
    pub fn stored_len(&self) -> u64 {
        if self.sse.is_some() { sse::stored_len(self.size) } else { self.size }
    }

    pub fn blobs(&self) -> &[Blob] {
        match &self.data {
            Data::Blobs(b) => b,
            Data::Segment(_) | Data::Remote(_) => &[],
        }
    }

    pub fn part_lens(&self) -> Vec<u64> {
        match &self.data {
            Data::Remote(t) => t.parts.clone(),
            _ => self.blobs().iter().map(|b| b.len).collect(),
        }
    }

    pub fn storage_class(&self) -> &str {
        match &self.data {
            Data::Remote(t) => &t.class,
            _ => "STANDARD",
        }
    }

    /// Whether a lifecycle transition can move the body to a remote tier. Small bodies stay in
    /// segments, as S3 keeps objects under 128 KiB, and encrypted ones stay local, since the
    /// tier gets plaintext.
    pub fn tierable(&self) -> bool {
        matches!(self.data, Data::Blobs(_)) && self.sse.is_none() && !self.delete_marker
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
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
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

/// Erasure-coded on the disks; its shards carry their own checksums.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub struct Blob {
    pub id: u128,
    /// Plaintext bytes: the blob's share of the object.
    pub len: u64,
    /// Bytes stored: more than `len` when sealed, usually fewer when compressed.
    pub stored: u64,
    /// LZ4-compressed in frames; see `compress`. Never also sealed.
    pub compressed: bool,
}

#[derive(Serialize, Deserialize)]
pub struct Upload {
    pub bucket: String,
    pub key: String,
    pub headers: Vec<(String, String)>,
    pub tags: Tags,
    pub retention: Option<Retention>,
    pub legal_hold: bool,
    pub created: i64,
    /// The checksum algorithm every part carries, and whether the object gets a FULL_OBJECT
    /// checksum (CRCs only) rather than a COMPOSITE one.
    pub checksum: Option<(Algo, bool)>,
    /// The encryption of every part, and of the object.
    pub sse: Option<Sse>,
    pub acl: Option<Acl>,
    /// The completed object's [`ObjectMeta::owner`].
    #[serde(default)]
    pub owner: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct Part {
    pub blob: Blob,
    #[serde(with = "serde_bytes")]
    pub md5: [u8; 16],
    pub mtime: i64,
    pub checksum: Option<Checksum>,
}

/// Zero-copy borrowed view of an [`ObjectMeta`] entry for streaming S3 object listings directly
/// into XML without intermediate allocations.
#[derive(Debug, PartialEq, Eq)]
pub struct ListRef<'a> {
    pub delete_marker: bool,
    pub size: u64,
    pub etag: &'a str,
    pub mtime: i64,
    pub owner: Option<&'a str>,
    pub storage_class: &'a str,
}

/// One entry yielded by [`Store::list_each`].
pub enum ListItem<'a> {
    Key(&'a str, ListRef<'a>),
    Prefix(&'a str),
}

struct Mp<'a>(&'a [u8]);

impl<'a> Mp<'a> {
    #[inline]
    fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(b)
    }

    #[inline]
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }

    #[inline]
    fn u16_be(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    #[inline]
    fn u32_be(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    #[inline]
    fn u64_be(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }

    #[inline]
    fn read_array_len(&mut self) -> Option<usize> {
        match self.byte()? {
            b @ 0x90..=0x9f => Some((b & 0x0f) as usize),
            0xdc => Some(self.u16_be()? as usize),
            0xdd => Some(self.u32_be()? as usize),
            _ => None,
        }
    }

    #[inline]
    fn read_bool(&mut self) -> Option<bool> {
        match self.byte()? {
            0xc2 => Some(false),
            0xc3 => Some(true),
            _ => None,
        }
    }

    #[inline]
    fn read_u64(&mut self) -> Option<u64> {
        match self.byte()? {
            b @ 0x00..=0x7f => Some(u64::from(b)),
            0xcc => Some(u64::from(self.byte()?)),
            0xcd => Some(u64::from(self.u16_be()?)),
            0xce => Some(u64::from(self.u32_be()?)),
            0xcf => self.u64_be(),
            _ => None,
        }
    }

    #[inline]
    fn read_i64(&mut self) -> Option<i64> {
        match self.byte()? {
            b @ 0x00..=0x7f => Some(i64::from(b)),
            b @ 0xe0..=0xff => Some(i64::from(b as i8)),
            0xcc => Some(i64::from(self.byte()?)),
            0xcd => Some(i64::from(self.u16_be()?)),
            0xce => Some(i64::from(self.u32_be()?)),
            0xcf => i64::try_from(self.u64_be()?).ok(),
            0xd0 => Some(i64::from(self.byte()? as i8)),
            0xd1 => Some(i64::from(self.u16_be()? as i16)),
            0xd2 => Some(i64::from(self.u32_be()? as i32)),
            0xd3 => Some(self.u64_be()? as i64),
            _ => None,
        }
    }

    #[inline]
    fn read_str(&mut self) -> Option<&'a str> {
        let len = match self.byte()? {
            b @ 0xa0..=0xbf => (b & 0x1f) as usize,
            0xd9 => self.byte()? as usize,
            0xda => self.u16_be()? as usize,
            0xdb => self.u32_be()? as usize,
            _ => return None,
        };
        std::str::from_utf8(self.take(len)?).ok()
    }

    #[inline]
    fn read_opt_str(&mut self) -> Option<Option<&'a str>> {
        if *self.0.first()? == 0xc0 {
            self.0 = &self.0[1..];
            return Some(None);
        }
        Some(Some(self.read_str()?))
    }

    fn skip(&mut self, depth: u8) -> Option<()> {
        if depth > 16 {
            return None;
        }
        match self.byte()? {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => Some(()),
            b @ 0xa0..=0xbf => self.take((b & 0x1f) as usize).map(|_| ()),
            b @ 0x90..=0x9f => {
                for _ in 0..(b & 0x0f) {
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            b @ 0x80..=0x8f => {
                for _ in 0..(b & 0x0f) {
                    self.skip(depth + 1)?;
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            0xcc | 0xd0 => self.take(1).map(|_| ()),
            0xcd | 0xd1 | 0xd4 => self.take(2).map(|_| ()),
            0xd5 => self.take(3).map(|_| ()),
            0xca | 0xce | 0xd2 => self.take(4).map(|_| ()),
            0xd6 => self.take(5).map(|_| ()),
            0xcb | 0xcf | 0xd3 => self.take(8).map(|_| ()),
            0xd7 => self.take(9).map(|_| ()),
            0xd8 => self.take(17).map(|_| ()),
            0xc4 | 0xd9 => {
                let n = self.byte()? as usize;
                self.take(n).map(|_| ())
            }
            0xc5 | 0xda => {
                let n = self.u16_be()? as usize;
                self.take(n).map(|_| ())
            }
            0xc6 | 0xdb => {
                let n = self.u32_be()? as usize;
                self.take(n).map(|_| ())
            }
            0xc7 => {
                let n = self.byte()? as usize;
                self.take(n + 1).map(|_| ())
            }
            0xc8 => {
                let n = self.u16_be()? as usize;
                self.take(n + 1).map(|_| ())
            }
            0xc9 => {
                let n = self.u32_be()? as usize;
                self.take(n + 1).map(|_| ())
            }
            0xdc => {
                let n = self.u16_be()?;
                for _ in 0..n {
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            0xdd => {
                let n = self.u32_be()?;
                for _ in 0..n {
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            0xde => {
                let n = self.u16_be()?;
                for _ in 0..n {
                    self.skip(depth + 1)?;
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            0xdf => {
                let n = self.u32_be()?;
                for _ in 0..n {
                    self.skip(depth + 1)?;
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            0xc1 => None,
        }
    }
}

/// Fast zero-copy decoder for [`ObjectMeta`] MessagePack arrays used by `LIST`. Returns `None` on
/// any unexpected wire shape so the caller falls back to `rmp_serde`.
fn decode_list_ref<'a>(bytes: &'a [u8], need_owner: bool) -> Option<ListRef<'a>> {
    let mut mp = Mp(bytes);
    let len = mp.read_array_len()?;
    if len < 11 {
        return None;
    }
    mp.skip(0)?; // 0: seq
    mp.skip(0)?; // 1: null_version
    let delete_marker = mp.read_bool()?; // 2: delete_marker
    if delete_marker {
        return Some(ListRef { delete_marker: true, size: 0, etag: "", mtime: 0, owner: None, storage_class: "STANDARD" });
    }
    let size = mp.read_u64()?; // 3: size
    let etag = mp.read_str()?; // 4: etag
    let mtime = mp.read_i64()?; // 5: mtime
    // Fast path for the common case: empty headers ([]), empty tags ([]), retention None (nil),
    // legal_hold false (0xc2).
    if mp.0.starts_with(&[0x90, 0x90, 0xc0, 0xc2]) {
        mp.0 = &mp.0[4..];
    } else {
        mp.skip(0)?; // 6: headers
        mp.skip(0)?; // 7: tags
        mp.skip(0)?; // 8: retention
        mp.skip(0)?; // 9: legal_hold
    }
    // 10: data (Data enum encoded as 1-entry map: {"Segment": ...} | {"Blobs": ...} | {"Remote": Tiered})
    let storage_class = match mp.byte()? {
        0x81 => {
            let variant = mp.read_str()?;
            if variant == "Remote" {
                let tlen = mp.read_array_len()?;
                if tlen < 1 {
                    return None;
                }
                let class = mp.read_str()?;
                for _ in 1..tlen {
                    mp.skip(1)?;
                }
                class
            } else {
                mp.skip(1)?;
                "STANDARD"
            }
        }
        _ => return None,
    };
    let owner = if need_owner && len > 15 {
        mp.skip(0)?; // 11: checksum
        mp.skip(0)?; // 12: part_checksums
        mp.skip(0)?; // 13: sse
        mp.skip(0)?; // 14: acl
        mp.read_opt_str()? // 15: owner
    } else {
        None
    };
    Some(ListRef { delete_marker: false, size, etag, mtime, owner, storage_class })
}

/// The fields of [`ObjectMeta`] that S3 object listings return, decoded directly from the
/// stored MessagePack array while skipping headers, tags, checksums, ACLs and blob lists.
pub struct ListObject {
    pub size: u64,
    pub etag: String,
    pub mtime: i64,
    pub owner: Option<String>,
    storage_class: Option<String>,
}

impl ListObject {
    pub fn storage_class(&self) -> &str {
        self.storage_class.as_deref().unwrap_or("STANDARD")
    }
}

#[derive(Deserialize)]
struct ListTiered {
    class: String,
    #[allow(dead_code)]
    remote: serde::de::IgnoredAny,
    #[allow(dead_code)]
    bucket: serde::de::IgnoredAny,
    #[allow(dead_code)]
    key: serde::de::IgnoredAny,
    #[allow(dead_code)]
    parts: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
enum ListData {
    Segment(#[allow(dead_code)] serde::de::IgnoredAny),
    Blobs(#[allow(dead_code)] serde::de::IgnoredAny),
    Remote(ListTiered),
}

#[derive(Deserialize)]
struct ListMeta {
    #[allow(dead_code)]
    seq: serde::de::IgnoredAny,
    #[allow(dead_code)]
    null_version: serde::de::IgnoredAny,
    delete_marker: bool,
    size: u64,
    etag: String,
    mtime: i64,
    #[allow(dead_code)]
    headers: serde::de::IgnoredAny,
    #[allow(dead_code)]
    tags: serde::de::IgnoredAny,
    #[allow(dead_code)]
    retention: serde::de::IgnoredAny,
    #[allow(dead_code)]
    legal_hold: serde::de::IgnoredAny,
    data: ListData,
    #[allow(dead_code)]
    checksum: serde::de::IgnoredAny,
    #[allow(dead_code)]
    part_checksums: serde::de::IgnoredAny,
    #[allow(dead_code)]
    sse: serde::de::IgnoredAny,
    #[allow(dead_code)]
    acl: serde::de::IgnoredAny,
    #[serde(default)]
    owner: Option<String>,
}

impl From<ListMeta> for ListObject {
    fn from(m: ListMeta) -> Self {
        let storage_class = match m.data {
            ListData::Remote(t) => Some(t.class),
            ListData::Segment(_) | ListData::Blobs(_) => None,
        };
        ListObject { size: m.size, etag: m.etag, mtime: m.mtime, owner: m.owner, storage_class }
    }
}

#[derive(Default)]
pub struct Listing {
    pub objects: Vec<(String, ListObject)>,
    pub prefixes: Vec<String>,
    pub truncated: bool,
    /// Last key or common prefix returned; resume after it.
    pub last: Option<String>,
}

pub enum VersionEntry {
    Version { key: String, meta: Box<ObjectMeta>, latest: bool },
    Prefix(String),
}

#[derive(Default)]
pub struct VersionListing {
    pub entries: Vec<VersionEntry>,
    pub truncated: bool,
}

/// Conditions on the version a write replaces or deletes. They are checked inside the write
/// transaction, so a conditional write is atomic.
#[derive(Serialize, Deserialize, Default, Clone, Debug)]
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

pub struct LatestVersion {
    pub key: String,
    pub version_id: String,
    pub delete_marker: bool,
}

pub struct Deleted {
    /// A conditional delete found nothing to check its conditions on, which S3 clients see as done.
    pub missing: bool,
    pub version_id: Option<String>,
    pub delete_marker: bool,
    pub garbage: Vec<Blob>,
    pub seq: u64,
}

/// One disk's copy of the metadata.
struct Replica {
    db: Database,
    segments: Arc<Segments>,
}

impl Replica {
    /// Opens a disk's metadata and replays its log, checkpointing at `start`, where the next
    /// segment begins. Returns the replica, how many ops it has applied ever, and the blobs the
    /// replayed ops stopped referencing.
    fn open(dir: &Path, cache_bytes: usize, start: Loc) -> Result<(Replica, u64, Vec<Blob>), Box<dyn Error>> {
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
            tx.open_table(VERSIONS)?;
            tx.open_table(SEGMENTS)?;
            tx.open_table(UPLOADS)?;
            tx.open_table(PARTS)?;
            tx.open_table(EVENTS)?;
            tx.open_table(IAM_USERS)?;
            tx.open_table(IAM_POLICIES)?;
            tx.open_table(IAM_GROUPS)?;
            tx.open_table(SETTINGS)?;
            tx.open_table(USAGE)?;
            tx.open_table(WEBSITES)?;
            tx.open_table(PARKED)?;
            tx.open_table(INITIATORS)?;
            tx.open_table(OWNERSHIP)?;
            tx.open_table(LOGGING)?;
            tx.open_table(JOBS)?;
        };
        let unindexed = tx.open_table(UPLOAD_KEYS)?.len()? != tx.open_table(UPLOADS)?.len()?;
        if unindexed {
            tx.delete_table(UPLOAD_KEYS)?;
            let mut keys = tx.open_table(UPLOAD_KEYS)?;
            for e in tx.open_table(UPLOADS)?.iter()? {
                let (id, up) = e?;
                let up: Upload = decode(up.value()).map_err(|e| e.message)?;
                keys.insert((up.bucket.as_str(), up.key.as_str(), id.value()), ())?;
            }
        }
        tx.commit()?;
        let segments = Arc::new(Segments::open(dir.join("segments"))?);
        let garbage = replay(&db, &segments, start).map_err(|e| format!("replaying the log: {e}"))?;
        let ops = db.begin_read()?.open_table(META)?.get("ops")?.map_or(0, |g| g.value());
        Ok((Replica { db, segments }, ops, garbage))
    }
}

/// Replaces `to`'s metadata with a copy of `from`'s. Neither may be open. The database goes
/// last, so a crash midway leaves `to` looking empty, and it is copied again.
pub(crate) fn copy_meta(from: &Path, to: &Path) -> std::io::Result<()> {
    clear_meta(to)?;
    let segs = to.join("segments");
    fs::create_dir_all(&segs)?;
    let copy = |from: &Path, to: &Path| -> std::io::Result<()> {
        fs::copy(from, to)?;
        fs::File::open(to)?.sync_data()
    };
    for e in fs::read_dir(from.join("segments"))? {
        let e = e?;
        copy(&e.path(), &segs.join(e.file_name()))?;
    }
    fs::File::open(&segs)?.sync_all()?;
    copy(&from.join("meta.redb"), &to.join("meta.redb"))?;
    fs::File::open(to)?.sync_all()
}

fn clear_meta(dir: &Path) -> std::io::Result<()> {
    for gone in [fs::remove_file(dir.join("meta.redb")), fs::remove_dir_all(dir.join("segments"))] {
        match gone {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// Writes `r`'s metadata as of one read transaction into `to`, laid out like a disk (`meta.redb`,
/// and the segments its rows reference), while writes go on. Returns the Raft entry the copy
/// went through. `to` only stages the copy for sending: nothing in it is made durable but the
/// database, which redb commits that way.
fn write_snapshot(r: &Replica, to: &Path) -> Result<u64, S3Error> {
    let src = r.db.begin_read()?;
    // Open every segment the copy references now: compaction deletes a segment only after its
    // rows moved, and an open file stays readable after that.
    // One that goes between `begin_read` and here fails the snapshot, which the leader
    // retries; hold off compaction for these few milliseconds if that ever shows.
    let mut segs = Vec::new();
    for e in src.open_table(SEGMENTS)?.iter()? {
        let (seg, live) = e?;
        if live.value() > 0 {
            segs.push((seg.value(), fs::File::open(r.segments.path(seg.value()))?));
        }
    }
    let to_segs = Segments::open(to.join("segments"))?;
    let db = Database::create(to.join("meta.redb")).map_err(|e| S3Error::internal(e.to_string()))?;
    let tx = db.begin_write()?;
    copy_tables(&src, &tx)?;
    // The copy reflects every op logged before the read and none after it, though the segments
    // may hold some of those: replay must start past them all.
    set_checkpoint(&tx, Loc { seg: segs.last().map_or(0, |s| s.0 + 1), offset: 0 })?;
    // The Raft entry whose `Op::Applied` the read saw, committed with the ops it ends.
    let index = src.open_table(META)?.get("raft_index")?.map_or(0, |g| g.value());
    tx.commit()?;
    drop(src); // frees the pages writes since replaced
    for (seg, mut f) in segs {
        // The active segment may have grown past the read, even to a torn record: the checkpoint
        // keeps replay off it.
        std::io::copy(&mut f, &mut fs::File::create(to_segs.path(seg))?)?;
    }
    Ok(index)
}

/// Copies every table `src` sees into the empty database `tx` writes.
fn copy_tables(src: &redb::ReadTransaction, tx: &WriteTransaction) -> Result<(), S3Error> {
    copy_table(src, tx, META)?;
    copy_table(src, tx, BUCKETS)?;
    copy_table(src, tx, OBJECTS)?;
    copy_table(src, tx, VERSIONS)?;
    copy_table(src, tx, SEGMENTS)?;
    copy_table(src, tx, UPLOADS)?;
    copy_table(src, tx, UPLOAD_KEYS)?;
    copy_table(src, tx, PARTS)?;
    copy_table(src, tx, EVENTS)?;
    copy_table(src, tx, IAM_USERS)?;
    copy_table(src, tx, IAM_POLICIES)?;
    copy_table(src, tx, IAM_GROUPS)?;
    copy_table(src, tx, SETTINGS)?;
    copy_table(src, tx, USAGE)?;
    copy_table(src, tx, WEBSITES)?;
    copy_table(src, tx, PARKED)?;
    copy_table(src, tx, INITIATORS)?;
    copy_table(src, tx, OWNERSHIP)?;
    copy_table(src, tx, LOGGING)?;
    copy_table(src, tx, JOBS)?;
    if src.list_tables()?.count() != tx.list_tables()?.count() {
        return Err(S3Error::internal("a table is missing from the copy of the metadata"));
    }
    Ok(())
}

/// Appends to `to`'s segments, durably, what `from`'s hold between two places in the log.
fn copy_log(from: &Segments, to: &Segments, after: Loc, upto: Loc) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    for seg in from.ids()?.into_iter().filter(|s| (after.seg..=upto.seg).contains(s)) {
        let start = if seg == after.seg { after.offset } else { 0 };
        let mut src = fs::File::open(from.path(seg))?;
        let end = if seg == upto.seg { upto.offset } else { src.metadata()?.len() };
        src.seek(SeekFrom::Start(start))?;
        let mut dst = fs::OpenOptions::new().create(true).truncate(false).write(true).open(to.path(seg))?;
        dst.seek(SeekFrom::Start(start))?;
        std::io::copy(&mut src.take(end.saturating_sub(start)), &mut dst)?;
        dst.sync_data()?;
    }
    to.sync_dir()
}

fn copy_table<K: redb::Key + 'static, V: redb::Value + 'static>(from: &redb::ReadTransaction, to: &WriteTransaction, def: TableDefinition<K, V>) -> Result<(), S3Error> {
    let mut t = to.open_table(def)?;
    for e in from.open_table(def)?.iter()? {
        let (k, v) = e?;
        t.insert(k.value(), v.value())?;
    }
    Ok(())
}

/// By disk; `None` for disks offline since startup, and for one whose metadata is being copied.
type Replicas = Arc<Vec<RwLock<Option<Arc<Replica>>>>>;

/// A disk with current metadata, and the end of its log.
struct DiskLog {
    disk: usize,
    log: Writer,
    meta: Arc<Replica>,
}

#[derive(Clone)]
pub struct Store {
    replicas: Replicas,
    /// The disks writes go to. Held while a batch is applied, and while a disk joins.
    writers: Arc<Mutex<Vec<DiskLog>>>,
    cache_bytes: usize,
    /// When a disk's metadata may be refreshed next: later, after a refresh failed.
    refresh_at: Arc<Mutex<Instant>>,
    pub disks: Arc<Disks>,
    jobs: mpsc::Sender<Input>,
    compacting: Arc<Mutex<()>>,
    seq: Arc<AtomicU64>,
    /// Counts applied changes to users and policies, so every node reloads them.
    iam: Arc<AtomicU64>,
    buckets: Arc<BucketCache>,
    objects: Arc<ObjectCache>,
    list_cache: Arc<ListPageCache>,
    logs: Arc<LogConfigs>,
    /// (this node's place, the node count): version sequence numbers are unique per node.
    node: (u64, u64),
    /// Whether this node runs the cluster's background work: lifecycle rules, webhook
    /// delivery, scrubbing. Always, with one node.
    leads: Arc<AtomicBool>,
    raft_last_ran: Arc<Mutex<Instant>>,
    /// How long a removed blob's shards stay, so reads that chose it before can finish.
    grace: Duration,
    doomed: std::sync::mpsc::Sender<(Instant, u128)>,
    damaged: Arc<Mutex<DamagedSegments>>,
}

#[derive(Default)]
struct DamagedSegments {
    waiting: BTreeSet<u64>,
    done: BTreeSet<u64>,
}

struct Opened {
    store: Store,
    /// Some disk did, so it may lack shards too.
    missed_writes: bool,
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, S3Error> {
    Ok(codec::encode(v))
}

fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, S3Error> {
    Ok(codec::decode(b)?)
}

/// VERSIONS keys sort newest first.
fn vkey(seq: u64) -> u64 {
    u64::MAX - seq
}

fn drain_tags(meta: &impl ReadableTable<&'static str, u64>) -> Result<Vec<u16>, S3Error> {
    let mut out = Vec::new();
    for e in meta.range(DRAIN..)? {
        let Some(tag) = e?.0.value().strip_prefix(DRAIN).map(|t| u16::from_str_radix(t, 16)) else { break };
        out.push(tag.map_err(|e| S3Error::internal(format!("bad pool tag: {e}")))?);
    }
    Ok(out)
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

fn newest_older(versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>, bucket: &str, key: &str) -> Result<Option<ObjectMeta>, S3Error> {
    versions.range((bucket, key, 0)..=(bucket, key, u64::MAX))?.next().transpose()?.map(|(_, g)| decode(g.value())).transpose()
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

enum Item<M> {
    Key(String, M),
    Prefix(String),
}

/// Visits the newest version of each key under `prefix` after `marker` (or from it, if
/// `inclusive`), in order, rolling keys that contain `delimiter` after the prefix up into common
/// prefixes. Stops when `visit` returns false.
#[allow(clippy::too_many_arguments)]
fn walk<M: DeserializeOwned>(
    objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    bucket: &str,
    prefix: &str,
    delimiter: Option<&str>,
    marker: &str,
    inclusive: bool,
    is_delete_marker: impl Fn(&M) -> bool,
    skip_delete_markers: bool,
    mut visit: impl FnMut(Item<M>) -> Result<bool, S3Error>,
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
            let meta: M = decode(v.value())?;
            if skip_delete_markers && is_delete_marker(&meta) {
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
    /// Opens the store on a disk set, healing disks whose metadata is behind. `cache_bytes`
    /// bounds each disk's metadata page cache. Only this node's disks hold metadata; in a
    /// cluster, every node holds all of it, through Raft.
    #[cfg(test)]
    pub fn open(disks: Arc<Disks>, cache_bytes: usize) -> Result<Store, Box<dyn Error>> {
        Store::open_in(disks, cache_bytes, None, Duration::ZERO)
    }

    /// Opens the store, as one node of `cluster` if given: its metadata log then goes through
    /// Raft, and writes on any node reach every node.
    pub fn open_in(disks: Arc<Disks>, cache_bytes: usize, cluster: Option<Arc<crate::cluster::Node>>, grace: Duration) -> Result<Store, Box<dyn Error>> {
        let Opened { store, missed_writes } = Store::open_without_upkeep(disks, cache_bytes, cluster, grace)?;
        let compactor = store.clone();
        std::thread::Builder::new().name("compactor".into()).spawn(move || {
            // Fixed polling interval; trigger from the live-bytes accounting if churn outpaces it.
            loop {
                std::thread::sleep(COMPACT_EVERY);
                if let Err(e) = compactor.compact() {
                    warn!("compaction: {e}");
                }
            }
        })?;
        let (heal, damaged) = mpsc::channel();
        store.disks.set_healer(heal);
        let healer = store.clone();
        std::thread::Builder::new().name("healer".into()).spawn(move || healer.heal(missed_writes, damaged))?;
        Ok(store)
    }

    /// Without the compactor and the healer, which hold the store for good. The other threads end
    /// when it is dropped.
    fn open_without_upkeep(disks: Arc<Disks>, cache_bytes: usize, cluster: Option<Arc<crate::cluster::Node>>, grace: Duration) -> Result<Opened, Box<dyn Error>> {
        if cluster.is_some() {
            crate::consensus::install_snapshot(&disks)?;
        }
        // Every disk's log continues in a segment with the same id.
        let mut next = 1;
        let local = |d: usize| disks.local(d).expect("only local disks hold metadata");
        // In a cluster the pools' quorums count other nodes' disks, so they can hold with none
        // of this node's disks open; the node then stops with these reasons.
        let failures = std::cell::RefCell::new(Vec::new());
        let failed = |d: usize, e: &dyn std::fmt::Display| {
            failures.borrow_mut().push(format!("{}: {e}", local(d).display()));
            disks.fail(d, e);
        };
        for d in disks.online().filter(|&d| disks.local(d).is_some()).collect::<Vec<_>>() {
            match Segments::open(local(d).join("segments")).and_then(|s| s.ids()) {
                Ok(ids) => next = next.max(ids.last().map_or(1, |id| id + 1)),
                Err(e) => failed(d, &e),
            }
        }
        let start = Loc { seg: next, offset: 0 };
        let open = |d: usize| match Replica::open(local(d), cache_bytes, start) {
            Ok(r) => Some(r),
            Err(e) => {
                failed(d, &e);
                None
            }
        };
        let some_open = |replicas: &[Option<_>]| match replicas.iter().any(Option::is_some) {
            true => Ok(()),
            false => Err(format!("no local disk could open its metadata: {}", failures.borrow().join("; "))),
        };
        let mut replicas: Vec<Option<(Replica, u64, Vec<Blob>)>> = (0..disks.len()).map(|d| if disks.is_online(d) && disks.local(d).is_some() { open(d) } else { None }).collect();
        disks.check_quorum()?;
        some_open(&replicas)?;
        // Logs are prefixes of one another: every disk gets the same records until it fails.
        let most = replicas.iter().flatten().map(|r| r.1).max().unwrap_or(0);
        let source = replicas.iter().position(|r| r.as_ref().is_some_and(|r| r.1 == most)).expect("a quorum of disks is open");
        let behind: Vec<usize> = (0..disks.len()).filter(|&d| replicas[d].as_ref().is_some_and(|r| r.1 < most)).collect();
        let garbage = std::mem::take(&mut replicas[source].as_mut().expect("the source is open").2);
        if !behind.is_empty() {
            for d in behind.iter().chain([&source]) {
                replicas[*d] = None; // closes the database
            }
            for &d in &behind {
                warn!("disk {} missed writes; copying metadata from {}", local(d).display(), local(source).display());
                if let Err(e) = copy_meta(local(source), local(d)) {
                    failed(d, &e);
                }
            }
            for d in behind.iter().chain([&source]) {
                if disks.is_online(*d) {
                    replicas[*d] = open(*d);
                }
            }
            disks.check_quorum()?;
            some_open(&replicas)?;
        }
        let replicas: Vec<Option<Arc<Replica>>> = replicas.into_iter().map(|r| r.map(|r| Arc::new(r.0))).collect();
        let mut writers = Vec::new();
        for (disk, r) in replicas.iter().enumerate() {
            if let Some(meta) = r {
                match meta.segments.writer_at(next) {
                    Ok(log) => writers.push(DiskLog { disk, log, meta: meta.clone() }),
                    Err(e) => failed(disk, &e),
                }
            }
        }
        disks.check_quorum()?;
        if writers.is_empty() {
            return Err(format!("no local disk could open its metadata log: {}", failures.borrow().join("; ")).into());
        }
        let replicas: Replicas = Arc::new(replicas.into_iter().map(RwLock::new).collect());
        let writers = Arc::new(Mutex::new(writers));
        let seq = Store::primary_of(&replicas, &disks).db.begin_read()?.open_table(META)?.get("seq")?.map_or(0, |g| g.value());
        let (jobs, queue) = mpsc::channel();
        let (seq, iam) = (Arc::new(AtomicU64::new(seq)), Arc::new(AtomicU64::new(0)));
        let buckets = Arc::new(BucketCache::default());
        let objects = Arc::new(ObjectCache::default());
        let list_cache = Arc::new(ListPageCache::default());
        let logs = Arc::new(LogConfigs::default());
        // Before Raft starts: its state stays off pools being emptied.
        disks.set_draining(drain_tags(&Store::primary_of(&replicas, &disks).db.begin_read()?.open_table(META)?).map_err(|e| e.message)?);
        let ap = Applier { replicas: replicas.clone(), disks: disks.clone(), writers: writers.clone(), stopped: false, last_checkpoint: Instant::now(), dirty: false, iam: iam.clone(), buckets: buckets.clone(), objects: objects.clone(), list_cache: list_cache.clone(), logs: logs.clone(), seq: seq.clone() };
        let leads = Arc::new(AtomicBool::new(cluster.is_none()));
        let raft_last_ran = Arc::new(Mutex::new(Instant::now()));
        let node = match cluster {
            Some(c) => {
                let node = (c.id as u64, c.peers.len() as u64);
                crate::consensus::start(c, ap, jobs.clone(), queue, leads.clone(), raft_last_ran.clone())?;
                node
            }
            None => {
                std::thread::Builder::new().name("committer".into()).spawn(move || committer(ap, queue))?;
                (0, 1)
            }
        };
        // Every blob gets the same grace, so they come due in the order they arrive. Shards whose
        // grace a restart cuts short become orphans, which the sweep removes.
        let (doomed, due) = std::sync::mpsc::channel::<(Instant, u128)>();
        let d = disks.clone();
        std::thread::Builder::new().name("remover".into()).spawn(move || {
            let mut queue = std::collections::VecDeque::new();
            loop {
                let Some(&(at, _)) = queue.front() else {
                    match due.recv() {
                        Ok(next) => queue.push_back(next),
                        Err(_) => return,
                    }
                    continue;
                };
                std::thread::sleep(at.saturating_duration_since(Instant::now()));
                queue.extend(due.try_iter());
                let now = Instant::now();
                let ids: Vec<u128> = queue.drain(..queue.iter().take_while(|(at, _)| *at <= now).count()).map(|(_, id)| id).collect();
                let read = d.being_read(&ids);
                for id in ids {
                    if read.contains(&id) {
                        queue.push_back((now + grace, id));
                    } else {
                        d.remove(id);
                    }
                }
            }
        })?;
        let store = Store { replicas, writers, cache_bytes, refresh_at: Arc::new(Mutex::new(Instant::now())), disks, jobs, compacting: Arc::default(), seq, iam, buckets, objects, list_cache, logs, node, leads, raft_last_ran, grace, doomed, damaged: Arc::default() };
        store.remove_blobs(&garbage);
        Ok(Opened { store, missed_writes: !behind.is_empty() })
    }

    /// The first metadata that is current, which reads use.
    fn primary(&self) -> Arc<Replica> {
        Store::primary_of(&self.replicas, &self.disks)
    }

    fn primary_of(replicas: &Replicas, disks: &Disks) -> Arc<Replica> {
        let get = |d: usize| replicas[d].read().expect("replica lock").clone();
        let current = (0..replicas.len()).filter(|&d| disks.meta_current(d)).find_map(get);
        // With every disk offline, writes have stopped; reads go on from the last state.
        current.or_else(|| (0..replicas.len()).find_map(get)).expect("the store opened with a quorum of disks")
    }

    /// Takes back the local disks that failed and work again, and brings their metadata up to
    /// date.
    fn probe(&self) {
        self.disks.probe();
        for d in (0..self.disks.len()).filter(|&d| self.disks.needs_meta(d)) {
            let mut at = self.refresh_at.lock().expect("refresh lock");
            if *at > Instant::now() {
                return;
            }
            match self.refresh_meta(d) {
                Ok(()) => info!("disk {} has current metadata again", self.disks.endpoints[d]),
                Err(e) => {
                    *at = Instant::now() + REFRESH_RETRY;
                    warn!("cannot copy the metadata onto disk {}, trying again in {} s: {e}", self.disks.endpoints[d], REFRESH_RETRY.as_secs());
                }
            }
        }
    }

    /// Replaces disk `d`'s metadata with a current disk's, and lets writes go to it again.
    /// Writes go on meanwhile: the copy is of one moment, then the log's records since then are
    /// copied and replayed, and only for the last of them do writes wait.
    fn refresh_meta(&self, d: usize) -> Result<(), S3Error> {
        let dir = self.disks.local(d).expect("only local disks hold metadata");
        let _keeps_every_segment = self.compacting.lock().expect("compaction lock");
        let (source, view, mut at) = {
            let mut writers = self.writers.lock().expect("writers lock");
            let Some(w) = writers.iter().find(|w| w.disk != d && self.disks.meta_current(w.disk)) else {
                return Err(S3Error::internal("no other disk has current metadata"));
            };
            let found = (w.meta.clone(), w.meta.db.begin_read()?, w.log.position());
            writers.retain(|w| w.disk != d);
            found
        };
        *self.replicas[d].write().expect("replica lock") = None;
        clear_meta(dir)?;
        let segments = Arc::new(Segments::open(dir.join("segments"))?);
        // The database goes last: until then a restart finds this disk behind.
        copy_log(&source.segments, &segments, Loc { seg: 0, offset: 0 }, at)?;
        let db = Builder::new().set_cache_size(self.cache_bytes).create(dir.join("meta.redb")).map_err(|e| S3Error::internal(e.to_string()))?;
        let tx = db.begin_write()?;
        copy_tables(&view, &tx)?;
        set_checkpoint(&tx, at)?;
        tx.commit()?;
        drop(view); // frees the pages writes since replaced
        let mut catch_up = |to: Loc| -> Result<(), S3Error> {
            copy_log(&source.segments, &segments, at, to)?;
            replay(&db, &segments, to)?; // the blobs it stops referencing were removed by the writes themselves
            at = to;
            Ok(())
        };
        let end = |writers: &[DiskLog]| writers.first().map(|w| w.log.position()).ok_or_else(stopped);
        // The first round takes what was written during the copy, the second what was written
        // during the first.
        for _ in 0..2 {
            let to = end(&self.writers.lock().expect("writers lock"))?;
            catch_up(to)?;
        }
        let mut writers = self.writers.lock().expect("writers lock");
        let to = end(&writers)?;
        catch_up(to)?;
        let log = segments.writer_from(to)?;
        let meta = Arc::new(Replica { db, segments });
        *self.replicas[d].write().expect("replica lock") = Some(meta.clone());
        if !self.disks.set_meta_current(d) {
            return Err(S3Error::internal("the disk went offline"));
        }
        writers.push(DiskLog { disk: d, log, meta });
        Ok(())
    }

    /// Checks every blob's shards if `check_all`, then heals the blobs reads report damaged,
    /// probes failed local disks, checks every blob again when writes missed a disk that came
    /// back or, on the leader, a node came back, and scrubs every `OBJELITH_SCRUB_HOURS` (default
    /// a week; 0 turns scrubbing off).
    // A disk that comes back means a scan of every blob; keep a list of the missed
    // blobs if that scan gets long.
    fn heal(&self, check_all: bool, damaged: mpsc::Receiver<(u128, u64)>) {
        if check_all && self.disks.len() > 1 {
            self.check_blobs(None);
        }
        let hours = std::env::var("OBJELITH_SCRUB_HOURS").ok().and_then(|h| h.parse::<f64>().ok()).unwrap_or(168.0);
        let every = (hours > 0.0).then(|| Duration::from_secs_f64(hours * 3600.0));
        let mut next = every.map(|e| self.first_scrub(e));
        loop {
            let wake = next.map_or(MISSED_EVERY, |at| at.saturating_duration_since(Instant::now()).min(MISSED_EVERY));
            self.rewrite_damaged();
            let got = damaged.recv_timeout(wake);
            match got {
                Ok(first) => self.heal_reported(first, &damaged),
                Err(RecvTimeoutError::Timeout) => {
                    self.probe();
                    if next.is_some_and(|at| at <= Instant::now()) {
                        self.scrub_segments(&damaged);
                        self.rewrite_damaged();
                        // Shards are shared: in a cluster, the leader scrubs them all.
                        if self.leads() {
                            self.check_blobs(Some(&damaged));
                        }
                        self.note_scrub();
                        next = every.map(|e| Instant::now() + e);
                    } else if self.disks.take_missed() {
                        // First it catches up: a node that started empty knows of no blobs yet.
                        match self.barrier_blocking() {
                            Ok(()) => self.check_blobs(None),
                            Err(_) => self.disks.recheck(), // no leader: later
                        }
                    }
                }
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    }

    fn pace(&self, start: Instant, read: u64, damaged: &mpsc::Receiver<(u128, u64)>) -> bool {
        let mibps = crate::settings::var("OBJELITH_SCRUB_MIBPS").and_then(|v| v.parse::<f64>().ok()).unwrap_or(64.0);
        let due = start + Duration::from_secs_f64(read as f64 / (mibps * MIB));
        while let Some(wait) = due.checked_duration_since(Instant::now()).filter(|w| !w.is_zero()) {
            match damaged.recv_timeout(wait.min(MISSED_EVERY)) {
                Ok(first) => self.heal_reported(first, damaged),
                Err(RecvTimeoutError::Timeout) => self.probe(),
                Err(RecvTimeoutError::Disconnected) => return false,
            }
        }
        true
    }

    fn heal_reported(&self, first: (u128, u64), more: &mpsc::Receiver<(u128, u64)>) {
        let blobs: BTreeMap<u128, u64> = std::iter::once(first).chain(more.try_iter()).collect();
        let mut failed = Vec::new();
        for (id, len) in blobs {
            match self.disks.heal(id, len, true) {
                Ok(n) if n > 0 => {
                    METRICS.shards_rebuilt.fetch_add(n as u64, Ordering::Relaxed);
                    info!("rebuilt {n} shards of blob {id:032x}");
                }
                Ok(_) => {}
                Err(e) => failed.push((id, e)),
            }
        }
        self.beyond_repair(failed);
    }

    fn beyond_repair(&self, failed: Vec<(u128, std::io::Error)>) -> u64 {
        if failed.is_empty() {
            return 0;
        }
        let still_there: std::collections::HashSet<u128> = match self.all_blobs() {
            Ok(b) => b.iter().map(|b| b.id).collect(),
            Err(e) => {
                warn!("cannot list blobs to tell which are beyond repair: {e}");
                return 0;
            }
        };
        let mut lost = 0;
        for (id, e) in failed.into_iter().filter(|(id, _)| still_there.contains(id)) {
            warn!("cannot heal blob {id:032x}: {e}");
            if !e.get_ref().is_some_and(|i| i.is::<crate::erasure::NoQuorum>()) {
                lost += 1;
            }
        }
        METRICS.blobs_beyond_repair.fetch_add(lost, Ordering::Relaxed);
        lost
    }

    /// A restart does not start the interval over, but leaves the server a minute to come up.
    fn first_scrub(&self, every: Duration) -> Instant {
        let since_last = self.last_scrub().map_or(Duration::ZERO, |ms| Duration::from_millis(unix_ms().saturating_sub(ms).max(0) as u64));
        let to_come_up = every.min(Duration::from_secs(60));
        Instant::now() + every.saturating_sub(since_last).max(to_come_up)
    }

    fn last_scrub(&self) -> Option<i64> {
        let read = |d| fs::read_to_string(self.disks.local(d)?.join(LAST_SCRUB)).ok()?.trim().parse().ok();
        (0..self.disks.len()).filter_map(read).max()
    }

    fn note_scrub(&self) {
        for d in (0..self.disks.len()).filter(|&d| self.disks.is_online(d)) {
            if let Some(dir) = self.disks.local(d)
                && let Err(e) = fs::write(dir.join(LAST_SCRUB), unix_ms().to_string())
            {
                warn!("cannot note the time of the scrub on disk {}: {e}", self.disks.endpoints[d]);
            }
        }
    }

    /// Checks every blob's shard files and rebuilds the missing ones; with `scrub`, the
    /// healer's queue of damaged blobs, reads every shard and rebuilds corrupt ones too. With one
    /// disk, a scrub can only report. On the leader, then removes shard files no blob references.
    /// A scrub reads at most `OBJELITH_SCRUB_MIBPS` MiB/s of shards over all disks (default 64).
    /// At 64 MiB/s, a week, the default schedule, scrubs about 38 TiB of shards, while the
    /// scrub takes a fraction of one hard disk's bandwidth, spread over every disk. Between
    /// blobs, until its reads fit the budget, it heals the blobs reads report damaged, unpaced,
    /// and probes failed local disks. A disk that came back, or writes that missed one, leave the
    /// flag `take_missed` reads: the healer checks every blob after the scrub, since blobs
    /// scrubbed while the disk was offline are not checked on it.
    // Paces between blobs, so a large blob is read at full speed; pace per block if
    // that hurts foreground traffic.
    fn check_blobs(&self, scrub: Option<&mpsc::Receiver<(u128, u64)>>) {
        let deep = scrub.is_some();
        // Listed before the metadata is read, so a blob written in between is not taken for an
        // orphan. Shards are shared, so one node sweeps: the leader. Its view must hold every
        // reference committed before the read, which a barrier makes sure of; a node that lost
        // its lease meanwhile fails the barrier, and sweeps nothing.
        let shards = self.leads().then(|| self.disks.list_old_shards(ORPHAN_AGE)).filter(|_| match self.barrier_blocking() {
            Ok(()) => true,
            Err(e) => {
                warn!("not removing orphaned shards: {e}");
                false
            }
        });
        let blobs = match self.all_blobs() {
            Ok(b) => b,
            Err(e) => return warn!("cannot list blobs to check: {e}"),
        };
        let (mut rebuilt, mut failed, mut read) = (0, Vec::new(), 0);
        let start = Instant::now();
        for b in &blobs {
            match self.disks.heal(b.id, b.stored, deep) {
                Ok(n) => rebuilt += n,
                Err(e) => failed.push((b.id, e)),
            }
            if let Some(damaged) = scrub {
                read += self.disks.pool(b.id).map_or(0, |p| p.shard_file_len(b.stored) * p.len as u64);
                if !self.pace(start, read, damaged) {
                    return;
                }
            }
        }
        METRICS.shards_rebuilt.fetch_add(rebuilt as u64, Ordering::Relaxed);
        let failed = self.beyond_repair(failed);
        if deep {
            METRICS.scrubs.fetch_add(1, Ordering::Relaxed);
            let (mib, secs) = (read as f64 / MIB, start.elapsed().as_secs_f64());
            info!("scrubbed {} blobs, rebuilt {rebuilt} shards, {failed} blobs beyond repair, read {mib:.1} MiB in {secs:.1} s ({:.1} MiB/s)", blobs.len(), mib / secs.max(0.001));
        } else {
            info!("checked {} blobs, rebuilt {rebuilt} shards, {failed} blobs beyond repair", blobs.len());
        }
        if let Some(shards) = shards {
            let referenced: std::collections::HashSet<u128> = blobs.iter().map(|b| b.id).collect();
            if self.grace.is_zero() {
                let (n, bytes) = self.disks.remove_orphans(shards, &referenced);
                info!("removed {n} orphaned shards, {bytes} bytes");
            } else {
                let orphans: std::collections::HashSet<u128> = shards.into_iter().map(|(_, id, _)| id).filter(|id| !referenced.contains(id)).collect();
                orphans.iter().for_each(|&id| self.remove_after_grace(id));
                info!("removing {} orphaned blobs once their grace is over", orphans.len());
            }
        }
    }

    /// Tags of the pools being emptied.
    pub fn draining(&self) -> Result<Vec<u16>, S3Error> {
        drain_tags(&self.primary().db.begin_read()?.open_table(META)?)
    }

    /// Starts or stops emptying the pool with `tag`; refused if no other pool would be left to
    /// write to.
    pub async fn drain(&self, tag: u16, on: bool) -> Result<(), S3Error> {
        let pools = self.disks.pools.iter().map(|p| p.tag).collect();
        self.run(Op::DrainOf { tag, on, pools }, None).await.map(drop)
    }

    /// Every 10 s, takes up which pools are being emptied and, on the leader, moves their
    /// blobs out.
    pub async fn drain_loop(self) {
        let mut busy = false;
        loop {
            match self.drain_pass().await {
                // Empty in the metadata, but a write that chose the pool before every node knew
                // it was draining may still be landing there: empty means no shard file either.
                Ok((0, 0)) if busy => match self.draining_hold_shards().await {
                    Ok(false) => {
                        busy = false;
                        info!("the pools being decommissioned are empty; they can leave the endpoint list");
                    }
                    Ok(true) => {}
                    Err(e) => warn!("decommissioning: cannot tell whether the pools are empty: {e}"),
                },
                Ok((0, 0)) => {}
                Ok((moved, failed)) => {
                    busy = true;
                    info!("decommissioning: moved {moved} blobs, {failed} failed");
                }
                Err(e) => warn!("decommissioning: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    /// Calls `f` with every blob the metadata references, and a way to name where, streaming the
    /// tables instead of holding them.
    fn each_blob(&self, mut f: impl FnMut(&dyn Fn() -> BlobAt, Blob)) -> Result<(), S3Error> {
        let tx = self.primary().db.begin_read()?;
        for e in tx.open_table(OBJECTS)?.iter()? {
            let e = e?;
            let ((bucket, key), meta) = (e.0.value(), decode::<ObjectMeta>(e.1.value())?);
            for b in meta.blobs() {
                f(&|| BlobAt::Version { bucket: bucket.to_owned(), key: key.to_owned(), seq: meta.seq }, *b);
            }
        }
        for e in tx.open_table(VERSIONS)?.iter()? {
            let e = e?;
            let ((bucket, key, _), meta) = (e.0.value(), decode::<ObjectMeta>(e.1.value())?);
            for b in meta.blobs() {
                f(&|| BlobAt::Version { bucket: bucket.to_owned(), key: key.to_owned(), seq: meta.seq }, *b);
            }
        }
        for e in tx.open_table(PARTS)?.iter()? {
            let e = e?;
            let (upload, number) = e.0.value();
            f(&|| BlobAt::Part { upload: upload.to_owned(), number }, decode::<Part>(e.1.value())?.blob);
        }
        Ok(())
    }

    /// Every blob the metadata references, with where.
    // Collects them all in memory (decommissioning only); page through if that grows too big.
    pub fn blob_refs(&self) -> Result<Vec<(BlobAt, Blob)>, S3Error> {
        let mut out = Vec::new();
        self.each_blob(|at, b| out.push((at(), b)))?;
        Ok(out)
    }

    /// Per pool tag, how many blobs the metadata references there and their stored bytes.
    pub fn pool_usage(&self) -> Result<HashMap<u16, (u64, u64)>, S3Error> {
        let mut out: HashMap<u16, (u64, u64)> = HashMap::new();
        self.each_blob(|_, b| {
            let u = out.entry((b.id >> 112) as u16).or_default();
            *u = (u.0 + 1, u.1 + b.stored);
        })?;
        Ok(out)
    }

    async fn draining_hold_shards(&self) -> std::io::Result<bool> {
        let (disks, draining) = (self.disks.clone(), self.draining().map_err(|e| std::io::Error::other(e.message))?);
        tokio::task::spawn_blocking(move || {
            for tag in draining {
                if disks.pool_holds_shards(tag)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await?
    }

    /// Moves every blob of the pools being emptied to other pools; returns how many it moved
    /// and how many it could not.
    pub async fn drain_pass(&self) -> Result<(usize, usize), S3Error> {
        let draining = self.draining()?;
        self.disks.set_draining(draining.clone());
        if draining.is_empty() || !self.leads() {
            return Ok((0, 0));
        }
        // Every reference committed so far, also by an earlier leader, must be in view.
        self.barrier().await?;
        let (mut moved, mut failed) = (0, 0);
        for (at, b) in self.blob_refs()?.into_iter().filter(|(_, b)| draining.contains(&((b.id >> 112) as u16))) {
            let disks = self.disks.clone();
            let to = match tokio::task::spawn_blocking(move || disks.move_blob(b.id, b.stored)).await? {
                Ok(to) => to,
                Err(e) => {
                    warn!("cannot move blob {:032x} out of its pool: {e}", b.id);
                    failed += 1;
                    continue;
                }
            };
            let garbage = self.run(Op::Rehome { at, from: b.id, to }, None).await?.garbage();
            self.remove_blobs(&garbage);
            moved += 1;
        }
        Ok((moved, failed))
    }

    // Collects them all in memory (24 bytes each); page through the tables if that grows too big.
    fn all_blobs(&self) -> Result<Vec<Blob>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let mut out = Vec::new();
        for e in tx.open_table(OBJECTS)?.iter()? {
            out.extend(decode::<ObjectMeta>(e?.1.value())?.blobs());
        }
        for e in tx.open_table(VERSIONS)?.iter()? {
            out.extend(decode::<ObjectMeta>(e?.1.value())?.blobs());
        }
        for e in tx.open_table(PARTS)?.iter()? {
            out.push(decode::<Part>(e?.1.value())?.blob);
        }
        Ok(out)
    }

    /// A sequence number for a new version. Each write persists the highest one it used.
    pub fn next_seq(&self) -> u64 {
        let (id, n) = self.node;
        let next = |s: u64| (s / n + 1) * n + id;
        next(self.seq.try_update(Ordering::Relaxed, Ordering::Relaxed, |s| Some(next(s))).expect("the update always succeeds"))
    }

    /// Bumped each time users or policies change, on any node.
    pub fn iam_generation(&self) -> u64 {
        self.iam.load(Ordering::Acquire)
    }

    /// Waits until this node has applied every write the cluster committed before the call, so
    /// reads see them: a no-op on one node.
    pub async fn barrier(&self) -> Result<(), S3Error> {
        if self.node.1 == 1 {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.jobs.send(Input::ReadIndex(tx)).map_err(|_| stopped())?;
        rx.await.map_err(|_| stopped())?
    }

    /// Whether this node is one of several, whose requests wait for the leader's log.
    pub fn clustered(&self) -> bool {
        self.node.1 > 1
    }

    /// [`Store::barrier`], for threads outside the async runtime.
    fn barrier_blocking(&self) -> Result<(), S3Error> {
        if self.node.1 == 1 {
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        self.jobs.send(Input::ReadIndex(tx)).map_err(|_| stopped())?;
        rx.blocking_recv().map_err(|_| stopped())?
    }

    pub fn leads(&self) -> bool {
        self.leads.load(Ordering::Relaxed)
    }

    pub fn past_1_0_2(&self) -> bool {
        crate::settings::var(PAST_1_0_2).is_some()
    }

    pub fn raft_held_up(&self) -> Option<Duration> {
        let since = self.raft_last_ran.lock().expect("last_ran lock").elapsed();
        (self.clustered() && since >= crate::consensus::HELD_UP_AFTER).then_some(since)
    }

    /// Queues `op` for the committer, with the body its record carries, if any. The reply comes
    /// once the op is logged durably and applied.
    fn submit(&self, op: Op, body: Option<(&str, &str, u64, &[u8])>) -> Result<oneshot::Receiver<Result<Outcome, S3Error>>, S3Error> {
        let (bucket, key, version, body) = body.unwrap_or(("", "", 0, &[]));
        let op_bytes = encode(&op)?;
        let record = segment::encode_pooled(bucket, key, version, body, &op_bytes);
        let (reply, result) = oneshot::channel();
        let pending = Pending { record: Arc::new(record), op_len: op_bytes.len(), retire: matches!(op, Op::Retire { .. }), local: matches!(op, Op::Retire { .. } | Op::Relocate { .. }), reply };
        self.jobs.send(Input::Job(pending)).map_err(|_| stopped())?;
        Ok(result)
    }

    async fn run(&self, op: Op, body: Option<(&str, &str, u64, &[u8])>) -> Result<Outcome, S3Error> {
        self.submit(op, body)?.await.map_err(|_| stopped().unknown_outcome())?
    }

    /// With `object_lock`, the bucket starts versioned and lock-enabled.
    pub async fn create_bucket(&self, bucket: &str, object_lock: bool, owner: &str, acl: Option<Acl>, ownership: Option<Ownership>) -> Result<(), S3Error> {
        let (bucket, created, owner) = (bucket.to_owned(), unix_ms(), owner.to_owned());
        let op = match ownership {
            Some(ownership) => Op::CreateBucketOwned { bucket, created, object_lock, owner, acl, ownership },
            None => Op::CreateBucket { bucket, created, object_lock, owner, acl },
        };
        self.run(op, None).await.map(drop)
    }

    pub async fn delete_bucket(&self, bucket: &str) -> Result<(), S3Error> {
        let garbage = self.run(Op::DeleteBucket { bucket: bucket.to_owned() }, None).await?.garbage();
        self.remove_blobs(&garbage);
        Ok(())
    }

    pub async fn update_bucket(&self, bucket: &str, change: BucketChange) -> Result<(), S3Error> {
        self.run(Op::UpdateBucket { bucket: bucket.to_owned(), change }, None).await.map(drop)
    }

    /// Changes the latest version of a key, or the given one. Returns the changed version's id.
    pub async fn update_version(&self, bucket: &str, key: &str, version: Option<VersionRef>, change: VersionChange) -> Result<String, S3Error> {
        let op = Op::UpdateVersion { bucket: bucket.to_owned(), key: key.to_owned(), version, change };
        let Outcome::Version(id) = self.run(op, None).await? else { unreachable!("version updates report the version") };
        Ok(id)
    }

    #[cfg(test)]
    pub async fn put(&self, bucket: &str, key: &str, meta: ObjectMeta, body: Option<&[u8]>, expect: Expect) -> Result<(Vec<Blob>, Option<String>), S3Error> {
        self.put_checking_sse(bucket, key, meta, body, expect, false, None).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn put_checking_sse(&self, bucket: &str, key: &str, mut meta: ObjectMeta, body: Option<&[u8]>, expect: Expect, refuse_if_bucket_encrypts: bool, notice: Option<Notice>) -> Result<(Vec<Blob>, Option<String>), S3Error> {
        let seq = meta.seq;
        if body.is_some() {
            self.disks.check_room()?;
            meta.data = Data::Segment(Loc { seg: 0, offset: 0 }); // the record's own location, once logged
        }
        let (b, k) = (bucket.to_owned(), key.to_owned());
        let op = match refuse_if_bucket_encrypts {
            true => Op::PutEncryptionChecked { bucket: b, key: k, meta, expect },
            false => Op::Put { bucket: b, key: k, meta, expect },
        };
        match self.run(notified(op, notice), body.map(|b| (bucket, key, seq, b))).await? {
            Outcome::Put(garbage, version_id, _) => Ok((garbage, version_id)),
            Outcome::Superseded(garbage) => Ok((garbage, None)),
            _ => unreachable!("puts report a put"),
        }
    }

    pub async fn delete(&self, bucket: &str, targets: Vec<DeleteTarget>, notice: Option<Notice>) -> Result<Vec<Result<Deleted, S3Error>>, S3Error> {
        let op = Op::Delete { bucket: bucket.to_owned(), targets, now: unix_ms() };
        match self.run(notified(op, notice), None).await? {
            Outcome::Deleted(results) => Ok(results),
            Outcome::Superseded(garbage) => Ok(vec![Ok(Deleted { missing: true, version_id: None, delete_marker: false, garbage, seq: 0 })]),
            _ => unreachable!("deletes report deletions"),
        }
    }

    /// Expires what a lifecycle scan under `rules` chose, where nothing changed since.
    pub async fn expire(&self, bucket: &str, rules: Vec<lifecycle::Rule>, targets: Vec<Expiry>) -> Result<Vec<Result<Deleted, S3Error>>, S3Error> {
        let Outcome::Expired(results) = self.run(Op::Expire { bucket: bucket.to_owned(), rules, targets, now: unix_ms() }, None).await? else { unreachable!("expiries report expiries") };
        Ok(results.into_iter().map(|(.., r)| r).collect())
    }

    /// `initiator`: the user starting it; `None` if anonymous.
    pub async fn create_upload(&self, upload: Upload, initiator: Option<&str>) -> Result<String, S3Error> {
        self.disks.check_room()?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let op = match initiator {
            Some(initiator) => Op::CreateUploadBy { id: id.clone(), upload, initiator: initiator.to_owned() },
            None => Op::CreateUpload { id: id.clone(), upload },
        };
        self.run(op, None).await?;
        Ok(id)
    }

    /// Returns the blob of the part this one replaced, if any.
    pub async fn put_part(&self, id: &str, bucket: &str, key: &str, number: u32, part: Part) -> Result<Vec<Blob>, S3Error> {
        let op = Op::PutPart { id: id.to_owned(), bucket: bucket.to_owned(), key: key.to_owned(), number, part };
        let Outcome::Garbage(garbage) = self.run(op, None).await? else { unreachable!("parts report garbage") };
        Ok(garbage)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn complete_upload(&self, id: &str, bucket: &str, key: &str, parts: Vec<ChosenPart>, want_checksum: Option<String>, expect: Expect, notice: Option<Notice>) -> Result<Completed, S3Error> {
        let original = notice.as_ref().and_then(|n| match &n.origin.source {
            Source::ReplicaOf(w) => Some(w.clone()),
            _ => None,
        });
        let op = Op::CompleteUploadAt { id: id.to_owned(), bucket: bucket.to_owned(), key: key.to_owned(), parts, want_checksum, proposed_seq: self.next_seq(), expect, mtime: unix_ms() };
        match self.run(notified(op, notice), None).await? {
            Outcome::Completed(done) => Ok(done),
            Outcome::Superseded(garbage) => {
                let etag = original.map(|w| w.etag).unwrap_or_default();
                Ok(Completed { etag, size: 0, new_version_seq: None, garbage, version_id: None, checksum: None, sse: None })
            }
            _ => unreachable!("completions report completion"),
        }
    }

    /// Queues event records, as (webhook ARN, record), for delivery.
    pub async fn queue_events(&self, events: Vec<(String, Vec<u8>)>) -> Result<(), S3Error> {
        self.run(Op::QueueEvents { events }, None).await.map(drop)
    }

    /// Up to `limit` of a webhook's queued records, oldest first, with their numbers.
    pub fn queued_events(&self, arn: &str, limit: usize) -> Result<Vec<(u64, Vec<u8>)>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let t = tx.open_table(EVENTS)?;
        t.range((arn, 0)..=(arn, u64::MAX))?.take(limit).map(|e| e.map(|(k, v)| (k.value().1, v.value().to_vec())).map_err(S3Error::from)).collect()
    }

    pub fn queued_event_count(&self) -> Result<u64, S3Error> {
        Ok(self.primary().db.begin_read()?.open_table(EVENTS)?.len()?)
    }

    /// Removes a webhook's records up to number `upto`, which it received.
    pub async fn events_sent(&self, arn: &str, upto: u64) -> Result<(), S3Error> {
        self.run(Op::EventsSent { arn: arn.to_owned(), upto }, None).await.map(drop)
    }

    /// Sets record `number` of `arn`'s queue aside, after `attempts` failed, the last with `error`.
    pub async fn park_event(&self, arn: &str, number: u64, attempts: u32, error: String) -> Result<(), S3Error> {
        self.run(Op::ParkEvent { arn: arn.to_owned(), number, attempts, error, at: unix_ms() }, None).await.map(drop)
    }

    /// Puts records set aside back at the end of their queues (`retry`), or deletes them: all,
    /// all of `arn`'s, or its record `number`. Returns how many.
    pub async fn unpark_events(&self, arn: Option<String>, number: Option<u64>, retry: bool) -> Result<u64, S3Error> {
        let Outcome::Count(n) = self.run(Op::Unpark { arn, number, retry }, None).await? else { unreachable!("unparking reports a count") };
        Ok(n)
    }

    pub fn parked_event_count(&self) -> Result<u64, S3Error> {
        Ok(self.primary().db.begin_read()?.open_table(PARKED)?.len()?)
    }

    /// Records waiting and records set aside, each counted by target, and the first `limit` set
    /// aside, as (target, number, record).
    pub fn queue_status(&self, limit: usize) -> Result<QueueStatus, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let parked = tx.open_table(PARKED)?;
        let mut first = Vec::new();
        for e in parked.iter()?.take(limit) {
            let (k, v) = e?;
            first.push((k.value().0.to_owned(), k.value().1, decode(v.value())?));
        }
        // Counts by scanning both tables, O(queue length) per call; keep per-target
        // counters in `meta` if queues of millions make this slow.
        Ok((count_by_target(&tx.open_table(EVENTS)?)?, count_by_target(&parked)?, first))
    }

    pub async fn put_user(&self, user: IamUser) -> Result<(), S3Error> {
        self.run(Op::PutUser { user }, None).await.map(drop)
    }

    pub async fn delete_user(&self, id: &str) -> Result<(), S3Error> {
        self.run(Op::DeleteUser { id: id.to_owned() }, None).await.map(drop)
    }

    pub async fn put_policy(&self, name: &str, raw: &str) -> Result<(), S3Error> {
        self.run(Op::PutPolicy { name: name.to_owned(), raw: raw.to_owned() }, None).await.map(drop)
    }

    pub async fn put_group(&self, group: IamGroup) -> Result<(), S3Error> {
        self.run(Op::PutGroup { group }, None).await.map(drop)
    }

    pub async fn delete_group(&self, name: &str) -> Result<(), S3Error> {
        self.run(Op::DeleteGroup { name: name.to_owned() }, None).await.map(drop)
    }

    /// Refuses to delete a policy attached to a user or group.
    pub async fn delete_policy(&self, name: &str) -> Result<(), S3Error> {
        self.run(Op::DeletePolicy { name: name.to_owned() }, None).await.map(drop)
    }

    /// Sets and removes settings added through the admin API, in one change.
    pub async fn put_settings(&self, set: Vec<(String, String)>, remove: Vec<String>) -> Result<(), S3Error> {
        self.run(Op::PutSettings { set, remove }, None).await.map(drop)
    }

    /// The settings added through the admin API, by name.
    pub fn settings(&self) -> Result<BTreeMap<String, String>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        tx.open_table(SETTINGS)?.iter()?.map(|e| e.map(|(k, v)| (k.value().to_owned(), v.value().to_owned())).map_err(S3Error::from)).collect()
    }

    /// The users and IAM policies (name, document) added through the admin API.
    pub fn iam(&self) -> Result<Iam, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let users = tx.open_table(IAM_USERS)?.iter()?.map(|e| decode(e?.1.value())).collect::<Result<_, S3Error>>()?;
        let policies = tx.open_table(IAM_POLICIES)?.iter()?.map(|e| e.map(|(k, v)| (k.value().to_owned(), v.value().to_owned())).map_err(S3Error::from)).collect::<Result<_, _>>()?;
        let groups = tx.open_table(IAM_GROUPS)?.iter()?.map(|e| decode(e?.1.value())).collect::<Result<_, S3Error>>()?;
        Ok(Iam { users, policies, groups })
    }

    pub async fn change_job(&self, id: &str, change: batch::Change) -> Result<(), S3Error> {
        self.run(Op::Job { id: id.to_owned(), change }, None).await.map(drop)
    }

    /// Batch jobs, newest first.
    pub fn jobs(&self) -> Result<Vec<batch::Job>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let mut jobs: Vec<batch::Job> = tx.open_table(JOBS)?.iter()?.map(|e| decode(e?.1.value())).collect::<Result<_, S3Error>>()?;
        jobs.sort_by_key(|j| std::cmp::Reverse(j.created));
        Ok(jobs)
    }

    pub fn job(&self, id: &str) -> Result<Option<batch::Job>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        tx.open_table(JOBS)?.get(id)?.map(|g| decode(g.value())).transpose()
    }

    /// A stored setting, such as [`SITE`].
    pub fn setting(&self, name: &str) -> Result<Option<String>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        Ok(tx.open_table(SETTINGS)?.get(name)?.map(|v| v.value().to_owned()))
    }

    /// Of up to `limit` keys of `bucket` after `after`.
    pub fn latest_versions(&self, bucket: &str, after: &str, limit: usize) -> Result<Vec<LatestVersion>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let t = tx.open_table(OBJECTS)?;
        let mut out = Vec::new();
        for e in t.range((bucket, after)..)? {
            let (k, v) = e?;
            let (b, key) = k.value();
            if b != bucket || out.len() == limit {
                break;
            }
            let meta: ObjectMeta = decode(v.value())?;
            if key != after {
                out.push(LatestVersion { key: key.to_owned(), version_id: meta.version_id(), delete_marker: meta.delete_marker });
            }
        }
        Ok(out)
    }

    pub fn written_at(&self, bucket: &str, key: &str, version: VersionRef) -> Result<Option<i64>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        Ok(find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, version)?.map(|m| m.mtime))
    }

    /// Each bucket's (bytes, object versions), delete markers included.
    pub fn usage(&self) -> Result<Vec<(String, u64, u64)>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        tx.open_table(USAGE)?.iter()?.map(|e| e.map(|(k, v)| (k.value().to_owned(), v.value().0, v.value().1)).map_err(S3Error::from)).collect()
    }

    /// A bucket's server access logging; NoSuchBucket if there is no bucket.
    pub fn logging(&self, bucket: &str) -> Result<Option<Logging>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        tx.open_table(LOGGING)?.get(bucket)?.map(|g| decode(g.value())).transpose()
    }

    /// A bucket's server access logging, from a cache: on every request, so with no lock
    /// unless some bucket logs.
    pub fn logging_of(&self, bucket: &str) -> Option<Logging> {
        if let Err(e) = self.reload_logs() {
            warn!("cannot read server access logging configurations: {}", e.message);
            return None;
        }
        if !self.logs.any.load(Ordering::Acquire) {
            return None;
        }
        self.logs.map.read().expect("logging lock poisoned").get(bucket).cloned()
    }

    fn reload_logs(&self) -> Result<(), S3Error> {
        let logs = &self.logs;
        let applied = logs.applied.load(Ordering::Acquire);
        if logs.loaded.load(Ordering::Acquire) == applied + 1 {
            return Ok(());
        }
        let mut map = logs.map.write().expect("logging lock poisoned");
        let applied = logs.applied.load(Ordering::Acquire);
        if logs.loaded.load(Ordering::Acquire) == applied + 1 {
            return Ok(()); // another request reloaded it meanwhile
        }
        let tx = self.primary().db.begin_read()?;
        *map = tx.open_table(LOGGING)?.iter()?.map(|e| e.map_err(S3Error::from).and_then(|(k, v)| Ok((k.value().to_owned(), decode(v.value())?)))).collect::<Result<_, S3Error>>()?;
        logs.any.store(!map.is_empty(), Ordering::Release);
        logs.loaded.store(applied + 1, Ordering::Release);
        Ok(())
    }

    fn cached_bucket(&self, bucket: &str) -> Result<CachedBucket, S3Error> {
        let epoch = {
            let cached = self.buckets.0.read().expect("buckets lock poisoned");
            if let Some(b) = cached.map.get(bucket) {
                return Ok(b.clone());
            }
            cached.epoch
        };
        let tx = self.primary().db.begin_read()?;
        let meta = Arc::new(bucket_meta(&tx.open_table(BUCKETS)?, bucket)?);
        let ownership = tx.open_table(OWNERSHIP)?.get(bucket)?.map(|g| decode(g.value())).transpose()?;
        let mut cached = self.buckets.0.write().expect("buckets lock poisoned");
        if cached.epoch == epoch {
            cached.map.insert(bucket.to_owned(), (meta.clone(), ownership));
        }
        Ok((meta, ownership))
    }

    /// A bucket's ownership controls; NoSuchBucket if there is no bucket.
    pub fn ownership(&self, bucket: &str) -> Result<Option<Ownership>, S3Error> {
        Ok(self.cached_bucket(bucket)?.1)
    }

    /// A bucket's website configuration; NoSuchBucket if there is no bucket.
    pub fn website(&self, bucket: &str) -> Result<Option<crate::website::Website>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        tx.open_table(WEBSITES)?.get(bucket)?.map(|g| decode(g.value())).transpose()
    }

    /// The bytes of `key`'s null version, which a new null version replaces.
    pub fn null_size(&self, bucket: &str, key: &str) -> Result<u64, S3Error> {
        let tx = self.primary().db.begin_read()?;
        Ok(find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, VersionRef::Null)?.map_or(0, |o| o.size))
    }

    pub fn bucket_usage(&self, bucket: &str) -> Result<(u64, u64), S3Error> {
        let tx = self.primary().db.begin_read()?;
        Ok(tx.open_table(USAGE)?.get(bucket)?.map_or((0, 0), |g| g.value()))
    }

    /// Returns the blobs of all uploaded parts.
    pub async fn abort_upload(&self, id: &str, bucket: &str, key: &str) -> Result<Vec<Blob>, S3Error> {
        let op = Op::AbortUpload { id: id.to_owned(), bucket: bucket.to_owned(), key: key.to_owned() };
        let Outcome::Garbage(garbage) = self.run(op, None).await? else { unreachable!("aborts report garbage") };
        Ok(garbage)
    }

    /// Points version `seq` at its copy on a remote tier; returns the blobs to remove.
    pub async fn transition(&self, bucket: &str, key: &str, seq: u64, tiered: Tiered) -> Result<Vec<Blob>, S3Error> {
        self.run(Op::Transition { bucket: bucket.to_owned(), key: key.to_owned(), seq, tiered }, None).await.map(Outcome::garbage)
    }

    /// Removes the shards of blobs nothing refers to any more: at once with a zero grace, else once
    /// the grace is over and no read that chose one before still streams it.
    pub fn remove_blobs(&self, blobs: &[Blob]) {
        for b in blobs {
            if self.grace.is_zero() {
                self.disks.remove(b.id);
            } else {
                self.remove_after_grace(b.id);
            }
        }
    }

    fn remove_after_grace(&self, id: u128) {
        self.doomed.send((Instant::now() + self.grace, id)).expect("the remover thread runs while the store does");
    }

    /// How data is encrypted: each bucket's default encryption, and the versions (delete markers
    /// aside) and their bytes per encryption, keyed by "none", "SSE-S3", "SSE-C" or "SSE-KMS"
    /// with the key id. Reads all the metadata.
    pub fn encryption_usage(&self) -> Result<EncryptionUsage, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let mut defaults = Vec::new();
        for e in tx.open_table(BUCKETS)?.iter()? {
            let (k, v) = e?;
            if let Some(mode) = decode::<BucketMeta>(v.value())?.encryption {
                defaults.push((k.value().to_owned(), mode));
            }
        }
        let mut versions: BTreeMap<(String, Option<String>), (u64, u64)> = BTreeMap::new();
        let mut count = |meta: ObjectMeta| {
            if meta.delete_marker {
                return;
            }
            let kind = match meta.sse.map(|s| s.mode) {
                None => ("none".to_owned(), None),
                Some(sse::Mode::S3) => ("SSE-S3".to_owned(), None),
                Some(sse::Mode::Customer) => ("SSE-C".to_owned(), None),
                Some(sse::Mode::Kms(id)) => ("SSE-KMS".to_owned(), Some(id)),
            };
            let n = versions.entry(kind).or_default();
            *n = (n.0 + 1, n.1 + meta.size);
        };
        for e in tx.open_table(OBJECTS)?.iter()? {
            count(decode::<ObjectMeta>(e?.1.value())?);
        }
        for e in tx.open_table(VERSIONS)?.iter()? {
            count(decode::<ObjectMeta>(e?.1.value())?);
        }
        Ok((defaults, versions))
    }

    /// Names, creation times and owners.
    pub fn list_buckets(&self) -> Result<Vec<(String, i64, String)>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        let t = tx.open_table(BUCKETS)?;
        let mut out = Vec::new();
        for e in t.iter()? {
            let (k, v) = e?;
            let meta = decode::<BucketMeta>(v.value())?;
            out.push((k.value().to_owned(), meta.created, meta.owner));
        }
        Ok(out)
    }

    pub fn bucket(&self, bucket: &str) -> Result<Arc<BucketMeta>, S3Error> {
        Ok(self.cached_bucket(bucket)?.0)
    }

    pub fn version_by_seq(&self, bucket: &str, key: &str, seq: u64) -> Result<Option<ObjectMeta>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        find_seq(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, seq)
    }

    /// Fast path for HEAD and cached GET (small or large) of the latest version when both bucket
    /// and object metadata are cached: touches neither redb nor disk. Returns `Ok(None)` on miss.
    #[allow(clippy::type_complexity)]
    pub fn get_cached_head(&self, bucket: &str, key: &str) -> Result<Option<(CachedObject, Arc<BucketMeta>)>, S3Error> {
        let b = self.bucket(bucket)?;
        let Some(cached) = self.objects.get(bucket, key) else { return Ok(None) };
        if cached.meta.delete_marker {
            return Err(S3Error::no_such_key().with_header("x-amz-delete-marker", "true").with_header("x-amz-version-id", cached.meta.version_id()));
        }
        Ok(Some((cached, b)))
    }

    /// Reads a segment-stored object body from the first intact current replica. Returns
    /// `Ok(None)` if compaction removed the segment so the caller can re-read metadata.
    pub fn read_segment_body(&self, loc: Loc, bucket: &str, key: &str, stored_len: u64) -> Result<Option<Bytes>, S3Error> {
        let (mut failure, mut missing_maybe_compacted) = (None, false);
        for (d, r) in self.replicas.iter().enumerate() {
            let Some(r) = r.read().expect("replica lock").clone().filter(|_| self.disks.meta_current(d)) else { continue };
            match r.segments.read_body(loc, bucket, key, stored_len) {
                Ok(body) => return Ok(Some(body)),
                Err(e) if e.kind() == ErrorKind::NotFound => missing_maybe_compacted = true,
                Err(e) => {
                    self.segment_damaged(loc.seg);
                    failure = Some(e.into());
                }
            }
        }
        match (missing_maybe_compacted, failure) {
            (false, Some(e)) => Err(e),
            _ => Ok(None),
        }
    }

    /// A version's metadata (the newest if `version` is None) and, if requested, the body of a
    /// segment-stored object, checked against its CRC, and the bucket's configuration. Delete
    /// markers come back as errors, as S3 reports them.
    #[allow(clippy::type_complexity)]
    pub fn get(&self, bucket: &str, key: &str, version: Option<VersionRef>, with_data: bool) -> Result<(Arc<ObjectMeta>, Option<Bytes>, Arc<BucketMeta>), S3Error> {
        // Compaction can move the body and delete its segment between our metadata read and body
        // read; a fresh snapshot then has the new location.
        for attempt in 0..3 {
            let b = self.bucket(bucket)?;
            let meta = match version {
                None => {
                    if attempt == 0
                        && let Some(cached) = self.objects.get(bucket, key)
                    {
                        cached.meta
                    } else {
                        let epoch = self.objects.epoch(bucket, key);
                        let tx = self.primary().db.begin_read()?;
                        let objs = tx.open_table(OBJECTS)?;
                        let meta = Arc::new(latest_in(&objs, bucket, key)?.ok_or_else(S3Error::no_such_key)?);
                        self.objects.insert(bucket, key, meta.clone(), epoch);
                        meta
                    }
                }
                Some(v) => {
                    let tx = self.primary().db.begin_read()?;
                    let objs = tx.open_table(OBJECTS)?;
                    Arc::new(find_version(&objs, &tx.open_table(VERSIONS)?, bucket, key, v)?.ok_or_else(S3Error::no_such_version)?)
                }
            };
            if meta.delete_marker {
                let err = if version.is_some() { S3Error::method_not_allowed() } else { S3Error::no_such_key() };
                return Err(err.with_header("x-amz-delete-marker", "true").with_header("x-amz-version-id", meta.version_id()));
            }
            let Data::Segment(loc) = meta.data else { return Ok((meta, None, b)) };
            if !with_data {
                return Ok((meta, None, b));
            }
            if let Some(body) = self.read_segment_body(loc, bucket, key, meta.stored_len())? {
                return Ok((meta, Some(body), b));
            }
        }
        Err(S3Error::internal(format!("{bucket}/{key}: segment kept moving during the read")))
    }

    pub fn list_cache_epoch(&self, bucket: &str) -> (u64, u64) {
        self.list_cache.epoch(bucket)
    }

    pub fn list_cache_get(&self, key: &ListCacheKey) -> Option<Bytes> {
        self.list_cache.get(key)
    }

    pub fn list_cache_put(&self, key: ListCacheKey, body: Bytes, epoch: (u64, u64)) {
        self.list_cache.insert(key, body, epoch);
    }

    /// Zero-copy streaming listing over `OBJECTS`: visits each live key or rolled-up common
    /// prefix directly while borrowing strings from the redb pages. Returns `(truncated, last)`.
    #[allow(clippy::too_many_arguments)]
    pub fn list_each(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: &str,
        max: usize,
        need_owner: bool,
        mut visit: impl FnMut(ListItem<'_>) -> Result<(), S3Error>,
    ) -> Result<(bool, Option<String>), S3Error> {
        self.bucket(bucket)?;
        if max == 0 {
            return Ok((false, None));
        }
        let tx = self.primary().db.begin_read()?;
        let objs = tx.open_table(OBJECTS)?;
        fn rollup<'a>(prefix: &str, delimiter: Option<&str>, key: &'a str) -> Option<&'a str> {
            let d = delimiter?;
            let i = key.get(prefix.len()..)?.find(d)?;
            Some(&key[..prefix.len() + i + d.len()])
        }
        let mut skip = if marker.starts_with(prefix) { rollup(prefix, delimiter, marker).map(str::to_owned) } else { None };
        let mut start = marker.max(prefix).to_owned();
        let mut count = 0usize;
        let mut last: Option<String> = None;
        loop {
            let mut reseek = None;
            for e in objs.range((bucket, start.as_str())..)? {
                let (k, v) = e?;
                let (b, key) = k.value();
                if b != bucket || !key.starts_with(prefix) {
                    return Ok((false, last));
                }
                if key <= marker || skip.as_deref().is_some_and(|s| key.starts_with(s)) {
                    continue;
                }
                let raw = v.value();
                let fallback;
                let item_ref = match decode_list_ref(raw, need_owner) {
                    Some(r) => r,
                    None => {
                        let lm: ListMeta = decode(raw)?;
                        let dm = lm.delete_marker;
                        fallback = ListObject::from(lm);
                        ListRef { delete_marker: dm, size: fallback.size, etag: &fallback.etag, mtime: fallback.mtime, owner: fallback.owner.as_deref(), storage_class: fallback.storage_class() }
                    }
                };
                if item_ref.delete_marker {
                    continue;
                }
                if count == max {
                    return Ok((true, last));
                }
                if let Some(cp) = rollup(prefix, delimiter, key) {
                    count += 1;
                    last = Some(cp.to_owned());
                    visit(ListItem::Prefix(cp))?;
                    reseek = Some(format!("{cp}\u{10FFFF}"));
                    skip = Some(cp.to_owned());
                    break;
                }
                count += 1;
                if count == max {
                    // Only allocate `last` when it could become the truncation marker.
                    last = Some(key.to_owned());
                }
                visit(ListItem::Key(key, item_ref))?;
            }
            match reseek {
                Some(s) => start = s,
                None => return Ok((false, last)),
            }
        }
    }

    /// Keys after `marker` starting with `prefix` whose newest version is not a delete marker,
    /// with keys sharing a `delimiter`-terminated prefix rolled up. Returns at most `max` entries.
    pub fn list(&self, bucket: &str, prefix: &str, delimiter: Option<&str>, marker: &str, max: usize) -> Result<Listing, S3Error> {
        self.bucket(bucket)?;
        let tx = self.primary().db.begin_read()?;
        let mut out = Listing::default();
        if max == 0 {
            return Ok(out); // S3 reports an empty, untruncated page
        }
        walk::<ListMeta>(&tx.open_table(OBJECTS)?, bucket, prefix, delimiter, marker, false, |m| m.delete_marker, true, |item| {
            if out.objects.len() + out.prefixes.len() == max {
                out.truncated = true;
                return Ok(false);
            }
            match item {
                Item::Key(key, meta) => {
                    out.last = Some(key.clone());
                    out.objects.push((key, meta.into()));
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
        let tx = self.primary().db.begin_read()?;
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
        walk::<Box<ObjectMeta>>(&objs, bucket, prefix, delimiter, key_marker, resume_below.is_some(), |m| m.delete_marker, false, |item| {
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
            let resume_below = resume_below.filter(|_| key == key_marker);
            if !resume_below.is_some_and(|below| latest.seq >= below) {
                if count == max {
                    out.truncated = true;
                    return Ok(false);
                }
                count += 1;
                out.entries.push(VersionEntry::Version { key: key.clone(), meta: latest, latest: true });
            }
            let Some(older_from) = resume_below.map_or(Some(0), |below| vkey(below).checked_add(1)) else { return Ok(true) };
            for e in versions.range((bucket, key.as_str(), older_from)..=(bucket, key.as_str(), u64::MAX))? {
                if count == max {
                    out.truncated = true;
                    return Ok(false);
                }
                count += 1;
                out.entries.push(VersionEntry::Version { key: key.clone(), meta: Box::new(decode(e?.1.value())?), latest: false });
            }
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn upload(&self, id: &str, bucket: &str, key: &str) -> Result<Upload, S3Error> {
        let tx = self.primary().db.begin_read()?;
        upload(&tx.open_table(UPLOADS)?, id, bucket, key)
    }

    /// The user who started upload `id`, if known.
    pub fn initiator(&self, id: &str) -> Result<Option<String>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        Ok(tx.open_table(INITIATORS)?.get(id)?.map(|v| v.value().to_owned()))
    }

    /// Parts numbered above `marker`, at most `max`; true if more follow.
    pub fn list_parts(&self, id: &str, bucket: &str, key: &str, marker: u32, max: usize) -> Result<(Vec<(u32, Part)>, bool), S3Error> {
        let tx = self.primary().db.begin_read()?;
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

    /// In-progress uploads of a bucket under `prefix`, with who started them if known, ordered by
    /// key, then upload id.
    pub fn list_uploads(&self, bucket: &str, prefix: &str) -> Result<Vec<(String, Upload, Option<String>)>, S3Error> {
        let mut out = Vec::new();
        self.each_upload(bucket, prefix, ("", ""), |id, up, initiator| {
            out.push((id.to_owned(), up, initiator));
            true
        })?;
        Ok(out)
    }

    /// Calls `f` with the bucket's uploads under `prefix`, by key and id from `from` on, with
    /// who started each, until it returns false.
    pub fn each_upload(&self, bucket: &str, prefix: &str, from: (&str, &str), mut f: impl FnMut(&str, Upload, Option<String>) -> bool) -> Result<(), S3Error> {
        let tx = self.primary().db.begin_read()?;
        bucket_meta(&tx.open_table(BUCKETS)?, bucket)?;
        let (uploads, initiators) = (tx.open_table(UPLOADS)?, tx.open_table(INITIATORS)?);
        let start = if from.0 >= prefix { from } else { (prefix, "") };
        for e in tx.open_table(UPLOAD_KEYS)?.range((bucket, start.0, start.1)..)? {
            let (k, _) = e?;
            let (b, key, id) = k.value();
            if b != bucket || !key.starts_with(prefix) {
                break;
            }
            let up = uploads.get(id)?.ok_or_else(|| S3Error::internal(format!("upload {id} is indexed but missing")))?;
            let initiator = initiators.get(id)?.map(|i| i.value().to_owned());
            if !f(id, decode(up.value())?, initiator) {
                break;
            }
        }
        Ok(())
    }

    /// Rewrites every immutable segment that is less than half live, then deletes it.
    /// Blocking: call from a plain thread.
    pub fn compact(&self) -> Result<(), S3Error> {
        let _one_at_a_time = self.compacting.lock().expect("compaction lock");
        let live: HashMap<u64, u64> = {
            let tx = self.primary().db.begin_read()?;
            let t = tx.open_table(SEGMENTS)?;
            let mut live = HashMap::new();
            for e in t.iter()? {
                let (k, v) = e?;
                live.insert(k.value(), v.value());
            }
            live
        };
        let primary = self.primary();
        let segments = &primary.segments;
        let active = segments.active();
        for seg in segments.ids()? {
            let live = live.get(&seg).copied().unwrap_or(0);
            if seg >= active || live * 2 >= segments.size(seg)? {
                continue;
            }
            if live > 0 {
                let damaged = self.damaged.lock().expect("damaged lock");
                if damaged.waiting.contains(&seg) || damaged.done.contains(&seg) {
                    continue;
                }
                drop(damaged);
                match self.move_live(seg) {
                    Err(e) if e.is_internal() => {
                        warn!("compacting segment {seg:016x}: {e}");
                        self.segment_damaged(seg);
                        continue;
                    }
                    r => r?,
                }
            }
            self.retire_segment(seg)?;
        }
        Ok(())
    }

    fn segment_damaged(&self, seg: u64) {
        let mut damaged = self.damaged.lock().expect("damaged lock");
        if !damaged.done.contains(&seg) {
            damaged.waiting.insert(seg);
        }
    }

    /// Those that hold small objects.
    fn live_segments(&self) -> Result<Vec<u64>, S3Error> {
        let tx = self.primary().db.begin_read()?;
        tx.open_table(SEGMENTS)?.iter()?.map(|e| e.map(|(k, v)| (k.value(), v.value()))).filter_map(|e| e.map(|(seg, live)| (live > 0).then_some(seg)).transpose()).collect::<Result<_, _>>().map_err(S3Error::from)
    }

    fn scrub_segments(&self, reports: &mpsc::Receiver<(u128, u64)>) {
        self.damaged.lock().expect("damaged lock").done.clear();
        let live = match self.live_segments() {
            Ok(l) => l,
            Err(e) => return warn!("cannot list segments to check: {e}"),
        };
        let (start, mut read) = (Instant::now(), 0);
        for (d, seg) in (0..self.replicas.len()).flat_map(|d| live.iter().map(move |s| (d, *s))) {
            let Some(r) = self.replicas[d].read().expect("replica lock").clone().filter(|_| self.disks.meta_current(d)) else { continue };
            match r.segments.sound(seg) {
                Ok(true) => {}
                Ok(false) => {
                    warn!("segment {seg:016x} on disk {} has a bad record", self.disks.endpoints[d]);
                    self.segment_damaged(seg);
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    let compacted_since = self.live_segments().is_ok_and(|l| !l.contains(&seg));
                    if !compacted_since {
                        warn!("segment {seg:016x} on disk {} is gone", self.disks.endpoints[d]);
                        self.segment_damaged(seg);
                    }
                }
                Err(e) => {
                    warn!("cannot read segment {seg:016x} on disk {}: {e}", self.disks.endpoints[d]);
                    self.segment_damaged(seg);
                }
            }
            read += r.segments.size(seg).unwrap_or(0);
            if !self.pace(start, read, reports) {
                return;
            }
        }
    }

    fn rewrite_damaged(&self) {
        let segs = {
            let mut damaged = self.damaged.lock().expect("damaged lock");
            let segs = std::mem::take(&mut damaged.waiting);
            damaged.done.extend(&segs);
            segs
        };
        if segs.is_empty() {
            return;
        }
        let (moved, lost) = match self.rewrite(&segs) {
            Ok(n) => n,
            Err(e) => return warn!("cannot rewrite damaged segments: {e}"),
        };
        METRICS.blobs_beyond_repair.fetch_add(lost, Ordering::Relaxed);
        if moved + lost > 0 {
            info!("rewrote {moved} small objects of damaged segments, {lost} beyond repair");
        }
    }

    fn rewrite(&self, segs: &BTreeSet<u64>) -> Result<(u64, u64), S3Error> {
        let mut found = Vec::new();
        {
            let tx = self.primary().db.begin_read()?;
            let mut add = |bucket: &str, key: &str, meta: ObjectMeta| {
                if let Data::Segment(loc) = meta.data
                    && segs.contains(&loc.seg)
                {
                    found.push((bucket.to_owned(), key.to_owned(), meta.seq, loc));
                }
            };
            for e in tx.open_table(OBJECTS)?.iter()? {
                let (k, v) = e?;
                add(k.value().0, k.value().1, decode(v.value())?);
            }
            for e in tx.open_table(VERSIONS)?.iter()? {
                let (k, v) = e?;
                add(k.value().0, k.value().1, decode(v.value())?);
            }
        }
        let (mut moved, mut lost) = (0, 0);
        for (bucket, key, seq, from) in found {
            let body = match self.small_body(&bucket, &key, seq)? {
                Some(b) => Some(b),
                None => self.disks.small_elsewhere(&bucket, &key, seq),
            };
            let Some(body) = body else {
                if self.version_by_seq(&bucket, &key, seq)?.is_some_and(|m| m.data == Data::Segment(from)) {
                    lost += 1;
                    warn!("{bucket}/{key}: no intact copy of this small object is left");
                }
                continue;
            };
            let op = Op::Relocate { bucket: bucket.clone(), key: key.clone(), seq, from };
            self.submit(op, Some((&bucket, &key, seq, &body)))?.blocking_recv().map_err(|_| stopped())??;
            moved += 1;
        }
        Ok((moved, lost))
    }

    pub fn small_body(&self, bucket: &str, key: &str, seq: u64) -> Result<Option<Vec<u8>>, S3Error> {
        let Some(meta) = self.version_by_seq(bucket, key, seq)? else { return Ok(None) };
        let Data::Segment(loc) = meta.data else { return Ok(None) };
        let copy = |d: usize| {
            let r = self.replicas[d].read().expect("replica lock").clone().filter(|_| self.disks.meta_current(d))?;
            r.segments.read_body(loc, bucket, key, meta.stored_len()).ok()
        };
        Ok((0..self.replicas.len()).filter_map(copy).find(|b| check_body(bucket, key, &meta, b).is_ok()).map(|b| b.to_vec()))
    }

    fn move_live(&self, seg: u64) -> Result<(), S3Error> {
        let mut pending = Vec::new();
        let mut pending_bytes = 0;
        let mut read: Option<(redb::ReadTransaction, usize)> = None;
        #[cfg(not(test))]
        let (start, mut moved) = (Instant::now(), 0usize);
        segment::scan(&self.primary().segments.path(seg), 0, |rec| -> Result<(), S3Error> {
            let old = Loc { seg, offset: rec.offset };
            if read.as_ref().is_none_or(|(_, n)| *n >= 64) {
                read = Some((self.primary().db.begin_read()?, 0));
            }
            let (tx, n) = read.as_mut().expect("read transaction set above");
            *n += 1;
            let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
            let Some(current) = body_at(&objs, &versions, &rec.bucket, &rec.key, rec.proposed_seq, old)? else {
                return Ok(()); // garbage: deleted, or a record whose write never committed
            };
            // Refuse to propagate a corrupt body: the healer looks for an intact copy.
            check_body(&rec.bucket, &rec.key, &current, &rec.body)?;
            pending_bytes += rec.body.len();
            let op = Op::Relocate { bucket: rec.bucket.clone(), key: rec.key.clone(), seq: current.seq, from: old };
            pending.push(self.submit(op, Some((&rec.bucket, &rec.key, current.seq, &rec.body)))?);
            if pending_bytes >= COMPACT_CHUNK || pending.len() >= COMPACT_OPS {
                read = None;
                wait_all(&mut pending)?;
                #[cfg(not(test))]
                {
                    moved += pending_bytes;
                    let due = start + Duration::from_secs_f64(moved as f64 / (COMPACT_MIBPS * MIB));
                    if let Some(wait) = due.checked_duration_since(Instant::now()) {
                        std::thread::sleep(wait);
                    }
                }
                pending_bytes = 0;
            }
            Ok(())
        })?;
        drop(read);
        wait_all(&mut pending)
    }

    fn retire_segment(&self, seg: u64) -> Result<(), S3Error> {
        // Retiring forces a checkpoint, so replay never needs this segment again.
        let Outcome::Retired(retired) = self.submit(Op::Retire { seg }, None)?.blocking_recv().map_err(|_| stopped())?? else {
            unreachable!("retiring reports whether it did")
        };
        if retired {
            for (d, r) in self.replicas.iter().enumerate() {
                if let Some(r) = r.read().expect("replica lock").as_ref()
                    && let Err(e) = r.segments.remove(seg)
                    && e.kind() != ErrorKind::NotFound
                {
                    self.disks.fail(d, &e);
                }
            }
        } else {
            warn!("segment {seg:016x} still has live records after compaction; keeping it");
        }
        Ok(())
    }
}

fn body_at(
    objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>,
    bucket: &str,
    key: &str,
    seq: u64,
    loc: Loc,
) -> Result<Option<ObjectMeta>, S3Error> {
    let here = |m: &ObjectMeta| m.data == Data::Segment(loc);
    if let Some(l) = latest_in(objs, bucket, key)?.filter(here) {
        return Ok(Some(l));
    }
    for e in versions.range((bucket, key, 0)..=(bucket, key, vkey(seq)))? {
        let m: ObjectMeta = decode(e?.1.value())?;
        if here(&m) {
            return Ok(Some(m));
        }
    }
    Ok(None)
}

fn find_seq(objs: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>, versions: &impl ReadableTable<(&'static str, &'static str, u64), &'static [u8]>, bucket: &str, key: &str, seq: u64) -> Result<Option<ObjectMeta>, S3Error> {
    if let Some(l) = latest_in(objs, bucket, key)?
        && l.seq == seq
    {
        return Ok(Some(l));
    }
    versions.get((bucket, key, vkey(seq)))?.map(|g| decode(g.value())).transpose()
}

/// For a job the committer never got. Once it has one, losing the reply means the job may
/// still have been logged or committed: `unknown_outcome`, so its blobs stay.
fn stopped() -> S3Error {
    S3Error::new(hyper::StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "writes have stopped until a restart; the server log says why")
}

fn wait_all(pending: &mut Vec<oneshot::Receiver<Result<Outcome, S3Error>>>) -> Result<(), S3Error> {
    for rx in pending.drain(..) {
        rx.blocking_recv().map_err(|_| stopped().unknown_outcome())??;
    }
    Ok(())
}

/// Detects corruption of segment-stored bodies: their ETag is their MD5. Encrypted bodies are
/// checked by their GCM tags when decrypted instead.
fn check_body(bucket: &str, key: &str, meta: &ObjectMeta, body: &[u8]) -> Result<(), S3Error> {
    if meta.sse.is_none() && crate::hex::encode(Md5::digest(body)) != meta.etag {
        return Err(S3Error::internal(format!("{bucket}/{key}: stored body does not match its checksum")));
    }
    Ok(())
}

/// A change to the metadata, as logged and applied. Inputs that are not deterministic (time,
/// ids, sequence numbers) are chosen before logging, so applying the same ops to the same state
/// always gives the same result: that is what makes replay after a crash correct.
/// Variants are encoded by name (see `codec.rs`): new ones may go anywhere, and none is renamed,
/// here or in any enum an op carries, or existing logs and snapshots stop decoding.
#[derive(Serialize, Deserialize)]
pub(crate) enum Op {
    CreateBucket { bucket: String, created: i64, object_lock: bool, owner: String, acl: Option<Acl> },
    DeleteBucket { bucket: String },
    UpdateBucket { bucket: String, change: BucketChange },
    UpdateVersion { bucket: String, key: String, version: Option<VersionRef>, change: VersionChange },
    /// A new version; if its data is `Data::Segment`, its body is in the op's own record.
    Put { bucket: String, key: String, meta: ObjectMeta, expect: Expect },
    /// `now` decides whether retention periods have passed.
    Delete { bucket: String, targets: Vec<DeleteTarget>, now: i64 },
    CreateUpload { id: String, upload: Upload },
    PutPart { id: String, bucket: String, key: String, number: u32, part: Part },
    CompleteUpload { id: String, bucket: String, key: String, parts: Vec<ChosenPart>, want_checksum: Option<String>, proposed_seq: u64, expect: Expect },
    AbortUpload { id: String, bucket: String, key: String },
    /// Compaction copied the body of version `seq` from `from` into this op's record.
    Relocate { bucket: String, key: String, seq: u64, from: Loc },
    Retire { seg: u64 },
    /// Event records to deliver, as (webhook ARN, record).
    QueueEvents { events: Vec<(String, Vec<u8>)> },
    /// A webhook received its records up to number `upto`.
    EventsSent { arn: String, upto: u64 },
    PutUser { user: IamUser },
    DeleteUser { id: String },
    PutPolicy { name: String, raw: String },
    DeletePolicy { name: String },
    PutGroup { group: IamGroup },
    DeleteGroup { name: String },
    /// Sets and removes settings in `SETTINGS` at once. Setting [`SITE`] turns versioning on in
    /// every bucket.
    PutSettings { set: Vec<(String, String)>, remove: Vec<String> },
    /// The users, policies and groups a peer site sent, and the digest they now agree on; still
    /// read in logs that 1.0.0 wrote.
    ReplaceIam { iam: Iam, synced: String },
    /// A lifecycle transition copied the body of version `seq` to a remote tier.
    Transition { bucket: String, key: String, seq: u64, tiered: Tiered },
    /// Ended the records of the Raft entries a node applied, through entry `index` of `term`;
    /// still read in logs written before `Entry`.
    Applied { index: u64, term: u64 },
    /// Starts or stops emptying the pool with `tag`.
    Drain { tag: u16, on: bool },
    /// Points the reference to blob `from` at its copy `to` in another pool.
    Rehome { at: BlobAt, from: u128, to: u128 },
    /// Starts a node's apply of Raft entries through `index` (of `term`), whose `ops` records
    /// follow. Replay applies them only all together, with this record: a torn tail of them is
    /// dropped, and Raft applies the entries again. (`Applied`, which ended the ops instead,
    /// left a torn tail applied and then applied it a second time.)
    Entry { index: u64, term: u64, ops: u32 },
    /// Expires versions as a lifecycle scan under `rules` saw them; see [`expire`].
    Expire { bucket: String, rules: Vec<lifecycle::Rule>, targets: Vec<Expiry>, now: i64 },
    /// `Drain`, refused if it would leave none of `pools` to write to.
    DrainOf { tag: u16, on: bool, pools: Vec<u16> },
    /// Sets record `number` of `arn`'s queue aside, after `attempts` failed, the last with `error`.
    ParkEvent { arn: String, number: u64, attempts: u32, error: String, at: i64 },
    /// Puts records set aside back at the end of their queues (`retry`), or deletes them: all,
    /// all of `arn`'s, or its record `number`.
    Unpark { arn: Option<String>, number: Option<u64>, retry: bool },
    /// `CreateUpload`, recording the user who started it.
    CreateUploadBy { id: String, upload: Upload, initiator: String },
    /// `CreateBucket`, with ownership controls.
    CreateBucketOwned { bucket: String, created: i64, object_lock: bool, owner: String, acl: Option<Acl>, ownership: Ownership },
    /// A `Put` of a version without encryption, from a node that took the request without
    /// catching up first: refused, for a retry, if the bucket encrypts by default.
    PutEncryptionChecked { bucket: String, key: String, meta: ObjectMeta, expect: Expect },
    /// `op`, a `Put`, `PutEncryptionChecked`, `Delete` or `CompleteUploadAt`, with the event
    /// records and replication jobs it makes queued in the same transaction.
    Notified { op: Box<Op>, notice: Notice },
    NotifiedWithoutReplication { op: Box<Op>, notice: Notice },
    /// Unknown to 1.0.2 and older, whose nodes stop at an op they cannot read: [`PAST_1_0_2`].
    Replicated { op: Box<Op>, notice: Notice, written: Written },
    CompleteUploadAt { id: String, bucket: String, key: String, parts: Vec<ChosenPart>, want_checksum: Option<String>, proposed_seq: u64, expect: Expect, mtime: i64 },
    Job { id: String, change: batch::Change },
}

fn notified(op: Op, notice: Option<Notice>) -> Op {
    match notice {
        Some(mut notice) => match std::mem::take(&mut notice.origin.source) {
            Source::ReplicaOf(written) => Op::Replicated { op: Box::new(op), notice, written },
            Source::UndatedReplica => Op::NotifiedWithoutReplication { op: Box::new(op), notice },
            Source::Client => Op::Notified { op: Box::new(op), notice },
        },
        None => op,
    }
}

/// The request a version change came from, for its event records.
#[derive(Serialize, Deserialize)]
pub struct Notice {
    pub event: Option<String>,
    pub origin: notify::Origin,
    pub at: i64,
}

/// A version lifecycle rules expire, as the scan saw it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Expiry {
    pub key: String,
    pub version: VersionRef,
    /// The version's sequence number: a replacement under the same version id ("null") has
    /// another.
    pub seq: u64,
    pub tags: Tags,
    /// Seen current: expiring it deletes the key (adds a delete marker, if versioned), and only
    /// while it stays current.
    pub current: bool,
    pub proposed_marker_seq: u64,
    /// Deletes exactly this version, current or not, leaving no delete marker: a rule removing
    /// every version of a key.
    #[serde(default)]
    pub purge: bool,
}

/// Where the metadata references a blob.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum BlobAt {
    Version { bucket: String, key: String, seq: u64 },
    Part { upload: String, number: u32 },
}

/// One key or version to delete; `seq` numbers the delete marker it may add.
#[derive(Serialize, Deserialize, Clone)]
pub struct DeleteTarget {
    pub key: String,
    pub version: Option<VersionRef>,
    pub proposed_seq: u64,
    pub expect: Expect,
    /// x-amz-bypass-governance-retention: GOVERNANCE retention does not protect the version.
    pub bypass_governance: bool,
}

pub(crate) enum Outcome {
    Done,
    Put(Vec<Blob>, Option<String>, u64),
    /// A replica older than the version here, not stored; what it leaves unreferenced.
    Superseded(Vec<Blob>),
    Deleted(Vec<Result<Deleted, S3Error>>),
    /// Of the versions a lifecycle scan chose, each one still unchanged: its key, whether it was
    /// a noncurrent version, and how deleting it went.
    Expired(Expired),
    Garbage(Vec<Blob>),
    Completed(Completed),
    Retired(bool),
    Version(String),
    Count(u64),
}

impl Outcome {
    /// Blobs the op stopped referencing.
    fn garbage(self) -> Vec<Blob> {
        match self {
            Outcome::Put(g, ..) | Outcome::Superseded(g) | Outcome::Garbage(g) => g,
            Outcome::Completed(c) => c.garbage,
            Outcome::Deleted(results) => results.into_iter().flatten().flat_map(|d| d.garbage).collect(),
            Outcome::Expired(results) => results.into_iter().filter_map(|(.., r)| r.ok()).flat_map(|d| d.garbage).collect(),
            Outcome::Done | Outcome::Retired(_) | Outcome::Version(_) | Outcome::Count(_) => Vec::new(),
        }
    }
}

/// Applies an op whose record is at `loc`. Each op checks everything that can fail with a
/// client error before its first write, so a failed op changes nothing.
fn apply_op(tx: &WriteTransaction, op: Op, loc: Loc) -> Result<Outcome, S3Error> {
    Ok(match op {
        Op::CreateBucket { bucket, created, object_lock, owner, acl } => create_bucket(tx, &bucket, created, object_lock, owner, acl, None).map(|()| Outcome::Done)?,
        Op::CreateBucketOwned { bucket, created, object_lock, owner, acl, ownership } => {
            create_bucket(tx, &bucket, created, object_lock, owner, acl, Some(ownership)).map(|()| Outcome::Done)?
        }
        Op::DeleteBucket { bucket } => Outcome::Garbage(delete_bucket(tx, &bucket)?),
        Op::UpdateBucket { bucket, change } => update_bucket(tx, &bucket, change).map(|()| Outcome::Done)?,
        Op::UpdateVersion { bucket, key, version, change } => Outcome::Version(update_version(tx, &bucket, &key, version, change)?),
        Op::Put { bucket, key, meta, expect } => apply_put(tx, &bucket, &key, meta, &expect, loc, false)?,
        Op::PutEncryptionChecked { bucket, key, meta, expect } => apply_put(tx, &bucket, &key, meta, &expect, loc, true)?,
        Op::Delete { bucket, targets, now } => {
            let mut results = Vec::with_capacity(targets.len());
            for t in targets {
                match delete(tx, &bucket, &t.key, t.version, t.proposed_seq, &t.expect, t.bypass_governance, now) {
                    Err(e) if e.is_internal() => return Err(e),
                    r => results.push(r),
                }
            }
            Outcome::Deleted(results)
        }
        Op::Expire { bucket, rules, targets, now } => Outcome::Expired(expire(tx, &bucket, &rules, targets, now)?),
        Op::CreateUpload { id, upload } => create_upload(tx, &id, &upload, None).map(|()| Outcome::Done)?,
        Op::CreateUploadBy { id, upload, initiator } => create_upload(tx, &id, &upload, Some(&initiator)).map(|()| Outcome::Done)?,
        Op::PutPart { id, bucket, key, number, part } => Outcome::Garbage(put_part(tx, &id, &bucket, &key, number, &part)?),
        Op::CompleteUpload { id, bucket, key, parts, want_checksum, proposed_seq, expect } => {
            Outcome::Completed(complete_upload(tx, &id, &bucket, &key, &parts, want_checksum.as_deref(), proposed_seq, &expect, unix_ms())?)
        }
        Op::CompleteUploadAt { id, bucket, key, parts, want_checksum, proposed_seq, expect, mtime } => {
            Outcome::Completed(complete_upload(tx, &id, &bucket, &key, &parts, want_checksum.as_deref(), proposed_seq, &expect, mtime)?)
        }
        Op::AbortUpload { id, bucket, key } => Outcome::Garbage(abort_upload(tx, &id, &bucket, &key)?),
        Op::Relocate { bucket, key, seq, from } => relocate(tx, &bucket, &key, seq, from, loc).map(|()| Outcome::Done)?,
        Op::Retire { seg } => Outcome::Retired(retire(tx, seg)?),
        Op::Transition { bucket, key, seq, tiered } => Outcome::Garbage(transition(tx, &bucket, &key, seq, tiered)?),
        Op::DrainOf { tag, on, pools } => {
            let draining = drain_tags(&tx.open_table(META)?)?;
            if on && pools.iter().all(|p| *p == tag || draining.contains(p)) {
                return Err(S3Error::new(hyper::StatusCode::CONFLICT, "Conflict", "Decommissioning that pool would leave none to write to"));
            }
            return apply_op(tx, Op::Drain { tag, on }, loc);
        }
        Op::Drain { tag, on } => {
            let mut meta = tx.open_table(META)?;
            let key = format!("{DRAIN}{tag:04x}");
            if on {
                meta.insert(key.as_str(), 1)?;
            } else {
                meta.remove(key.as_str())?;
            }
            Outcome::Done
        }
        Op::Rehome { at, from, to } => Outcome::Garbage(rehome(tx, &at, from, to)?),
        Op::Notified { op, notice } => apply_notified(tx, *op, &notice, loc, true)?,
        Op::NotifiedWithoutReplication { op, notice } => apply_notified(tx, *op, &notice, loc, false)?,
        Op::Replicated { mut op, notice, written } => {
            give_time_of_original(&mut op, &written);
            match superseded(tx, &mut op, &written)? {
                Some(skipped) => skipped,
                None => apply_notified(tx, *op, &notice, loc, false)?,
            }
        }
        Op::Applied { index, term } | Op::Entry { index, term, .. } => {
            let mut meta = tx.open_table(META)?;
            meta.insert("raft_index", index)?;
            meta.insert("raft_term", term)?;
            Outcome::Done
        }
        Op::QueueEvents { events } => queue_events(tx, events).map(|()| Outcome::Done)?,
        Op::EventsSent { arn, upto } => {
            tx.open_table(EVENTS)?.retain_in((arn.as_str(), 0)..=(arn.as_str(), upto), |_, _| false)?;
            Outcome::Done
        }
        Op::ParkEvent { arn, number, attempts, error, at } => {
            let mut events = tx.open_table(EVENTS)?;
            let record = events.get((arn.as_str(), number))?.map(|g| g.value().to_vec()).ok_or_else(|| no_such_record(&arn, number))?;
            events.remove((arn.as_str(), number))?;
            tx.open_table(PARKED)?.insert((arn.as_str(), number), encode(&Parked { record, attempts, error, at })?.as_slice())?;
            Outcome::Done
        }
        Op::Unpark { arn, number, retry } => Outcome::Count(unpark(tx, arn, number, retry)?),
        Op::PutUser { user } => {
            // Checked here, not only by the admin API, which checks against one node's users:
            // two nodes, or a user racing the delete of its policy, must not store a set that
            // no node can load.
            let mut users = tx.open_table(IAM_USERS)?;
            let keys = |u: &IamUser| std::iter::once(u.access_key.clone()).chain(u.keys.iter().map(|k| k.access_key.clone())).collect::<Vec<_>>();
            let mine = keys(&user);
            if (1..mine.len()).any(|i| mine[..i].contains(&mine[i])) {
                return Err(S3Error::new(hyper::StatusCode::CONFLICT, "Conflict", format!("User {} repeats an access key", user.id)));
            }
            for e in users.iter()? {
                let other: IamUser = decode(e?.1.value())?;
                if other.id != user.id && keys(&other).iter().any(|k| mine.contains(k)) {
                    return Err(S3Error::new(hyper::StatusCode::CONFLICT, "Conflict", format!("User {} has that access key", other.id)));
                }
            }
            known_policies(tx, &user.policies)?;
            users.insert(user.id.as_str(), encode(&user)?.as_slice())?;
            Outcome::Done
        }
        Op::DeleteUser { id } => {
            tx.open_table(IAM_USERS)?.remove(id.as_str())?.ok_or_else(|| no_such_entity("user", &id))?;
            let mut groups = tx.open_table(IAM_GROUPS)?;
            let mut left = Vec::new();
            for e in groups.iter()? {
                let mut g: IamGroup = decode(e?.1.value())?;
                if g.members.contains(&id) {
                    g.members.retain(|m| *m != id);
                    left.push(g);
                }
            }
            for g in left {
                groups.insert(g.name.as_str(), encode(&g)?.as_slice())?;
            }
            Outcome::Done
        }
        Op::PutPolicy { name, raw } => {
            tx.open_table(IAM_POLICIES)?.insert(name.as_str(), raw.as_str())?;
            Outcome::Done
        }
        Op::DeletePolicy { name } => {
            for e in tx.open_table(IAM_USERS)?.iter()? {
                let user: IamUser = decode(e?.1.value())?;
                if user.policies.contains(&name) {
                    return Err(S3Error::new(hyper::StatusCode::CONFLICT, "DeleteConflict", format!("Policy {name} is attached to user {}", user.id)));
                }
            }
            for e in tx.open_table(IAM_GROUPS)?.iter()? {
                let group: IamGroup = decode(e?.1.value())?;
                if group.policies.contains(&name) {
                    return Err(S3Error::new(hyper::StatusCode::CONFLICT, "DeleteConflict", format!("Policy {name} is attached to group {}", group.name)));
                }
            }
            tx.open_table(IAM_POLICIES)?.remove(name.as_str())?.ok_or_else(|| no_such_entity("policy", &name))?;
            Outcome::Done
        }
        Op::PutGroup { group } => {
            known_policies(tx, &group.policies)?;
            tx.open_table(IAM_GROUPS)?.insert(group.name.as_str(), encode(&group)?.as_slice())?;
            Outcome::Done
        }
        Op::DeleteGroup { name } => {
            tx.open_table(IAM_GROUPS)?.remove(name.as_str())?.ok_or_else(|| no_such_entity("group", &name))?;
            Outcome::Done
        }
        Op::Job { id, change } => {
            let mut jobs = tx.open_table(JOBS)?;
            let current = jobs.get(id.as_str())?.map(|g| decode(g.value())).transpose()?;
            match batch::apply(current, &id, change)? {
                Some(job) => jobs.insert(id.as_str(), encode(&job)?.as_slice())?,
                None => jobs.remove(id.as_str())?,
            };
            Outcome::Done
        }
        Op::PutSettings { set, remove } => {
            let mut settings = tx.open_table(SETTINGS)?;
            for name in &remove {
                settings.remove(name.as_str())?;
            }
            for (name, value) in &set {
                settings.insert(name.as_str(), value.as_str())?;
            }
            if set.iter().any(|(n, _)| n == SITE) {
                let mut buckets = tx.open_table(BUCKETS)?;
                let mut off = Vec::new();
                for e in buckets.iter()? {
                    let (k, v) = e?;
                    let mut meta: BucketMeta = decode(v.value())?;
                    if meta.versioning != Versioning::Enabled {
                        meta.versioning = Versioning::Enabled;
                        off.push((k.value().to_owned(), meta));
                    }
                }
                for (name, meta) in off {
                    buckets.insert(name.as_str(), encode(&meta)?.as_slice())?;
                }
            }
            Outcome::Done
        }
        Op::ReplaceIam { iam, synced } => {
            let named = |p: &String| crate::policy::BUILTIN.iter().any(|(n, _)| n == p) || iam.policies.iter().any(|(n, _)| n == p);
            if let Some(p) = iam.users.iter().flat_map(|u| &u.policies).chain(iam.groups.iter().flat_map(|g| &g.policies)).find(|p| !named(p)) {
                return Err(no_such_entity("policy", p));
            }
            let mut policies = tx.open_table(IAM_POLICIES)?;
            policies.retain(|_, _| false)?;
            for (name, raw) in &iam.policies {
                policies.insert(name.as_str(), raw.as_str())?;
            }
            let mut users = tx.open_table(IAM_USERS)?;
            users.retain(|_, _| false)?;
            for u in &iam.users {
                users.insert(u.id.as_str(), encode(u)?.as_slice())?;
            }
            let mut groups = tx.open_table(IAM_GROUPS)?;
            groups.retain(|_, _| false)?;
            for g in &iam.groups {
                groups.insert(g.name.as_str(), encode(g)?.as_slice())?;
            }
            tx.open_table(SETTINGS)?.insert(SITE_SYNCED, synced.as_str())?;
            Outcome::Done
        }
    })
}

fn known_policies(tx: &WriteTransaction, names: &[String]) -> Result<(), S3Error> {
    let policies = tx.open_table(IAM_POLICIES)?;
    for p in names {
        if !crate::policy::BUILTIN.iter().any(|(n, _)| n == p) && policies.get(p.as_str())?.is_none() {
            return Err(no_such_entity("policy", p));
        }
    }
    Ok(())
}

/// The versions an op creates or removes, before it applies.
enum About {
    Created { key: String, size: u64, etag: String },
    Completed { key: String },
    Deleted(Vec<(String, bool)>),
    /// Its outcome names them.
    Expired,
}

/// The bucket and versions of an op that creates or removes versions; None for other ops.
fn about(op: &Op) -> Option<(String, About)> {
    Some(match op {
        Op::Put { bucket, key, meta, .. } | Op::PutEncryptionChecked { bucket, key, meta, .. } => (bucket.clone(), About::Created { key: key.clone(), size: meta.size, etag: meta.etag.clone() }),
        Op::CompleteUpload { bucket, key, .. } | Op::CompleteUploadAt { bucket, key, .. } => (bucket.clone(), About::Completed { key: key.clone() }),
        Op::Delete { bucket, targets, .. } => (bucket.clone(), About::Deleted(targets.iter().map(|t| (t.key.clone(), t.version.is_some())).collect())),
        Op::Expire { bucket, .. } => (bucket.clone(), About::Expired),
        _ => return None,
    })
}

/// The events of an op [`about`] described, from its outcome; `created` names those of created
/// versions. `of_missing`: also those of conditional deletes that found nothing, as 1.0.2 has them.
fn events<'a>(about: &'a About, created: &'a str, outcome: &'a Outcome, of_missing: bool) -> Vec<notify::Event<'a>> {
    match (about, outcome) {
        (_, Outcome::Superseded(_)) => Vec::new(),
        (About::Created { key, size, etag }, Outcome::Put(_, version_id, seq)) => {
            vec![notify::Event { name: created, key, created: Some((*size, etag)), version_id: version_id.as_deref(), seq: *seq }]
        }
        (About::Completed { key }, Outcome::Completed(c)) => {
            c.new_version_seq.map(|seq| notify::Event { name: created, key, created: Some((c.size, &c.etag)), version_id: c.version_id.as_deref(), seq }).into_iter().collect()
        }
        (About::Deleted(keys), Outcome::Deleted(results)) => keys.iter().zip(results).filter_map(|((key, versioned), r)| Some(deleted_event(key, *versioned, r.as_ref().ok().filter(|d| of_missing || !d.missing)?))).collect(),
        (About::Expired, Outcome::Expired(results)) => results
            .iter()
            .filter_map(|(key, versioned, r)| {
                let e = deleted_event(key, *versioned, r.as_ref().ok()?);
                Some(notify::Event { name: if e.name.ends_with("DeleteMarkerCreated") { "s3:LifecycleExpiration:DeleteMarkerCreated" } else { "s3:LifecycleExpiration:Delete" }, ..e })
            })
            .collect(),
        _ => unreachable!("each op reports its own kind of outcome"),
    }
}

fn writes(op: &mut Op) -> Option<(&str, &str, &mut i64)> {
    match op {
        Op::Put { bucket, key, meta, .. } | Op::PutEncryptionChecked { bucket, key, meta, .. } => Some((bucket, key, &mut meta.mtime)),
        Op::CompleteUploadAt { bucket, key, mtime, .. } => Some((bucket, key, mtime)),
        Op::Delete { bucket, targets, now } => match &targets[..] {
            [t] if t.version.is_none() => Some((bucket, &t.key, now)),
            _ => None,
        },
        _ => None,
    }
}

fn site(tx: &WriteTransaction) -> Result<Option<String>, S3Error> {
    Ok(tx.open_table(SETTINGS)?.get(SITE)?.map(|v| v.value().to_owned()))
}

fn past_1_0_2(tx: &WriteTransaction) -> Result<bool, S3Error> {
    Ok(tx.open_table(SETTINGS)?.get(PAST_1_0_2)?.is_some())
}

fn give_time_of_original(op: &mut Op, written: &Written) {
    if let Some((.., time)) = writes(op) {
        *time = written.at_ms;
    }
}

/// Where writes also go the other way, a replica no newer than the version here is not stored, so
/// that both servers end up with the newest. Returns the outcome of leaving it out.
fn superseded(tx: &WriteTransaction, op: &mut Op, written: &Written) -> Result<Option<Outcome>, S3Error> {
    let Some((bucket, key, _)) = writes(op) else { return Ok(None) };
    let both_ways = site(tx)?.is_some() || !require_bucket(tx, bucket)?.replication.is_empty();
    if !both_ways || latest_in(&tx.open_table(OBJECTS)?, bucket, key)?.is_none_or(|l| written.is_newer_than(&Written { at_ms: l.mtime, etag: l.etag })) {
        return Ok(None);
    }
    Ok(Some(Outcome::Superseded(match op {
        Op::Put { meta, .. } | Op::PutEncryptionChecked { meta, .. } => meta.blobs().to_vec(),
        Op::CompleteUploadAt { id, bucket, key, .. } => match abort_upload(tx, id, bucket, key) {
            Err(e) if e.code == "NoSuchUpload" => Vec::new(),
            r => r?,
        },
        _ => Vec::new(),
    })))
}

fn apply_notified(tx: &WriteTransaction, mut op: Op, notice: &Notice, loc: Loc, replicate: bool) -> Result<Outcome, S3Error> {
    let (bucket, about) = about(&op).ok_or_else(|| S3Error::internal("only version changes are notified"))?;
    let (site, past_1_0_2) = (site(tx)?, past_1_0_2(tx)?);
    if replicate
        && past_1_0_2
        && let Some((bucket, key, time)) = writes(&mut op)
        && (site.is_some() || bucket_meta(&tx.open_table(BUCKETS)?, bucket)?.replication.iter().any(|r| r.enabled))
        && let Some(l) = latest_in(&tx.open_table(OBJECTS)?, bucket, key)?
    {
        // Newer than what it replaces, also if that came from a server whose clock is ahead.
        *time = (*time).max(l.mtime + 1);
    }
    let created = match about {
        About::Deleted(_) | About::Expired => "",
        _ => notice.event.as_deref().ok_or_else(|| S3Error::internal("a notice of a created version names no event"))?,
    };
    let outcome = apply_op(tx, op, loc)?;
    let events = events(&about, created, &outcome, !past_1_0_2);
    let b = bucket_meta(&tx.open_table(BUCKETS)?, &bucket)?;
    let mut records: Vec<_> = events.iter().flat_map(|e| notify::records(&b.notification, &bucket, &b.owner, &notice.origin, e, notice.at)).collect();
    if replicate {
        records.extend(events.iter().filter_map(|e| replicate::records(&b.replication, &bucket, e, past_1_0_2)));
        if let Some(site) = site {
            let mirror = [replicate::Rule { id: String::new(), enabled: true, prefix: String::new(), remote: site, bucket: bucket.clone(), delete_markers: true, existing: false }];
            records.extend(events.iter().filter_map(|e| replicate::records(&mirror, &bucket, e, past_1_0_2)));
        }
    }
    queue_events(tx, records)?;
    Ok(outcome)
}

/// Removing a delete marker is a Delete, as on S3: it creates none, and replication must not
/// delete the key for it.
fn deleted_event<'a>(key: &'a str, versioned: bool, d: &'a Deleted) -> notify::Event<'a> {
    let name = if d.delete_marker && !versioned { "s3:ObjectRemoved:DeleteMarkerCreated" } else { "s3:ObjectRemoved:Delete" };
    notify::Event { name, key, created: None, version_id: d.version_id.as_deref(), seq: d.seq }
}

fn queue_events(tx: &WriteTransaction, events: Vec<(String, Vec<u8>)>) -> Result<(), S3Error> {
    let mut meta = tx.open_table(META)?;
    let mut n = meta.get("events")?.map_or(0, |g| g.value());
    let mut t = tx.open_table(EVENTS)?;
    for (arn, record) in events {
        n += 1;
        t.insert((arn.as_str(), n), record.as_slice())?;
    }
    meta.insert("events", n)?;
    Ok(())
}

fn no_such_record(arn: &str, number: u64) -> S3Error {
    no_such_entity("record", &format!("{number} of {arn}"))
}

/// Takes records set aside out of `parked_events`: all, all of `arn`'s, or its record `number`;
/// with `retry`, back into their queues, renumbered behind what waits there, so a delivery
/// loop's removal of the records it sent can't take them. Returns how many.
fn unpark(tx: &WriteTransaction, arn: Option<String>, number: Option<u64>, retry: bool) -> Result<u64, S3Error> {
    if arn.is_none() && number.is_some() {
        return Err(S3Error::invalid_argument("A record number needs its target"));
    }
    let mut parked = tx.open_table(PARKED)?;
    let mut chosen = Vec::new();
    // Scans every record set aside, even for one; range over the key if that grows large.
    for e in parked.iter()? {
        let (k, v) = e?;
        let (a, n) = k.value();
        if arn.as_deref().is_none_or(|x| x == a) && number.is_none_or(|x| x == n) {
            chosen.push((a.to_owned(), n, decode::<Parked>(v.value())?.record));
        }
    }
    if let (Some(a), Some(n), true) = (&arn, number, chosen.is_empty()) {
        return Err(no_such_record(a, n));
    }
    for (a, n, _) in &chosen {
        parked.remove((a.as_str(), *n))?;
    }
    let count = chosen.len() as u64;
    if retry {
        queue_events(tx, chosen.into_iter().map(|(a, _, record)| (a, record)).collect())?;
    }
    Ok(count)
}

fn count_by_target(t: &impl ReadableTable<(&'static str, u64), &'static [u8]>) -> Result<BTreeMap<String, u64>, S3Error> {
    let mut out: BTreeMap<String, u64> = BTreeMap::new();
    for e in t.iter()? {
        let k = e?.0;
        let arn = k.value().0;
        match out.get_mut(arn) {
            Some(c) => *c += 1,
            None => drop(out.insert(arn.to_owned(), 1)),
        }
    }
    Ok(out)
}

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
    let mut uploads = tx.open_table(UPLOADS)?;
    if let Some(up) = uploads.remove(id)?.map(|v| decode::<Upload>(v.value())).transpose()? {
        tx.open_table(UPLOAD_KEYS)?.remove((up.bucket.as_str(), up.key.as_str(), id))?;
    }
    tx.open_table(INITIATORS)?.remove(id)?;
    let mut t = tx.open_table(PARTS)?;
    for n in part_numbers {
        t.remove((id, n))?;
    }
    Ok(())
}

/// Tracks how many bytes of a segment are still referenced, which drives compaction.
fn count_live(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta, add: bool) -> Result<(), S3Error> {
    if let Data::Segment(loc) = meta.data {
        let len = segment::record_len(bucket, key, meta.stored_len());
        let mut t = tx.open_table(SEGMENTS)?;
        let live = t.get(loc.seg)?.map_or(0, |g| g.value());
        t.insert(loc.seg, if add { live + len } else { live.saturating_sub(len) })?;
    }
    Ok(())
}

fn no_such_entity(kind: &str, name: &str) -> S3Error {
    S3Error::new(hyper::StatusCode::NOT_FOUND, "NoSuchEntity", format!("The {kind} {name} does not exist"))
}

fn count_usage(tx: &WriteTransaction, bucket: &str, meta: &ObjectMeta, add: bool) -> Result<(), S3Error> {
    let mut t = tx.open_table(USAGE)?;
    let (bytes, versions) = t.get(bucket)?.map_or((0, 0), |g| g.value());
    let next = if add { (bytes + meta.size, versions + 1) } else { (bytes.saturating_sub(meta.size), versions.saturating_sub(1)) };
    t.insert(bucket, next)?;
    Ok(())
}

/// Forgets a version's data: its segment bytes become garbage, its blobs are returned, its
/// remote copy is queued for deletion and its bucket's usage drops.
fn release(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta, garbage: &mut Vec<Blob>) -> Result<(), S3Error> {
    count_live(tx, bucket, key, meta, false)?;
    count_usage(tx, bucket, meta, false)?;
    garbage.extend_from_slice(meta.blobs());
    if let Data::Remote(t) = &meta.data {
        queue_events(tx, vec![replicate::delete_job(&t.remote, &t.bucket, &t.key)])?;
    }
    Ok(())
}

/// Points version `seq` at its copy on a remote tier and returns the blobs it no longer needs.
/// If the version was deleted or moved meanwhile, the copy is queued for deletion instead.
fn transition(tx: &WriteTransaction, bucket: &str, key: &str, seq: u64, tiered: Tiered) -> Result<Vec<Blob>, S3Error> {
    let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
    let latest = latest_in(&objs, bucket, key)?.is_some_and(|l| l.seq == seq);
    let current = find_seq(&objs, &versions, bucket, key, seq)?;
    drop((objs, versions));
    let Some(current) = current.filter(ObjectMeta::tierable) else {
        queue_events(tx, vec![replicate::delete_job(&tiered.remote, &tiered.bucket, &tiered.key)])?;
        return Ok(Vec::new());
    };
    let garbage = current.blobs().to_vec();
    let moved = ObjectMeta { data: Data::Remote(Box::new(tiered)), ..current };
    if latest { set_latest(tx, bucket, key, &moved)? } else { set_older(tx, bucket, key, &moved)? }
    Ok(garbage)
}

/// Points the reference at `at` from blob `from` to its copy `to`, and returns the blob it no
/// longer needs: `from`, or `to` if the reference changed meanwhile. Applied again, as a
/// retried proposal may be, it finds `to` in place and returns nothing.
fn rehome(tx: &WriteTransaction, at: &BlobAt, from: u128, to: u128) -> Result<Vec<Blob>, S3Error> {
    let swap = |b: &mut Blob| {
        (b.id == from).then(|| {
            let old = *b;
            b.id = to;
            old
        })
    };
    match at {
        BlobAt::Version { bucket, key, seq } => {
            let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
            let latest = latest_in(&objs, bucket, key)?.is_some_and(|l| l.seq == *seq);
            let found = find_seq(&objs, &versions, bucket, key, *seq)?;
            drop((objs, versions));
            if let Some(mut meta) = found
                && let Data::Blobs(blobs) = &mut meta.data
            {
                if blobs.iter().any(|b| b.id == to) {
                    return Ok(Vec::new());
                }
                if let Some(old) = blobs.iter_mut().find_map(swap) {
                    if latest { set_latest(tx, bucket, key, &meta)? } else { set_older(tx, bucket, key, &meta)? }
                    return Ok(vec![old]);
                }
            }
        }
        BlobAt::Part { upload, number } => {
            let mut parts = tx.open_table(PARTS)?;
            let found: Option<Part> = parts.get((upload.as_str(), *number))?.map(|g| decode(g.value())).transpose()?;
            if let Some(mut part) = found {
                if part.blob.id == to {
                    return Ok(Vec::new());
                }
                if let Some(old) = swap(&mut part.blob) {
                    parts.insert((upload.as_str(), *number), encode(&part)?.as_slice())?;
                    return Ok(vec![old]);
                }
            }
        }
    }
    Ok(vec![Blob { id: to, len: 0, stored: 0, compressed: false }])
}

fn set_latest(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    tx.open_table(OBJECTS)?.insert((bucket, key), encode(meta)?.as_slice())?;
    Ok(())
}

fn set_older(tx: &WriteTransaction, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    tx.open_table(VERSIONS)?.insert((bucket, key, vkey(meta.seq)), encode(meta)?.as_slice())?;
    Ok(())
}

fn in_apply_order(tx: &WriteTransaction, seq: u64) -> Result<u64, S3Error> {
    let mut m = tx.open_table(META)?;
    let highest = m.get("seq")?.map_or(0, |g| g.value());
    let seq = if seq > highest { seq } else { highest + 1 };
    m.insert("seq", seq)?;
    Ok(seq)
}

/// Adds a version as the newest one, replacing the null version if `meta` is one. Returns the
/// blobs of a replaced version.
/// `quota`: the bucket's, as the caller read it in this transaction.
fn add_version(tx: &WriteTransaction, quota: Option<u64>, bucket: &str, key: &str, meta: &mut ObjectMeta) -> Result<Vec<Blob>, S3Error> {
    check_quota(tx, quota, bucket, key, meta)?;
    meta.seq = in_apply_order(tx, meta.seq)?;
    let mut garbage = Vec::new();
    count_live(tx, bucket, key, meta, true)?;
    count_usage(tx, bucket, meta, true)?;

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
        Some(o) => {
            set_older(tx, bucket, key, &o)?;
            set_latest(tx, bucket, key, meta)?;
        }
        None => set_latest(tx, bucket, key, meta)?,
    }
    Ok(garbage)
}

/// Refuses a version that would take its bucket past its quota, counting the bytes of the
/// null version it replaces as freed. A version that adds no bytes, as a delete marker, always
/// passes. Checked in the commit, so concurrent writes cannot overshoot together.
fn check_quota(tx: &WriteTransaction, quota: Option<u64>, bucket: &str, key: &str, meta: &ObjectMeta) -> Result<(), S3Error> {
    let Some(quota) = quota else { return Ok(()) };
    let freed = match meta.null_version {
        true => find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, VersionRef::Null)?.map_or(0, |o| o.size),
        false => 0,
    };
    let used = tx.open_table(USAGE)?.get(bucket)?.map_or(0, |g| g.value().0);
    if meta.size > freed && used.saturating_sub(freed).saturating_add(meta.size) > quota {
        return Err(S3Error::new(hyper::StatusCode::BAD_REQUEST, "QuotaExceeded", format!("The bucket's quota of {quota} bytes would be exceeded")));
    }
    Ok(())
}

/// Removes one version; if it was the newest, the next newer one takes its place.
fn remove_version(tx: &WriteTransaction, bucket: &str, key: &str, v: VersionRef) -> Result<Option<ObjectMeta>, S3Error> {
    let Some(latest) = latest_in(&tx.open_table(OBJECTS)?, bucket, key)? else { return Ok(None) };
    let mut versions = tx.open_table(VERSIONS)?;
    if latest.is(v) {
        match newest_older(&versions, bucket, key)? {
            Some(next) => {
                versions.remove((bucket, key, vkey(next.seq)))?;
                drop(versions);
                set_latest(tx, bucket, key, &next)?;
            }
            None => {
                tx.open_table(OBJECTS)?.remove((bucket, key))?;
            }
        }
        return Ok(Some(latest));
    }
    let found = find_version(&tx.open_table(OBJECTS)?, &versions, bucket, key, v)?;
    if let Some(m) = &found {
        versions.remove((bucket, key, vkey(m.seq)))?;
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

fn create_bucket(tx: &WriteTransaction, bucket: &str, created: i64, object_lock: bool, owner: String, acl: Option<Acl>, ownership: Option<Ownership>) -> Result<(), S3Error> {
    let mut t = tx.open_table(BUCKETS)?;
    if t.get(bucket)?.is_some() {
        return Err(S3Error::bucket_exists());
    }
    check_ownership(ownership, acl.as_ref(), &owner)?;
    if let Some(o) = ownership {
        tx.open_table(OWNERSHIP)?.insert(bucket, encode(&o)?.as_slice())?;
    }
    t.insert(bucket, encode(&BucketMeta {
        created,
        versioning: if object_lock || tx.open_table(SETTINGS)?.get(SITE)?.is_some() { Versioning::Enabled } else { Versioning::Unversioned },
        tags: Vec::new(),
        object_lock,
        default_retention: None,
        lifecycle: Vec::new(),
        encryption: None,
        cors: Vec::new(),
        acl,
        policy: None,
        public_block: None,
        owner,
        notification: Vec::new(),
        replication: Vec::new(),
        quota: None,
        versioning_exclusions: Exclusions::default(),
        rate: None,
        limits: Default::default(),
        inventory: Vec::new(),
    })?.as_slice())?;
    Ok(())
}

/// Removes `bucket`, which must hold no objects, and aborts its multipart uploads, so none
/// lives on in a bucket of the same name; returns the blobs of their parts.
fn delete_bucket(tx: &WriteTransaction, bucket: &str) -> Result<Vec<Blob>, S3Error> {
    require_bucket(tx, bucket)?;
    let objs = tx.open_table(OBJECTS)?;
    if let Some(e) = objs.range((bucket, "")..)?.next()
        && e?.0.value().0 == bucket
    {
        return Err(S3Error::bucket_not_empty());
    }
    let mut uploads = Vec::new();
    for e in tx.open_table(UPLOAD_KEYS)?.range((bucket, "", "")..)? {
        let (k, _) = e?;
        let (b, _, id) = k.value();
        if b != bucket {
            break;
        }
        uploads.push(id.to_owned());
    }
    let mut garbage = Vec::new();
    for id in uploads {
        let parts = parts(tx, &id)?;
        remove_upload(tx, &id, parts.keys().copied())?;
        garbage.extend(parts.into_values().map(|p| p.blob));
    }
    tx.open_table(BUCKETS)?.remove(bucket)?;
    tx.open_table(USAGE)?.remove(bucket)?;
    tx.open_table(WEBSITES)?.remove(bucket)?;
    tx.open_table(OWNERSHIP)?.remove(bucket)?;
    tx.open_table(LOGGING)?.remove(bucket)?;
    Ok(garbage)
}

fn ownership(tx: &WriteTransaction, bucket: &str) -> Result<Option<Ownership>, S3Error> {
    tx.open_table(OWNERSHIP)?.get(bucket)?.map(|g| decode(g.value())).transpose()
}

fn update_bucket(tx: &WriteTransaction, bucket: &str, change: BucketChange) -> Result<(), S3Error> {
    let mut meta = require_bucket(tx, bucket)?;
    let change = match change {
        BucketChange::VersioningExcluding(v, x) => {
            if !x.is_empty() && (v != Versioning::Enabled || meta.object_lock) {
                return Err(S3Error::invalid_bucket_state("Versioning can leave keys out only while it is enabled, on a bucket without object lock"));
            }
            meta.versioning_exclusions = x;
            BucketChange::Versioning(v)
        }
        c => c,
    };
    match change {
        BucketChange::Versioning(v) if v != Versioning::Enabled && meta.object_lock => {
            return Err(S3Error::invalid_bucket_state("Versioning cannot be suspended on a bucket with object lock"));
        }
        BucketChange::Versioning(v) if v != Versioning::Enabled && !meta.replication.is_empty() => {
            return Err(S3Error::invalid_bucket_state("Versioning cannot be suspended on a bucket with replication"));
        }
        BucketChange::Versioning(v) if v != Versioning::Enabled && tx.open_table(SETTINGS)?.get(SITE)?.is_some() => {
            return Err(S3Error::invalid_bucket_state("Versioning cannot be suspended while site replication is on"));
        }
        BucketChange::Versioning(v) => meta.versioning = v,
        BucketChange::VersioningExcluding(..) => unreachable!("turned into Versioning above"),
        BucketChange::Tags(t) => meta.tags = t,
        BucketChange::ObjectLock(_) if !meta.versioning_exclusions.is_empty() => {
            return Err(S3Error::invalid_bucket_state("Object lock needs versioning to leave out no keys"));
        }
        BucketChange::ObjectLock(_) if meta.versioning != Versioning::Enabled => {
            return Err(S3Error::invalid_bucket_state("Object lock needs versioning enabled"));
        }
        BucketChange::ObjectLock(d) => (meta.object_lock, meta.default_retention) = (true, d),
        BucketChange::Lifecycle(rules) => meta.lifecycle = rules,
        BucketChange::Encryption(e) => meta.encryption = e,
        BucketChange::Cors(rules) => meta.cors = rules,
        // Checked again here, should the bucket have gone BucketOwnerEnforced since.
        BucketChange::Acl(Some(acl)) if acl != crate::access::default_acl(&meta.owner) && ownership(tx, bucket)? == Some(Ownership::BucketOwnerEnforced) => {
            return Err(S3Error::new(hyper::StatusCode::BAD_REQUEST, "AccessControlListNotSupported", "The bucket does not allow ACLs"));
        }
        BucketChange::Acl(acl) => meta.acl = acl,
        BucketChange::Policy(p) => meta.policy = p,
        BucketChange::PublicBlock(b) => meta.public_block = b,
        BucketChange::Notification(rules) => meta.notification = rules,
        BucketChange::Replication(rules) if !rules.is_empty() && meta.versioning != Versioning::Enabled => {
            return Err(S3Error::invalid_request("Versioning must be 'Enabled' on the bucket to apply a replication configuration"));
        }
        BucketChange::Replication(rules) => meta.replication = rules,
        BucketChange::Quota(q) => meta.quota = q,
        BucketChange::Rate(r) => meta.rate = r,
        BucketChange::Limits { rate, limits } => (meta.rate, meta.limits) = (rate, limits),
        BucketChange::PutInventory(mut c) => match meta.inventory.iter().position(|o| o.id == c.id) {
            Some(i) => {
                c.last_run = meta.inventory[i].last_run;
                meta.inventory[i] = c;
            }
            None if meta.inventory.len() >= 1000 => return Err(S3Error::new(hyper::StatusCode::BAD_REQUEST, "TooManyConfigurations", "A bucket can have at most 1,000 inventory configurations")),
            None => meta.inventory.push(c),
        },
        BucketChange::DeleteInventory(id) => {
            let before = meta.inventory.len();
            meta.inventory.retain(|c| c.id != id);
            if meta.inventory.len() == before {
                return Err(S3Error::new(hyper::StatusCode::NOT_FOUND, "NoSuchConfiguration", "The specified configuration does not exist."));
            }
        }
        BucketChange::InventoryRan { id, at } => {
            if let Some(c) = meta.inventory.iter_mut().find(|c| c.id == id) {
                c.last_run = Some(at);
            }
        }
        BucketChange::Website(w) => {
            let mut t = tx.open_table(WEBSITES)?;
            match w {
                Some(w) => t.insert(bucket, encode(&w)?.as_slice())?,
                None => t.remove(bucket)?,
            };
            return Ok(());
        }
        BucketChange::Ownership(o) => {
            check_ownership(o, meta.acl.as_ref(), &meta.owner)?;
            let mut t = tx.open_table(OWNERSHIP)?;
            match o {
                Some(o) => t.insert(bucket, encode(&o)?.as_slice())?,
                None => t.remove(bucket)?,
            };
            return Ok(());
        }
        BucketChange::Logging(l) => {
            let mut t = tx.open_table(LOGGING)?;
            match l {
                Some(l) => {
                    let old: Option<Logging> = t.get(bucket)?.map(|g| decode(g.value())).transpose()?;
                    if old.is_none_or(|o| Logging { changed: l.changed, ..o } != l) {
                        t.insert(bucket, encode(&l)?.as_slice())?;
                    }
                }
                None => {
                    t.remove(bucket)?;
                }
            }
            return Ok(());
        }
    }
    tx.open_table(BUCKETS)?.insert(bucket, encode(&meta)?.as_slice())?;
    Ok(())
}

fn update_version(tx: &WriteTransaction, bucket: &str, key: &str, version: Option<VersionRef>, change: VersionChange) -> Result<String, S3Error> {
    let object_lock = require_bucket(tx, bucket)?.object_lock;
    if !object_lock && !matches!(change, VersionChange::Tags(_) | VersionChange::Acl(_) | VersionChange::Rewrap { .. }) {
        return Err(S3Error::invalid_request("Bucket is missing Object Lock Configuration"));
    }
    let latest = latest_in(&tx.open_table(OBJECTS)?, bucket, key)?;
    let mut meta = match version {
        None => latest.clone().filter(|m| !m.delete_marker).ok_or_else(S3Error::no_such_key)?,
        Some(v) => find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, v)?.ok_or_else(S3Error::no_such_version)?,
    };
    if meta.delete_marker {
        return Err(S3Error::method_not_allowed());
    }
    match change {
        VersionChange::Tags(t) => meta.tags = t,
        VersionChange::Retention { retention, bypass, now } => {
            let weaker = meta.retention.as_ref().is_some_and(|old| old.mode != retention.mode || retention.until < old.until);
            // A legal hold does not stop retention changes.
            if weaker && (ObjectMeta { legal_hold: false, ..meta.clone() }).locked(bypass, now) {
                return Err(S3Error::access_denied());
            }
            meta.retention = Some(retention);
        }
        VersionChange::LegalHold(on) => meta.legal_hold = on,
        VersionChange::Acl(acl) => meta.acl = acl,
        VersionChange::Rewrap { seq, from, to } => {
            if meta.seq != seq || meta.sse.as_ref() != Some(&from) {
                return Err(S3Error::precondition_failed());
            }
            meta.sse = Some(to);
        }
    }
    if latest.is_some_and(|l| l.seq == meta.seq) {
        set_latest(tx, bucket, key, &meta)?;
    } else {
        set_older(tx, bucket, key, &meta)?;
    }
    Ok(meta.version_id())
}

/// A put's op; a body in the record is at `loc`.
fn apply_put(tx: &WriteTransaction, bucket: &str, key: &str, mut meta: ObjectMeta, expect: &Expect, loc: Loc, default_sse: bool) -> Result<Outcome, S3Error> {
    if let Data::Segment(_) = meta.data {
        meta.data = Data::Segment(loc);
    }
    let (garbage, version_id, seq) = put(tx, bucket, key, meta, expect, default_sse)?;
    Ok(Outcome::Put(garbage, version_id, seq))
}

/// With `default_sse`, a version without encryption is refused when the bucket encrypts by
/// default: the node that took the request skipped the read barrier and may not have seen that
/// setting yet; on retry it has.
fn put(tx: &WriteTransaction, bucket: &str, key: &str, mut meta: ObjectMeta, expect: &Expect, default_sse: bool) -> Result<(Vec<Blob>, Option<String>, u64), S3Error> {
    let b = require_bucket(tx, bucket)?;
    if default_sse && b.encryption.is_some() && meta.sse.is_none() {
        return Err(S3Error::new(hyper::StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "The bucket's default encryption changed; retry"));
    }
    let versioning = b.versioning_of(key);
    if (meta.retention.is_some() || meta.legal_hold) && !b.object_lock {
        return Err(S3Error::invalid_request("Bucket is missing Object Lock Configuration"));
    }
    if meta.retention.is_none() {
        meta.retention = b.default_retention.map(|d| d.from(meta.mtime));
    }
    expect.check_replace(tx, bucket, key)?;
    meta.null_version = versioning != Versioning::Enabled;
    let garbage = add_version(tx, b.quota, bucket, key, &mut meta)?;
    Ok((garbage, (versioning == Versioning::Enabled).then(|| meta.version_id()), meta.seq))
}

/// Deletes one version, or without `version`, the key: outright in an unversioned bucket, by
/// adding a delete marker (numbered `proposed_seq` or later) otherwise. With conditions, the target
/// must meet them, and a missing target makes the delete a no-op.
#[allow(clippy::too_many_arguments)]
fn delete(tx: &WriteTransaction, bucket: &str, key: &str, version: Option<VersionRef>, proposed_seq: u64, expect: &Expect, bypass: bool, now: i64) -> Result<Deleted, S3Error> {
    let b = require_bucket(tx, bucket)?;
    let versioning = b.versioning_of(key);
    // Object lock protects versions; deletes without a version only add a delete marker.
    if let (true, Some(v)) = (b.object_lock, version)
        && find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, v)?.is_some_and(|m| m.locked(bypass, now))
    {
        return Err(S3Error::access_denied());
    }
    if !expect.is_empty() {
        let target = match version {
            Some(v) => find_version(&tx.open_table(OBJECTS)?, &tx.open_table(VERSIONS)?, bucket, key, v)?,
            None => latest_in(&tx.open_table(OBJECTS)?, bucket, key)?,
        };
        match target {
            Some(t) => expect.check(&t)?,
            None => return Ok(Deleted { missing: true, version_id: None, delete_marker: false, garbage: Vec::new(), seq: proposed_seq }),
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
            Ok(Deleted { missing: false, version_id: Some(version_id), delete_marker: removed.is_some_and(|m| m.delete_marker), garbage, seq: in_apply_order(tx, proposed_seq)? })
        }
        (None, Versioning::Unversioned) => {
            if let Some(m) = remove_version(tx, bucket, key, VersionRef::Null)? {
                release(tx, bucket, key, &m, &mut garbage)?;
            }
            Ok(Deleted { missing: false, version_id: None, delete_marker: false, garbage, seq: in_apply_order(tx, proposed_seq)? })
        }
        (None, _) => {
            let latest = if past_1_0_2(tx)? { latest_in(&tx.open_table(OBJECTS)?, bucket, key)?.map_or(0, |l| l.mtime) } else { 0 };
            let mut marker = ObjectMeta { null_version: versioning == Versioning::Suspended, delete_marker: true, etag: String::new(), mtime: now.max(latest + 1), ..ObjectMeta::new(proposed_seq, vec![]) };
            let garbage = add_version(tx, b.quota, bucket, key, &mut marker)?;
            Ok(Deleted { missing: false, version_id: Some(marker.version_id()), delete_marker: true, garbage, seq: marker.seq })
        }
    }
}

/// Each expired target's key, whether it was a noncurrent version, and what deleting it did.
type Expired = Vec<(String, bool, Result<Deleted, S3Error>)>;

/// Expires `targets` unless they changed since the scan that chose them: a version replaced,
/// no longer current or retagged stays, and with the bucket's rules changed, they all stay.
/// The next scan decides again.
fn expire(tx: &WriteTransaction, bucket: &str, rules: &[lifecycle::Rule], targets: Vec<Expiry>, now: i64) -> Result<Expired, S3Error> {
    if require_bucket(tx, bucket)?.lifecycle != rules {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for t in targets {
        let (objs, versions) = (tx.open_table(OBJECTS)?, tx.open_table(VERSIONS)?);
        let seen = match latest_in(&objs, bucket, &t.key)? {
            l if t.purge => l.filter(|l| l.is(t.version)),
            l if t.current => l,
            Some(l) if l.is(t.version) => (l.delete_marker && newest_older(&versions, bucket, &t.key)?.is_none()).then_some(l),
            _ => find_version(&objs, &versions, bucket, &t.key, t.version)?,
        };
        drop((objs, versions));
        if !seen.is_some_and(|m| m.seq == t.seq && m.tags == t.tags) {
            continue;
        }
        match delete(tx, bucket, &t.key, (t.purge || !t.current).then_some(t.version), t.proposed_marker_seq, &Expect::default(), false, now) {
            Err(e) if e.is_internal() => return Err(e),
            r => out.push((t.key, !t.current, r)),
        }
    }
    Ok(out)
}

fn seq_of(v: VersionRef) -> u64 {
    match v {
        VersionRef::Seq(s) => s,
        VersionRef::Null => 0,
    }
}

fn create_upload(tx: &WriteTransaction, id: &str, up: &Upload, initiator: Option<&str>) -> Result<(), S3Error> {
    let b = require_bucket(tx, &up.bucket)?;
    // Refused now, as a put is, rather than at completion.
    if (up.retention.is_some() || up.legal_hold) && !b.object_lock {
        return Err(S3Error::invalid_request("Bucket is missing Object Lock Configuration"));
    }
    tx.open_table(UPLOADS)?.insert(id, encode(up)?.as_slice())?;
    tx.open_table(UPLOAD_KEYS)?.insert((up.bucket.as_str(), up.key.as_str(), id), ())?;
    if let Some(initiator) = initiator {
        tx.open_table(INITIATORS)?.insert(id, initiator)?;
    }
    Ok(())
}

/// Returns the blob of the part this one replaced, if any.
fn put_part(tx: &WriteTransaction, id: &str, bucket: &str, key: &str, n: u32, part: &Part) -> Result<Vec<Blob>, S3Error> {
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
    format!("{}-{n}", crate::hex::encode(md5s.finalize()))
}

/// A part named in CompleteMultipartUpload.
#[derive(Serialize, Deserialize)]
pub struct ChosenPart {
    pub number: u32,
    pub etag: String,
    /// Base64 checksum, if the client listed one.
    pub checksum: Option<String>,
}

pub struct Completed {
    pub etag: String,
    pub size: u64,
    pub new_version_seq: Option<u64>,
    /// Blobs no longer referenced.
    pub garbage: Vec<Blob>,
    pub version_id: Option<String>,
    pub checksum: Option<Checksum>,
    pub sse: Option<sse::Mode>,
}

/// Turns the chosen parts into a new version (numbered `proposed_seq` or later) without copying
/// data: it references the part blobs directly.
#[allow(clippy::too_many_arguments)]
fn complete_upload(
    tx: &WriteTransaction,
    id: &str,
    bucket: &str,
    key: &str,
    chosen: &[ChosenPart],
    want_checksum: Option<&str>,
    proposed_seq: u64,
    expect: &Expect,
    mtime: i64,
) -> Result<Completed, S3Error> {
    if chosen.is_empty() {
        return Err(S3Error::malformed_xml());
    }
    let up = match upload(&tx.open_table(UPLOADS)?, id, bucket, key) {
        Ok(up) => up,
        Err(e) => {
            // A retried completion (the response was lost) finds the object it created.
            let md5s: Vec<Vec<u8>> = chosen.iter().filter_map(|p| crate::hex::decode(&p.etag)).collect();
            let etag = multipart_etag(md5s.iter().map(Vec::as_slice));
            return match latest_in(&tx.open_table(OBJECTS)?, bucket, key)? {
                Some(cur) if md5s.len() == chosen.len() && cur.etag == etag && !cur.delete_marker => {
                    let version_id = (require_bucket(tx, bucket)?.versioning_of(key) == Versioning::Enabled).then(|| cur.version_id());
                    Ok(Completed { etag, size: cur.size, new_version_seq: None, garbage: Vec::new(), version_id, checksum: cur.checksum, sse: cur.sse.map(|s| s.mode) })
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
            .filter(|p| crate::hex::encode(p.md5).eq_ignore_ascii_case(&c.etag))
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
    if let Some(want) = want_checksum
        && checksum.as_ref().is_none_or(|c| c.encoded() != want)
    {
        return Err(S3Error::new(hyper::StatusCode::BAD_REQUEST, "BadDigest", "The checksum you specified did not match the calculated checksum."));
    }
    let part_checksums = sums.into_iter().map(|(v, _)| serde_bytes::ByteBuf::from(v)).collect();
    let mode = up.sse.as_ref().map(|s| s.mode.clone());
    let meta = ObjectMeta { size, etag: etag.clone(), data: Data::Blobs(blobs), checksum: checksum.clone(), part_checksums, tags: up.tags, retention: up.retention, legal_hold: up.legal_hold, sse: up.sse, acl: up.acl, owner: up.owner, mtime, ..ObjectMeta::new(proposed_seq, up.headers) };
    // The object first: an op that fails leaves what it wrote before, so a put that failed
    // after the upload went would lose it.
    // An upload keeps the encryption it began with, as on S3: default encryption applies when
    // it is created, and that request waits for the barrier.
    let (replaced, version_id, seq) = put(tx, bucket, key, meta, &Expect::default(), false)?;
    remove_upload(tx, id, part_numbers.into_iter())?;
    let mut garbage: Vec<Blob> = parts.into_values().map(|p| p.blob).collect();
    garbage.extend(replaced);
    Ok(Completed { etag, size, new_version_seq: Some(seq), garbage, version_id, checksum, sse: mode })
}

/// Returns the blobs of all uploaded parts.
fn abort_upload(tx: &WriteTransaction, id: &str, bucket: &str, key: &str) -> Result<Vec<Blob>, S3Error> {
    upload(&tx.open_table(UPLOADS)?, id, bucket, key)?;
    let parts = parts(tx, id)?;
    remove_upload(tx, id, parts.keys().copied())?;
    Ok(parts.into_values().map(|p| p.blob).collect())
}

/// An op queued for the committer, with its encoded record, which ends with the op.
pub(crate) struct Pending {
    pub(crate) record: Arc<segment::RecordBuf>,
    pub(crate) op_len: usize,
    /// Must be durable before the reply: a retired segment's file is deleted next.
    pub(crate) retire: bool,
    /// Compaction's ops: about this node's own log, so they never go through Raft.
    pub(crate) local: bool,
    reply: oneshot::Sender<Result<Outcome, S3Error>>,
}

impl Pending {
    pub(crate) fn op(&self) -> &[u8] {
        &self.record[self.record.len() - self.op_len..]
    }

    pub(crate) fn reply(self, result: Result<Outcome, S3Error>) {
        let _ = self.reply.send(result);
    }
}

/// Replies to a batch's jobs; returns the batch's error.
pub(crate) fn deliver(batch: Vec<Pending>, outcome: Result<Results, S3Error>) -> Option<S3Error> {
    match outcome {
        Ok(results) => {
            for (job, r) in batch.into_iter().zip(results) {
                job.reply(r);
            }
            None
        }
        Err(e) => {
            for job in batch {
                job.reply(Err(e.clone()));
            }
            Some(e)
        }
    }
}

/// What the committer and the Raft driver share: logs batches of records on every online
/// disk, applies their ops, and makes them durable at checkpoints.
pub(crate) struct Applier {
    replicas: Replicas,
    pub(crate) disks: Arc<Disks>,
    writers: Arc<Mutex<Vec<DiskLog>>>,
    /// Whether too few disks have current metadata.
    stopped: bool,
    last_checkpoint: Instant,
    dirty: bool,
    iam: Arc<AtomicU64>,
    buckets: Arc<BucketCache>,
    objects: Arc<ObjectCache>,
    list_cache: Arc<ListPageCache>,
    logs: Arc<LogConfigs>,
    seq: Arc<AtomicU64>,
}

impl Applier {
    /// Applies a batch of [`Pending`] jobs without cloning record bytes when fanning out across
    /// multiple local disks.
    pub(crate) fn apply_batch(&mut self, batch: &[Pending], durable: bool, sync: bool) -> Result<Results, S3Error> {
        let writers = self.writers.clone();
        let mut writers = writers.lock().expect("writers lock");
        self.check_quorum(&mut writers)?;
        let durable = durable || self.last_checkpoint.elapsed() >= CHECKPOINT_EVERY;
        let waits_on_fsync = sync || durable;
        let results: Vec<(usize, Result<DiskApply, S3Error>)> = if writers.len() > 1 && waits_on_fsync {
            let shared: Arc<Vec<(Arc<segment::RecordBuf>, usize)>> = Arc::new(batch.iter().map(|j| (j.record.clone(), j.op_len)).collect());
            let jobs: Vec<_> = std::mem::take(&mut *writers)
                .into_iter()
                .map(|mut w| {
                    let shared = shared.clone();
                    threads::run(move || {
                        let records: Vec<&[u8]> = shared.iter().map(|(r, _)| r.as_slice()).collect();
                        let ops: Vec<&[u8]> = shared.iter().map(|(r, op_len)| &r[r.len() - *op_len..]).collect();
                        let applied = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply_on(&w.meta.db, &mut w.log, &records, &ops, durable, sync)));
                        (w, applied.unwrap_or_else(|_| Err(S3Error::internal("a commit thread panicked"))))
                    })
                })
                .collect();
            jobs.into_iter()
                .map(|job| {
                    let (w, applied) = job.recv().expect("a disk's apply catches its panic");
                    let d = w.disk;
                    writers.push(w);
                    (d, applied)
                })
                .collect()
        } else {
            let records: Vec<&[u8]> = batch.iter().map(|j| j.record.as_slice()).collect();
            let ops: Vec<&[u8]> = batch.iter().map(Pending::op).collect();
            writers.iter_mut().map(|w| (w.disk, apply_on(&w.meta.db, &mut w.log, &records, &ops, durable, sync))).collect()
        };
        let ops: Vec<&[u8]> = batch.iter().map(Pending::op).collect();
        self.finish_apply(&mut writers, results, &ops, durable)
    }

    /// Logs `records` (each ending in the op of the same place in `ops`) and applies them. With
    /// `sync`, the logged records are durable on return; without, the caller keeps them
    /// elsewhere until [`Applier::all_durable`]. With `durable`, or once a checkpoint is due, the
    /// metadata is made durable too. An error means too few disks have current metadata: with
    /// its outcome unknown, the batch is on those that do.
    pub(crate) fn apply(&mut self, records: &[&[u8]], ops: &[&[u8]], durable: bool, sync: bool) -> Result<Results, S3Error> {
        let writers = self.writers.clone();
        let mut writers = writers.lock().expect("writers lock");
        self.check_quorum(&mut writers)?;
        let durable = durable || self.last_checkpoint.elapsed() >= CHECKPOINT_EVERY;
        let waits_on_fsync = sync || durable;
        let results: Vec<(usize, Result<DiskApply, S3Error>)> = if writers.len() > 1 && waits_on_fsync {
            let owned = |parts: &[&[u8]]| Arc::new(parts.iter().map(|p| p.to_vec()).collect::<Vec<_>>());
            let (records, ops) = (owned(records), owned(ops));
            let jobs: Vec<_> = std::mem::take(&mut *writers)
                .into_iter()
                .map(|mut w| {
                    let (records, ops) = (records.clone(), ops.clone());
                    threads::run(move || {
                        let (records, ops): (Vec<&[u8]>, Vec<&[u8]>) = (records.iter().map(Vec::as_slice).collect(), ops.iter().map(Vec::as_slice).collect());
                        let applied = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| apply_on(&w.meta.db, &mut w.log, &records, &ops, durable, sync)));
                        (w, applied.unwrap_or_else(|_| Err(S3Error::internal("a commit thread panicked"))))
                    })
                })
                .collect();
            jobs.into_iter()
                .map(|job| {
                    let (w, applied) = job.recv().expect("a disk's apply catches its panic");
                    let d = w.disk;
                    writers.push(w);
                    (d, applied)
                })
                .collect()
        } else {
            writers.iter_mut().map(|w| (w.disk, apply_on(&w.meta.db, &mut w.log, records, ops, durable, sync))).collect()
        };
        self.finish_apply(&mut writers, results, ops, durable)
    }

    fn finish_apply(&mut self, writers: &mut Vec<DiskLog>, results: Vec<(usize, Result<DiskApply, S3Error>)>, ops: &[&[u8]], durable: bool) -> Result<Results, S3Error> {
        let mut outcomes = None;
        for (d, r) in results {
            match r {
                Ok(o) => {
                    outcomes.get_or_insert(o);
                }
                Err(e) => self.disks.meta_failed(d, &e),
            }
        }
        // The disks' own errors are logged; what the client needs is that writes stopped.
        let quorum = self.check_quorum(writers).map_err(S3Error::unknown_outcome);
        let Some(DiskApply { results: outcomes, iam_changed, bucket_inv, object_inv, logs_changed, lifecycle_changed, seq }) = outcomes else {
            return Err(quorum.expect_err("a quorum of disks applied the batch"));
        };
        if iam_changed {
            self.iam.fetch_add(1, Ordering::Release);
        }
        if bucket_inv.any() {
            self.buckets.invalidate(&bucket_inv);
        }
        self.list_cache.invalidate(&object_inv, bucket_inv.any());
        self.objects.apply_invalidation(object_inv);
        if logs_changed {
            self.logs.applied.fetch_add(1, Ordering::Release);
        }
        if lifecycle_changed {
            crate::lifecycle::RULES_CHANGED.notify_one();
        }
        // Versions other nodes created raise this node's sequence too.
        self.seq.fetch_max(seq, Ordering::Relaxed);
        if notify::watching() {
            watched(ops, &outcomes);
        }
        METRICS.commit_batches.fetch_add(1, Ordering::Relaxed);
        METRICS.commit_ops.fetch_add(ops.len() as u64, Ordering::Relaxed);
        if durable {
            (self.last_checkpoint, self.dirty) = (Instant::now(), false);
        } else {
            self.dirty = true;
        }
        quorum.map(|()| outcomes)
    }

    /// Drops the disks that failed, and checks that enough are left to write to.
    fn check_quorum(&mut self, writers: &mut Vec<DiskLog>) -> Result<(), S3Error> {
        writers.retain(|w| self.disks.meta_current(w.disk));
        let quorum = self.disks.check_meta();
        match &quorum {
            Err(e) if !self.stopped => warn!("writes stop: {e}"),
            Ok(()) if self.stopped => info!("writes go on: enough disks have current metadata again"),
            _ => {}
        }
        self.stopped = quorum.is_err();
        Ok(quorum?)
    }

    pub(crate) fn next_checkpoint_wait(&self) -> Duration {
        if !self.dirty {
            return CHECKPOINT_EVERY;
        }
        CHECKPOINT_EVERY.saturating_sub(self.last_checkpoint.elapsed())
    }

    pub(crate) fn checkpoint_if_due(&mut self) -> Result<(), S3Error> {
        if self.last_checkpoint.elapsed() < CHECKPOINT_EVERY {
            return Ok(());
        }
        self.idle()
    }

    /// Makes what was applied durable. Fails as [`Applier::apply`] does.
    pub(crate) fn idle(&mut self) -> Result<(), S3Error> {
        if !self.dirty {
            return Ok(());
        }
        let writers = self.writers.clone();
        let mut writers = writers.lock().expect("writers lock");
        if writers.len() > 1 {
            let jobs: Vec<_> = std::mem::take(&mut *writers)
                .into_iter()
                .map(|mut w| {
                    threads::run(move || {
                        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| checkpoint(&w.meta.db, &mut w.log)))
                            .unwrap_or_else(|_| Err(S3Error::internal("a checkpoint thread panicked")));
                        (w, r)
                    })
                })
                .collect();
            for job in jobs {
                let (w, r) = job.recv().expect("a disk's checkpoint catches its panic");
                let d = w.disk;
                writers.push(w);
                if let Err(err) = r {
                    self.disks.meta_failed(d, &format!("checkpoint failed: {err}"));
                }
            }
        } else {
            for w in writers.iter_mut() {
                if let Err(err) = checkpoint(&w.meta.db, &mut w.log) {
                    self.disks.meta_failed(w.disk, &format!("checkpoint failed: {err}"));
                }
            }
        }
        // Done with too few disks left too: those that are have it.
        (self.last_checkpoint, self.dirty) = (Instant::now(), false);
        self.check_quorum(&mut writers)
    }

    pub(crate) fn all_durable(&self) -> bool {
        !self.dirty
    }

    /// The Raft entry applied last, and its term, from the first online disk's metadata.
    pub(crate) fn raft_applied(&self) -> Result<(u64, u64), S3Error> {
        let tx = Store::primary_of(&self.replicas, &self.disks).db.begin_read()?;
        let meta = tx.open_table(META)?;
        let get = |k: &str| -> Result<u64, S3Error> { Ok(meta.get(k)?.map_or(0, |g| g.value())) };
        Ok((get("raft_index")?, get("raft_term")?))
    }

    /// The Raft entry, and its term, that the snapshot in `dir` goes through.
    pub(crate) fn snapshot_at(dir: &Path) -> Result<(u64, u64), S3Error> {
        let db = Database::open(dir.join("meta.redb")).map_err(|e| S3Error::internal(format!("{}: {e}", dir.display())))?;
        let tx = db.begin_read()?;
        let meta = tx.open_table(META)?;
        let get = |k: &str| -> Result<u64, S3Error> { Ok(meta.get(k)?.map_or(0, |g| g.value())) };
        Ok((get("raft_index")?, get("raft_term")?))
    }

    /// A handle for taking metadata snapshots from another thread without owning [`Applier`].
    pub(crate) fn snapshotter(&self) -> Snapshotter {
        Snapshotter { replicas: self.replicas.clone(), disks: self.disks.clone() }
    }
}

/// Writes a consistent metadata snapshot while writes and compaction go on.
pub(crate) struct Snapshotter {
    replicas: Replicas,
    disks: Arc<Disks>,
}

impl Snapshotter {
    pub(crate) fn snapshot(&self) -> impl FnOnce(&Path) -> Result<u64, S3Error> + Send + 'static {
        let (replicas, disks) = (self.replicas.clone(), self.disks.clone());
        move |to| write_snapshot(&Store::primary_of(&replicas, &disks), to)
    }
}

/// Applies the jobs `queue` delivers, in batches, on a single node.
fn committer(mut ap: Applier, queue: mpsc::Receiver<Input>) {
    loop {
        let first = match queue.recv_timeout(CHECKPOINT_EVERY) {
            Ok(Input::Job(job)) => job,
            Ok(_) => continue, // only the Raft driver takes other inputs
            Err(e) => {
                // Idle (or shutting down) with commits that are not durable yet. Too few disks
                // is logged already, and the next write finds out.
                let _ = ap.idle();
                match e {
                    RecvTimeoutError::Timeout => continue,
                    RecvTimeoutError::Disconnected => return,
                }
            }
        };
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH
            && let Ok(Input::Job(job)) = queue.try_recv()
        {
            batch.push(job);
        }
        let outcome = ap.apply_batch(&batch, batch.iter().any(|j| j.retire), true);
        deliver(batch, outcome);
    }
}

/// Tells those watching about the versions `ops` created and removed, once they committed.
fn watched(ops: &[&[u8]], outcomes: &Results) {
    for (op, outcome) in ops.iter().zip(outcomes) {
        let Ok(outcome) = outcome else { continue };
        let (op, notice) = match decode::<Op>(op).expect("applied ops decode") {
            Op::Notified { op, notice } | Op::NotifiedWithoutReplication { op, notice } | Op::Replicated { op, notice, .. } => (*op, Some(notice)),
            op => (op, None),
        };
        let Some((bucket, about)) = about(&op) else { continue };
        // Only buckets that queue events learn how a version was made.
        let created = notice.as_ref().and_then(|n| n.event.as_deref()).unwrap_or("s3:ObjectCreated:*");
        for e in events(&about, created, outcome, false) {
            notify::watched(&bucket, &e, notice.as_ref().map(|n| (&n.origin, n.at)));
        }
    }
}

pub(crate) type Results = Vec<Result<Outcome, S3Error>>;
struct DiskApply {
    results: Results,
    iam_changed: bool,
    bucket_inv: BucketInvalidation,
    object_inv: ObjectInvalidation,
    logs_changed: bool,
    lifecycle_changed: bool,
    seq: u64,
}

/// Exhaustively records every `(bucket, key)` whose latest `OBJECTS` entry `op` may mutate.
fn note_object_invalidation(op: &Op, inv: &mut ObjectInvalidation) {
    match op {
        Op::Put { bucket, key, .. }
        | Op::PutEncryptionChecked { bucket, key, .. }
        | Op::UpdateVersion { bucket, key, .. }
        | Op::CompleteUpload { bucket, key, .. }
        | Op::CompleteUploadAt { bucket, key, .. }
        | Op::Relocate { bucket, key, .. }
        | Op::Transition { bucket, key, .. } => inv.push(bucket, key),
        Op::Delete { bucket, targets, .. } => {
            for t in targets {
                inv.push(bucket, &t.key);
            }
        }
        Op::Expire { bucket, targets, .. } => {
            for t in targets {
                inv.push(bucket, &t.key);
            }
        }
        Op::Rehome { at, .. } => match at {
            BlobAt::Version { bucket, key, .. } => inv.push(bucket, key),
            BlobAt::Part { .. } => {}
        },
        Op::DeleteBucket { .. } => inv.clear_all(),
        Op::Notified { op, .. } | Op::NotifiedWithoutReplication { op, .. } | Op::Replicated { op, .. } => {
            note_object_invalidation(op, inv);
        }
        Op::CreateBucket { .. }
        | Op::CreateBucketOwned { .. }
        | Op::UpdateBucket { .. }
        | Op::CreateUpload { .. }
        | Op::CreateUploadBy { .. }
        | Op::PutPart { .. }
        | Op::AbortUpload { .. }
        | Op::Retire { .. }
        | Op::QueueEvents { .. }
        | Op::EventsSent { .. }
        | Op::PutUser { .. }
        | Op::DeleteUser { .. }
        | Op::PutPolicy { .. }
        | Op::DeletePolicy { .. }
        | Op::PutGroup { .. }
        | Op::DeleteGroup { .. }
        | Op::PutSettings { .. }
        | Op::ReplaceIam { .. }
        | Op::Applied { .. }
        | Op::Drain { .. }
        | Op::DrainOf { .. }
        | Op::Entry { .. }
        | Op::ParkEvent { .. }
        | Op::Unpark { .. }
        | Op::Job { .. } => {}
    }
}

/// The log record that starts a node's apply of Raft entries through `index` (of `term`),
/// followed by `ops` records, and the length of its op.
pub(crate) fn entry_record(index: u64, term: u64, ops: usize) -> (Vec<u8>, usize) {
    let op = encode(&Op::Entry { index, term, ops: ops as u32 }).expect("ops encode");
    (segment::encode("", "", 0, &[], &op), op.len())
}

fn apply_on(db: &Database, writer: &mut Writer, records: &[&[u8]], ops: &[&[u8]], durable: bool, sync: bool) -> Result<DiskApply, S3Error> {
    let locs = writer.append(records, sync || durable)?;
    let mut tx = db.begin_write()?;
    if !durable {
        tx.set_durability(Durability::None).map_err(|e| S3Error::internal(e.to_string()))?;
    }
    let mut out = Vec::with_capacity(ops.len());
    let (mut iam, mut logs, mut lifecycle) = (false, false, false);
    let mut bucket_inv = BucketInvalidation::default();
    let mut object_inv = ObjectInvalidation::Keys(Vec::new());
    for (op, loc) in ops.iter().zip(locs) {
        let op: Op = decode(op)?;
        // The IAM generation counts every admin change State reloads: IAM and settings.
        iam |= matches!(op, Op::PutUser { .. } | Op::DeleteUser { .. } | Op::PutPolicy { .. } | Op::DeletePolicy { .. } | Op::PutGroup { .. } | Op::DeleteGroup { .. } | Op::PutSettings { .. } | Op::ReplaceIam { .. });
        logs |= matches!(op, Op::DeleteBucket { .. } | Op::UpdateBucket { change: BucketChange::Logging(_), .. });
        lifecycle |= matches!(op, Op::UpdateBucket { change: BucketChange::Lifecycle(_), .. });
        bucket_inv.note(&op);
        note_object_invalidation(&op, &mut object_inv);
        // An op that fails with a client error keeps what it wrote before failing, as the batch
        // commits: ops check everything before they write. (redb has no savepoint to roll one
        // op back to once a table is open.)
        let result = apply_op(&tx, op, loc);
        if let Err(e) = &result
            && e.is_internal()
        {
            return Err(e.clone()); // dropping `tx` aborts the whole batch
        }
        out.push(result);
    }
    count_ops(&tx, ops.len() as u64)?;
    if durable {
        set_checkpoint(&tx, writer.position())?;
    }
    let seq = tx.open_table(META)?.get("seq")?.map_or(0, |g| g.value());
    tx.commit()?;
    Ok(DiskApply { results: out, iam_changed: iam, bucket_inv, object_inv, logs_changed: logs, lifecycle_changed: lifecycle, seq })
}

fn count_ops(tx: &WriteTransaction, n: u64) -> Result<(), S3Error> {
    let mut meta = tx.open_table(META)?;
    let ops = meta.get("ops")?.map_or(0, |g| g.value());
    meta.insert("ops", ops + n)?;
    Ok(())
}

fn set_checkpoint(tx: &WriteTransaction, at: Loc) -> Result<(), S3Error> {
    let mut meta = tx.open_table(META)?;
    meta.insert("checkpoint_seg", at.seg)?;
    meta.insert("checkpoint_offset", at.offset)?;
    Ok(())
}

/// Makes every applied op durable in redb, so replay can start after them.
fn checkpoint(db: &Database, writer: &mut Writer) -> Result<(), S3Error> {
    // Replay starts at the checkpoint: the records before it must be durable.
    writer.sync()?;
    let tx = db.begin_write()?;
    set_checkpoint(&tx, writer.position())?;
    tx.commit()?;
    Ok(())
}

/// Applies the ops logged after the last checkpoint, then checkpoints at `start`, where the next
/// segment begins. Returns the blobs those ops stopped referencing.
fn replay(db: &Database, segments: &Segments, start: Loc) -> Result<Vec<Blob>, S3Error> {
    let tx = db.begin_write()?;
    let from = {
        let meta = tx.open_table(META)?;
        let get = |k| meta.get(k).map(|v| v.map_or(0, |g| g.value()));
        Loc { seg: get("checkpoint_seg")?, offset: get("checkpoint_offset")? }
    };
    let (mut garbage, mut ops) = (Vec::new(), 0);
    let mut run = |op: Op, at: Loc| -> Result<(), S3Error> {
        match apply_op(&tx, op, at) {
            Ok(outcome) => garbage.extend(outcome.garbage()),
            Err(e) if e.is_internal() => return Err(e),
            Err(_) => {} // failed the same way when it was first applied
        }
        ops += 1;
        Ok(())
    };
    for seg in segments.ids()?.into_iter().filter(|s| *s >= from.seg) {
        let start = if seg == from.seg { from.offset } else { 0 };
        // A Raft entry's records, held until all of them are read; an append never spans
        // segments, so one cut short ends its segment.
        let mut entry: Option<(u32, Vec<(Op, Loc)>)> = None;
        segment::scan(&segments.path(seg), start, |rec| -> Result<(), S3Error> {
            let (op, at): (Op, Loc) = (decode(&rec.op)?, Loc { seg, offset: rec.offset });
            match (&mut entry, op) {
                (Some((left, held)), op) => {
                    held.push((op, at));
                    *left -= 1;
                }
                (None, op @ Op::Entry { ops: n @ 1.., .. }) => entry = Some((n, vec![(op, at)])),
                (None, op) => return run(op, at),
            }
            if let Some((0, held)) = &mut entry {
                for (op, at) in std::mem::take(held) {
                    run(op, at)?;
                }
                entry = None;
            }
            Ok(())
        })?;
        if let Some((left, held)) = entry {
            warn!("dropped a torn Raft apply ({} of its ops logged, {left} missing); Raft applies it again", held.len() - 1);
        }
    }
    if ops > 0 {
        info!("replayed {ops} logged ops");
        count_ops(&tx, ops)?;
    }
    set_checkpoint(&tx, start)?;
    tx.commit()?;
    Ok(garbage)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_store() -> (PathBuf, Store) {
        temp_store_with_grace(Duration::ZERO)
    }

    fn temp_store_with_grace(grace: Duration) -> (PathBuf, Store) {
        let dir = std::env::temp_dir().join(format!("objelith-test-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open_in(std::sync::Arc::new(crate::erasure::Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20, None, grace).unwrap();
        (dir, store)
    }

    #[test]
    fn removed_blobs_keep_their_shards_for_the_grace() {
        let (dir, store) = temp_store_with_grace(Duration::from_millis(300));
        let id = store.disks.new_id();
        let mut w = crate::erasure::ShardWriter::create(store.disks.clone(), id).unwrap();
        w.write_block(bytes::Bytes::from_static(b"shard")).unwrap();
        w.finish().unwrap();
        let shard = crate::erasure::shard_path(&dir, id);
        store.remove_blobs(&[Blob { id, len: 5, stored: 5, compressed: false }]);
        std::thread::sleep(Duration::from_millis(100));
        assert!(shard.exists(), "removed before its grace ended");
        std::thread::sleep(Duration::from_millis(600));
        assert!(!shard.exists(), "kept after its grace ended");
    }

    #[test]
    fn blobs_being_read_outlive_their_grace() {
        let (dir, store) = temp_store_with_grace(Duration::from_millis(200));
        let id = store.disks.new_id();
        let mut w = crate::erasure::ShardWriter::create(store.disks.clone(), id).unwrap();
        w.write_block(bytes::Bytes::from_static(b"shard")).unwrap();
        w.finish().unwrap();
        let shard = crate::erasure::shard_path(&dir, id);
        let reading = crate::erasure::Reading::new(vec![id]);
        store.remove_blobs(&[Blob { id, len: 5, stored: 5, compressed: false }]);
        std::thread::sleep(Duration::from_millis(700));
        assert!(shard.exists(), "removed while being read");
        drop(reading);
        std::thread::sleep(Duration::from_millis(600));
        assert!(!shard.exists(), "kept after the read ended");
    }

    async fn put_small(store: &Store, bucket: &'static str, key: String, body: Vec<u8>) -> Result<Option<String>, S3Error> {
        let seq = store.next_seq();
        let meta = ObjectMeta { size: body.len() as u64, etag: crate::hex::encode(Md5::digest(&body)), ..ObjectMeta::new(seq, vec![]) };
        let (_, version) = store.put(bucket, &key, meta, Some(&body), Expect::default()).await?;
        Ok(version)
    }

    async fn delete_one(store: &Store, key: &str, version: Option<VersionRef>) -> Deleted {
        let target = DeleteTarget { key: key.to_owned(), version, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
        store.delete("b", vec![target], None).await.unwrap().pop().unwrap().unwrap()
    }

    fn body(store: &Store, key: &str, version: Option<&str>) -> Result<Vec<u8>, S3Error> {
        Ok(store.get("b", key, version.map(|v| VersionRef::parse(v).unwrap()), true)?.1.unwrap().to_vec())
    }

    #[tokio::test]
    async fn the_newest_write_wins_on_both_sites_in_any_order() {
        let (dir, store) = temp_store();
        store.put_settings(vec![(SITE.into(), "PEER".into()), (PAST_1_0_2.into(), "1".into())], Vec::new()).await.unwrap();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let notice = |written: Option<Written>| {
            let origin = notify::Origin { request_id: String::new(), ip: None, principal: String::new(), source: written.map_or(Source::Client, Source::ReplicaOf) };
            Some(Notice { event: Some("s3:ObjectCreated:Put".into()), origin, at: 0 })
        };
        let etag = |body: &[u8]| crate::hex::encode(Md5::digest(body));
        let put = async |body: &[u8], replica_of: Option<i64>| {
            let meta = ObjectMeta { etag: etag(body), size: body.len() as u64, ..ObjectMeta::new(store.next_seq(), vec![]) };
            store.put_checking_sse("b", "k", meta, Some(body), Expect::default(), false, notice(replica_of.map(|at| Written { at_ms: at, etag: etag(body) }))).await.unwrap()
        };
        let delete = async |at: i64| {
            let target = DeleteTarget { key: "k".into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
            store.delete("b", vec![target], notice(Some(Written { at_ms: at, etag: String::new() }))).await.unwrap().remove(0).unwrap();
        };
        let now = || store.get("b", "k", None, true).map(|(m, body, _)| (m.mtime, body.unwrap().to_vec()));
        let far = unix_ms() + 1_000_000;

        put(b"theirs", Some(far)).await;
        assert_eq!(now().unwrap(), (far, b"theirs".to_vec()), "a replica keeps its original's time");
        put(b"late", Some(far - 1)).await;
        delete(far - 1).await;
        assert_eq!(now().unwrap().1, b"theirs", "an older version or delete that comes late does not win");
        put(b"theirs", Some(far)).await;
        assert_eq!(store.usage().unwrap()[0].2, 1, "nor is it kept, and one sent again is stored once");
        put(b"ours", None).await;
        assert_eq!(now().unwrap(), (far + 1, b"ours".to_vec()), "a write here wins, although the peer's clock is ahead");
        assert_eq!(store.queued_event_count().unwrap(), 1, "only the write here goes to the peer");
        delete(far + 2).await;
        assert!(now().is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refused_records_are_set_aside_without_blocking_and_come_back() {
        struct Fake(Arc<Mutex<Vec<Vec<u8>>>>);
        impl notify::Sink for Fake {
            async fn send(&mut self, record: Vec<u8>) -> Result<(), notify::Failure> {
                if record == b"bad" {
                    return Err(notify::Failure::Refused("answered 400".into()));
                }
                self.0.lock().unwrap().push(record);
                Ok(())
            }
        }
        let (dir, store) = temp_store();
        let rec = |r: &[u8]| ("t".to_owned(), r.to_vec());
        store.queue_events(vec![rec(b"bad"), rec(b"good"), rec(b"bad")]).await.unwrap();
        let got = Arc::new(Mutex::new(Vec::new()));
        let delivery = tokio::spawn(notify::deliver(store.clone(), "t".into(), Fake(got.clone())));
        // Each bad record takes PARK_AFTER refusals, over 1.5 s of backoff.
        for _ in 0..100 {
            if store.parked_event_count().unwrap() == 2 && store.queued_event_count().unwrap() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        delivery.abort();
        assert_eq!(*got.lock().unwrap(), vec![b"good".to_vec()], "the record behind a refused one was not delivered");
        let (waiting, parked, first) = store.queue_status(1).unwrap();
        assert!(waiting.is_empty());
        assert_eq!(parked, BTreeMap::from([("t".to_owned(), 2)]));
        let [(arn, n, p)] = first.as_slice() else { panic!("listed {} records, not the 1 asked for", first.len()) };
        assert_eq!((arn.as_str(), *n, p.record.as_slice(), p.attempts, p.error.as_str()), ("t", 1, &b"bad"[..], notify::PARK_AFTER, "answered 400"));

        assert_eq!(store.unpark_events(Some("t".into()), Some(99), true).await.unwrap_err().code, "NoSuchEntity");
        assert_eq!(store.unpark_events(None, Some(1), true).await.unwrap_err().code, "InvalidArgument");
        assert_eq!(store.unpark_events(Some("t".into()), Some(1), true).await.unwrap(), 1);
        let queued = store.queued_events("t", 10).unwrap();
        assert_eq!(queued.len(), 1);
        assert!(queued[0].0 > 3 && queued[0].1 == b"bad", "the retried record is not at the end of the queue: {queued:?}");
        assert_eq!(store.unpark_events(None, None, false).await.unwrap(), 1, "drop all");
        assert_eq!((store.parked_event_count().unwrap(), store.queued_event_count().unwrap()), (0, 1));
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_commit_holds_a_bucket_to_its_quota() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        store.update_bucket("b", BucketChange::Quota(Some(10))).await.unwrap();
        put_small(&store, "b", "k".into(), vec![1; 8]).await.unwrap();
        put_small(&store, "b", "k".into(), vec![2; 9]).await.expect("an overwrite frees the bytes it replaces");
        assert_eq!(put_small(&store, "b", "j".into(), vec![3; 2]).await.unwrap_err().code, "QuotaExceeded");
        store.update_bucket("b", BucketChange::Quota(Some(5))).await.unwrap();
        delete_one(&store, "k", None).await;
        put_small(&store, "b", "j".into(), vec![3; 2]).await.expect("the delete freed the bytes");
        assert_eq!(store.bucket_usage("b").unwrap(), (2, 1));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn uploads_end_with_their_bucket_and_refuse_object_lock_without_it() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let upload = |legal_hold| Upload { bucket: "b".into(), key: "k".into(), headers: vec![], tags: vec![], retention: None, legal_hold, created: 0, checksum: None, sse: None, acl: None, owner: None };
        assert_eq!(store.create_upload(upload(true), None).await.unwrap_err().code, "InvalidRequest");
        let id = store.create_upload(upload(false), Some("alt")).await.unwrap();
        let anonymous = store.create_upload(upload(false), None).await.unwrap();
        assert_eq!(store.initiator(&id).unwrap().as_deref(), Some("alt"));
        let listed: Vec<_> = store.list_uploads("b", "").unwrap().into_iter().map(|(id, _, by)| (id, by)).collect();
        assert!(listed.contains(&(id.clone(), Some("alt".into()))) && listed.contains(&(anonymous, None)), "{listed:?}");
        let part = Part { blob: Blob { id: 9, len: 5, stored: 5, compressed: false }, md5: [0; 16], mtime: 0, checksum: None };
        store.put_part(&id, "b", "k", 1, part).await.unwrap();
        store.delete_bucket("b").await.unwrap();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        assert!(store.list_uploads("b", "").unwrap().is_empty(), "an upload outlived its bucket");
        assert_eq!(store.initiator(&id).unwrap(), None, "an upload's initiator outlived it");
        assert!(store.blob_refs().unwrap().is_empty(), "a part outlived its upload");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unbarriered_put_that_missed_default_encryption_is_refused_for_a_retry() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        // As if the node that took the put had not yet applied the change.
        store.update_bucket("b", BucketChange::Encryption(Some(crate::sse::Mode::S3))).await.unwrap();
        let put = |key: &'static str, check_sse| {
            let meta = ObjectMeta { size: 5, etag: crate::hex::encode(Md5::digest(b"plain")), ..ObjectMeta::new(store.next_seq(), vec![]) };
            store.put_checking_sse("b", key, meta, Some(b"plain"), Expect::default(), check_sse, None)
        };
        let e = put("k", true).await.unwrap_err();
        assert_eq!(e.code, "ServiceUnavailable", "{e:?}");
        assert!(store.get("b", "k", None, false).is_err_and(|e| e.code == "NoSuchKey"), "a refused put wrote its version");
        assert_eq!(store.bucket_usage("b").unwrap(), (0, 0), "a refused put counted towards usage");
        // A plain Put keeps the meaning it had when it was logged, on replay too.
        put("k", false).await.unwrap();
        assert_eq!(body(&store, "k", None).unwrap(), b"plain");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn logging_configurations_keep_their_time_and_end_with_their_bucket() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        assert_eq!(store.logging_of("b"), None);
        let config = |prefix: &str, changed| Logging { target: "t".into(), prefix: prefix.into(), partitioned: None, changed };
        store.update_bucket("b", BucketChange::Logging(Some(config("log/", 1)))).await.unwrap();
        assert_eq!(store.logging_of("b"), Some(config("log/", 1)), "the cache missed a change");
        store.update_bucket("b", BucketChange::Logging(Some(config("log/", 2)))).await.unwrap();
        assert_eq!(store.logging("b").unwrap(), Some(config("log/", 1)), "the same configuration took a new time");
        store.update_bucket("b", BucketChange::Logging(Some(config("other/", 3)))).await.unwrap();
        assert_eq!(store.logging_of("b"), Some(config("other/", 3)));
        store.update_bucket("b", BucketChange::Logging(None)).await.unwrap();
        assert_eq!((store.logging("b").unwrap(), store.logging_of("b")), (None, None));
        store.update_bucket("b", BucketChange::Logging(Some(config("log/", 4)))).await.unwrap();
        store.delete_bucket("b").await.unwrap();
        assert_eq!(store.logging_of("b"), None, "the cache kept a deleted bucket's configuration");
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        assert_eq!(store.logging("b").unwrap(), None, "logging outlived its bucket");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn enforced_ownership_keeps_acls_off() {
        let (dir, store) = temp_store();
        let public = || crate::access::canned("public-read", "o").ok();
        let code = |r: Result<(), S3Error>| r.unwrap_err().code;
        let enforced = Some(Ownership::BucketOwnerEnforced);
        assert_eq!(code(store.create_bucket("p", false, "o", public(), enforced).await), "InvalidBucketAclWithObjectOwnership");
        assert!(store.bucket("p").is_err_and(|e| e.code == "NoSuchBucket"), "a refused create wrote the bucket");
        store.create_bucket("b", false, "o", public(), None).await.unwrap();
        assert_eq!(store.ownership("b").unwrap(), None);
        assert_eq!(code(store.update_bucket("b", BucketChange::Ownership(enforced)).await), "InvalidBucketAclWithObjectOwnership");
        store.update_bucket("b", BucketChange::Acl(Some(crate::access::default_acl("o")))).await.unwrap();
        store.update_bucket("b", BucketChange::Ownership(enforced)).await.unwrap();
        assert_eq!(store.ownership("b").unwrap(), enforced);
        assert_eq!(code(store.update_bucket("b", BucketChange::Acl(public())).await), "AccessControlListNotSupported");
        store.update_bucket("b", BucketChange::Ownership(None)).await.unwrap();
        assert_eq!(store.ownership("b").unwrap(), None);
        store.update_bucket("b", BucketChange::Ownership(Some(Ownership::BucketOwnerPreferred))).await.unwrap();
        store.delete_bucket("b").await.unwrap();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        assert_eq!(store.ownership("b").unwrap(), None, "ownership controls outlived their bucket");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stored_users_keep_unique_keys_and_known_policies() {
        let (dir, store) = temp_store();
        let user = |id: &str, key: &str, policies: &[&str]| IamUser { id: id.into(), email: None, access_key: key.into(), secret_key: "secret123".into(), policies: policies.iter().map(|p| p.to_string()).collect(), keys: Vec::new(), disabled: false, rate: None, limits: Default::default() };
        store.put_user(user("a", "key-a", &["readonly"])).await.unwrap();
        store.put_user(user("a", "key-a", &[])).await.expect("a user keeps its own key");
        assert_eq!(store.put_user(user("b", "key-a", &[])).await.unwrap_err().code, "Conflict");
        assert!(store.put_user(user("b", "key-b", &["gone"])).await.is_err(), "stored a user with an unknown policy");
        store.put_policy("mine", r#"{"Version":"2012-10-17","Statement":[]}"#).await.unwrap();
        store.put_user(user("b", "key-b", &["mine"])).await.unwrap();
        assert_eq!(store.iam().unwrap().users.iter().map(|u| u.id.as_str()).collect::<Vec<_>>(), ["a", "b"]);
        let key = |k: &str| AccessKey { access_key: k.into(), secret_key: "secret123".into(), name: String::new(), created: 0, expires: None, policies: None, rate: None, limits: Default::default() };
        assert_eq!(store.put_user(IamUser { keys: vec![key("key-b")], ..user("a", "key-a", &[]) }).await.unwrap_err().code, "Conflict", "took b's access key as an extra key");
        assert_eq!(store.put_user(IamUser { keys: vec![key("k2"), key("k2")], ..user("a", "key-a", &[]) }).await.unwrap_err().code, "Conflict");
        store.put_user(IamUser { keys: vec![key("k2")], ..user("a", "key-a", &[]) }).await.unwrap();
        assert_eq!(store.put_user(user("c", "k2", &[])).await.unwrap_err().code, "Conflict", "took a's extra key as a main key");

        let group = |members: &[&str], policies: &[&str]| IamGroup { name: "g".into(), members: members.iter().map(|m| m.to_string()).collect(), policies: policies.iter().map(|p| p.to_string()).collect() };
        assert!(store.put_group(group(&["a"], &["gone"])).await.is_err(), "stored a group with an unknown policy");
        store.put_group(group(&["a", "b"], &["mine"])).await.unwrap();
        assert_eq!(store.delete_policy("mine").await.unwrap_err().code, "DeleteConflict");
        store.put_user(user("b", "key-b", &[])).await.unwrap();
        assert_eq!(store.delete_policy("mine").await.unwrap_err().code, "DeleteConflict", "deleted a policy a group names");
        store.delete_user("a").await.unwrap();
        assert_eq!(store.iam().unwrap().groups[0].members, ["b"], "a deleted user stayed in its group");
        store.delete_group("g").await.unwrap();
        store.delete_policy("mine").await.unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn watchers_see_committed_versions() {
        use http_body_util::BodyExt;
        let (dir, store) = temp_store();
        store.create_bucket("watched", false, "o", None, None).await.unwrap();
        let mut body = crate::notify::watch(Some("watched".into()));
        store.put("watched", "k", ObjectMeta::new(store.next_seq(), vec![]), None, Expect::default()).await.unwrap();
        let line = body.frame().await.unwrap().unwrap().into_data().unwrap();
        let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
        assert_eq!((v["key"].as_str(), v["event"].as_str()), (Some("k"), Some("s3:ObjectCreated:*")));
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_repeated_rehome_keeps_the_copy() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let blob = |id: u128| Blob { id, len: 5, stored: 5, compressed: false };
        let seq = store.next_seq();
        let meta = ObjectMeta { size: 5, data: Data::Blobs(vec![blob(1)]), ..ObjectMeta::new(seq, vec![]) };
        store.put("b", "k", meta, None, Expect::default()).await.unwrap();
        let at = BlobAt::Version { bucket: "b".into(), key: "k".into(), seq };
        let rehome = || store.run(Op::Rehome { at: at.clone(), from: 1, to: 2 }, None);
        assert_eq!(rehome().await.unwrap().garbage(), [blob(1)]);
        assert!(rehome().await.unwrap().garbage().is_empty(), "applied again, it must not return the copy");
        assert_eq!(store.blob_refs().unwrap().iter().map(|(_, b)| b.id).collect::<Vec<_>>(), [2]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn batched_writes_fail_independently() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();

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
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let key = |i: u32| format!("k{i:03}");
        let data = |i: u32, generation: u32| vec![(i + generation) as u8; 1000];
        // ~200 KiB of records over 64 KiB test segments, then overwrite 9 in 10 objects.
        for i in 0..200 {
            put_small(&store, "b", key(i), data(i, 0)).await.unwrap();
        }
        for i in (0..200).filter(|i| i % 10 != 0) {
            put_small(&store, "b", key(i), data(i, 1)).await.unwrap();
        }
        let first = store.primary().segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();

        assert!(!store.primary().segments.ids().unwrap().contains(&first), "mostly-dead segment was not compacted");
        for i in 0..200 {
            assert_eq!(body(&store, &key(i), None).unwrap(), data(i, if i % 10 == 0 { 0 } else { 1 }), "object {i}");
        }
        let tx = store.primary().db.begin_read().unwrap();
        let live: u64 = tx.open_table(SEGMENTS).unwrap().iter().unwrap().map(|e| e.unwrap().1.value()).sum();
        assert_eq!(live, (0..200).map(|i| segment::record_len("b", &key(i), 1000)).sum::<u64>());
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_relocates_in_small_rounds() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        // ~180 tiny live objects and ~220 overwritten ones so the first 64 KiB segment is under
        // half live while still holding > COMPACT_OPS live records.
        for i in 0..400u32 {
            put_small(&store, "b", format!("k{i:03}"), vec![i as u8; 100]).await.unwrap();
        }
        for i in (0..400u32).filter(|i| i % 5 != 0) {
            put_small(&store, "b", format!("k{i:03}"), vec![i as u8; 100]).await.unwrap();
        }
        let first = store.primary().segments.ids().unwrap()[0];
        let before = METRICS.commit_batches.load(Ordering::Relaxed);
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();
        let rounds = METRICS.commit_batches.load(Ordering::Relaxed) - before;
        assert!(!store.primary().segments.ids().unwrap().contains(&first), "first segment was not compacted");
        // At least 3 rounds (2+ relocate chunks plus retire), rather than dumping all live records at once.
        assert!(rounds >= 3, "expected compaction to split relocations into small rounds, got {rounds}");
        for i in 0..400u32 {
            assert_eq!(body(&store, &format!("k{i:03}"), None).unwrap(), vec![i as u8; 100]);
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn only_blobs_still_referenced_count_as_beyond_repair() {
        let (dir, store) = temp_store();
        store.note_scrub();
        assert!(unix_ms() - store.last_scrub().unwrap() < 10_000);
        assert_eq!(store.beyond_repair(vec![(7, ErrorKind::InvalidData.into())]), 0, "deleted while it was checked");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_scrub_rewrites_damaged_small_objects_from_another_disk() {
        use std::os::unix::fs::FileExt;
        let dirs = [(); 2].map(|()| std::env::temp_dir().join(format!("objelith-test-{}", uuid::Uuid::new_v4().simple())));
        let store = Store::open(Arc::new(crate::erasure::Disks::open(dirs.to_vec(), None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        for i in 0..150 {
            put_small(&store, "b", format!("k{i:03}"), vec![i as u8; 1000]).await.unwrap();
        }
        let copies = || store.replicas.iter().map(|r| r.read().unwrap().clone().unwrap()).collect::<Vec<_>>();
        let first = copies()[0].segments.ids().unwrap()[0];
        for (r, at) in copies().iter().zip([5_000, 30_000]) {
            let file = fs::OpenOptions::new().write(true).open(r.segments.path(first)).unwrap();
            file.write_all_at(b"rot", at).unwrap();
            assert!(!r.segments.sound(first).unwrap());
        }
        let s = store.clone();
        tokio::task::spawn_blocking(move || {
            s.scrub_segments(&mpsc::channel().1);
            s.rewrite_damaged();
            s.compact().unwrap();
        })
        .await
        .unwrap();
        for r in copies() {
            let ids = r.segments.ids().unwrap();
            assert!(!ids.contains(&first), "the damaged segment is gone");
            assert!(ids.into_iter().all(|s| r.segments.sound(s).unwrap()));
        }
        for i in 0..150 {
            assert_eq!(body(&store, &format!("k{i:03}"), None).unwrap(), vec![i as u8; 1000]);
        }
        for d in dirs {
            fs::remove_dir_all(d).unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn compaction_moves_older_versions() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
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
            delete_one(&store, &key(i), Some(VersionRef::parse(&first_versions[i as usize]).unwrap())).await;
        }
        let first = store.primary().segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();

        assert!(!store.primary().segments.ids().unwrap().contains(&first), "mostly-dead segment was not compacted");
        for i in (0..150).step_by(10) {
            assert_eq!(body(&store, &key(i), Some(&first_versions[i as usize])).unwrap(), vec![i as u8; 1000], "older version of {i}");
            assert_eq!(body(&store, &key(i), None).unwrap(), vec![i as u8 + 1; 1000], "newest version of {i}");
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn versions_take_the_order_they_apply_in() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        store.create_bucket("c", false, "o", None, None).await.unwrap();
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let first = put_small(&store, "b", "k".into(), b"first".to_vec()).await.unwrap().unwrap();
        let lagging = ObjectMeta { size: 4, etag: crate::hex::encode(Md5::digest(b"late")), ..ObjectMeta::new(1, vec![]) };
        let late = store.put("b", "k", lagging, Some(b"late"), Expect::default()).await.unwrap().1.unwrap();
        assert!(late > first, "{late} after {first}");
        assert_eq!(body(&store, "k", None).unwrap(), b"late");
        let target = DeleteTarget { key: "k".into(), version: None, proposed_seq: 2, expect: Expect::default(), bypass_governance: false };
        let marker = store.delete("b", vec![target], None).await.unwrap().pop().unwrap().unwrap();
        assert!(marker.version_id.unwrap() > late);
        assert!(store.get("b", "k", None, false).is_err(), "the delete left a version current");

        for generation in 0..2 {
            for i in 0..100 {
                put_small(&store, "c", format!("f{i:03}"), vec![generation; 1000]).await.unwrap();
            }
        }
        let oldest = store.primary().segments.ids().unwrap()[0];
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();
        assert!(!store.primary().segments.ids().unwrap().contains(&oldest), "the oldest segment was not compacted");
        assert_eq!(body(&store, "k", Some(&late)).unwrap(), b"late");
        assert_eq!(body(&store, "k", Some(&first)).unwrap(), b"first");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn versioning_lifecycle() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        assert_eq!(put_small(&store, "b", "k".into(), b"v0".to_vec()).await.unwrap(), None);
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let v1 = put_small(&store, "b", "k".into(), b"v1".to_vec()).await.unwrap().unwrap();
        let v2 = put_small(&store, "b", "k".into(), b"v2".to_vec()).await.unwrap().unwrap();
        assert_eq!(body(&store, "k", None).unwrap(), b"v2");
        assert_eq!(body(&store, "k", Some(&v1)).unwrap(), b"v1");
        assert_eq!(body(&store, "k", Some("null")).unwrap(), b"v0", "pre-versioning object survives as the null version");

        let marker = delete_one(&store, "k", None).await;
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

        delete_one(&store, "k", Some(VersionRef::parse(&marker_id).unwrap())).await;
        assert_eq!(body(&store, "k", None).unwrap(), b"v2");

        store.update_bucket("b", BucketChange::Versioning(Versioning::Suspended)).await.unwrap();
        assert_eq!(put_small(&store, "b", "k".into(), b"s1".to_vec()).await.unwrap(), None, "suspended buckets report no version id, as AWS does");
        let all = ids(store.list_versions("b", "", None, "", None, 10).unwrap());
        assert_eq!(all, [("null".into(), true), (v2.clone(), false), (v1, false)]);
        assert_eq!(body(&store, "k", Some("null")).unwrap(), b"s1");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn versioning_leaves_out_excluded_keys() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let ex = Exclusions { prefixes: vec!["tmp/".into(), "jobs/*/_temporary/".into()], folders: true };
        let refused = store.update_bucket("b", BucketChange::VersioningExcluding(Versioning::Suspended, ex.clone())).await.unwrap_err();
        assert_eq!(refused.code, "InvalidBucketState");
        store.update_bucket("b", BucketChange::VersioningExcluding(Versioning::Enabled, ex)).await.unwrap();
        for key in ["tmp/a", "jobs/7/_temporary/part", "dir/", "data/a", "jobs/7/out"] {
            for body in [b"1", b"2"] {
                put_small(&store, "b", key.into(), body.to_vec()).await.unwrap();
            }
        }
        let count = |key: &str| store.list_versions("b", key, None, "", None, 10).unwrap().entries.len();
        assert_eq!([count("tmp/a"), count("jobs/7/_temporary/part"), count("dir/"), count("data/a"), count("jobs/7/out")], [1, 1, 1, 2, 2]);
        assert!(delete_one(&store, "tmp/a", None).await.version_id.is_some_and(|v| v == "null"), "a delete leaves a null delete marker");
        assert_eq!(count("tmp/a"), 1);
        let lock = store.update_bucket("b", BucketChange::ObjectLock(None)).await.unwrap_err();
        assert_eq!(lock.code, "InvalidBucketState");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn object_lock_protects_versions() {
        let (dir, store) = temp_store();
        store.create_bucket("b", true, "o", None, None).await.unwrap();
        let until = unix_ms() + 3_600_000;
        let put = |mode| {
            let meta = ObjectMeta { etag: crate::hex::encode(Md5::digest(b"x")), size: 1, retention: Some(Retention { mode, until }), ..ObjectMeta::new(store.next_seq(), vec![]) };
            store.put("b", "k", meta, Some(b"x"), Expect::default())
        };
        let delete = |v: &str, bypass| {
            let target = DeleteTarget { key: "k".into(), version: VersionRef::parse(v), proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: bypass };
            store.delete("b", vec![target], None)
        };
        let governed = put(LockMode::Governance).await.unwrap().1.unwrap();
        let compliant = put(LockMode::Compliance).await.unwrap().1.unwrap();

        let code = |r: Vec<Result<Deleted, S3Error>>| r.into_iter().next().unwrap().map(drop).map_err(|e| e.code);
        assert_eq!(code(delete(&governed, false).await.unwrap()), Err("AccessDenied"));
        assert_eq!(code(delete(&compliant, true).await.unwrap()), Err("AccessDenied"), "bypass does not unlock COMPLIANCE");
        let weaken = VersionChange::Retention { retention: Retention { mode: LockMode::Governance, until }, bypass: true, now: unix_ms() };
        assert_eq!(store.update_version("b", "k", VersionRef::parse(&compliant), weaken).await.unwrap_err().code, "AccessDenied");
        let extend = VersionChange::Retention { retention: Retention { mode: LockMode::Compliance, until: until + 1 }, bypass: false, now: unix_ms() };
        store.update_version("b", "k", VersionRef::parse(&compliant), extend).await.unwrap();
        // A delete without a version only adds a delete marker, which locks do not prevent.
        let marker = DeleteTarget { key: "k".into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
        assert!(store.delete("b", vec![marker], None).await.unwrap()[0].as_ref().unwrap().delete_marker);
        assert_eq!(code(delete(&governed, true).await.unwrap()), Ok(()));
        let suspend = store.update_bucket("b", BucketChange::Versioning(Versioning::Suspended)).await;
        assert_eq!(suspend.unwrap_err().code, "InvalidBucketState");
        fs::remove_dir_all(dir).unwrap();
    }

    /// Copies the files a crash would leave: redb as of its last durable commit, the log as written.
    fn crash_copy(dir: &Path) -> PathBuf {
        let copy = dir.with_file_name(format!("objelith-crashed-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(copy.join("segments")).unwrap();
        fs::copy(dir.join("meta.redb"), copy.join("meta.redb")).unwrap();
        for e in fs::read_dir(dir.join("segments")).unwrap() {
            let e = e.unwrap();
            fs::copy(e.path(), copy.join("segments").join(e.file_name())).unwrap();
        }
        copy
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn disks_mirror_metadata_and_heal_at_startup() {
        let root = std::env::temp_dir().join(format!("objelith-set-{}", uuid::Uuid::new_v4().simple()));
        let paths: Vec<PathBuf> = (0..3).map(|i| root.join(format!("d{i}"))).collect();
        let open = |paths: &[PathBuf]| Store::open(Arc::new(Disks::open(paths.to_vec(), None).unwrap()), 1 << 20).unwrap();
        let store = open(&paths);
        assert_eq!((store.disks.pools[0].data, store.disks.pools[0].parity), (2, 1));
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        put_small(&store, "b", "early".into(), b"1".to_vec()).await.unwrap();
        // A copy of disk 2 as it was now, as if it went away and came back.
        let stale = crash_copy(&paths[2]);
        fs::copy(paths[2].join("format.json"), stale.join("format.json")).unwrap();
        for i in 0..20 {
            put_small(&store, "b", format!("k{i}"), vec![i; 10]).await.unwrap();
        }
        store.disks.fail(1, &"test");
        put_small(&store, "b", "degraded".into(), b"2".to_vec()).await.unwrap();

        let restarted: Vec<PathBuf> = (0..3).map(|i| root.join(format!("r{i}"))).collect();
        for (i, to) in restarted.iter().enumerate() {
            let c = if i == 2 { stale.clone() } else { crash_copy(&paths[i]) };
            fs::copy(paths[i].join("format.json"), c.join("format.json")).unwrap();
            fs::rename(c, to).unwrap();
        }
        let store = open(&restarted);
        let ops = |d: usize| store.replicas[d].read().unwrap().as_ref().unwrap().db.begin_read().unwrap().open_table(META).unwrap().get("ops").unwrap().unwrap().value();
        assert_eq!(ops(2), ops(0), "the stale disk got a copy");
        assert_eq!(ops(1), ops(0), "the disk that failed late got a copy too");
        // The healed disk alone serves reads; below the write quorum, writes stop.
        store.disks.fail(0, &"test");
        store.disks.fail(1, &"test");
        assert_eq!(store.get("b", "degraded", None, true).unwrap().1.unwrap().as_ref(), b"2");
        assert_eq!(store.list("b", "", None, "", 100).unwrap().objects.len(), 22);
        assert!(put_small(&store, "b", "lost".into(), b"3".to_vec()).await.is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_disk_that_comes_back_gets_current_metadata_while_writes_go_on() {
        let root = std::env::temp_dir().join(format!("objelith-refresh-{}", uuid::Uuid::new_v4().simple()));
        let paths: Vec<PathBuf> = (0..4).map(|i| root.join(format!("d{i}"))).collect();
        let open = || Store::open(Arc::new(Disks::open(paths.clone(), None).unwrap()), 1 << 20).unwrap();
        let store = open();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        for i in 0..100 {
            put_small(&store, "b", format!("k{i:04}"), vec![i as u8; 2000]).await.unwrap(); // fills several segments
        }
        store.disks.fail(3, &"test");
        put_small(&store, "b", "missed".into(), b"1".to_vec()).await.unwrap();
        fs::remove_dir_all(&paths[3]).unwrap(); // a new, empty drive

        let done = Arc::new(AtomicBool::new(false));
        let writing = tokio::spawn({
            let (store, done) = (store.clone(), done.clone());
            async move {
                let mut n = 100;
                while !done.load(Ordering::Relaxed) || n < 200 {
                    put_small(&store, "b", format!("k{n:04}"), vec![n as u8; 2000]).await.unwrap();
                    n += 1;
                }
                n
            }
        });
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.probe()).await.unwrap();
        assert!(store.disks.meta_current(3));
        done.store(true, Ordering::Relaxed);
        let n = writing.await.unwrap();

        // Two more fail: too few for writes, until they are back.
        store.disks.fail(0, &"test");
        store.disks.fail(1, &"test");
        let e = put_small(&store, "b", "refused".into(), b"2".to_vec()).await.unwrap_err();
        assert_eq!((e.code, e.outcome_unknown), ("ServiceUnavailable", false), "{e:?}");
        let s = store.clone();
        tokio::task::spawn_blocking(move || s.probe()).await.unwrap();
        put_small(&store, "b", "after".into(), b"3".to_vec()).await.unwrap();

        // Every disk alone has everything, now and after a crash.
        let check = |store: &Store, when: &str| {
            for d in 0..4 {
                (0..4).filter(|&o| o != d).for_each(|o| store.disks.fail(o, &"test"));
                assert!(store.disks.set_meta_current(d));
                for i in 0..n {
                    let (_, body, _) = store.get("b", &format!("k{i:04}"), None, true).unwrap();
                    assert_eq!(body.unwrap(), vec![i as u8; 2000], "disk {d}, k{i:04}, {when}");
                }
                assert_eq!(store.list("b", "", None, "", 1000).unwrap().objects.len(), n + 2, "disk {d}, {when}");
                store.disks.probe();
            }
        };
        let crashed: Vec<PathBuf> = paths.iter().map(|p| crash_copy(p)).collect();
        check(&store, "live");
        for (c, p) in crashed.iter().zip(&paths) {
            fs::copy(p.join("format.json"), c.join("format.json")).unwrap();
        }
        let store = Store::open(Arc::new(Disks::open(crashed, None).unwrap()), 1 << 20).unwrap();
        let ops = |d: usize| store.replicas[d].read().unwrap().as_ref().unwrap().db.begin_read().unwrap().open_table(META).unwrap().get("ops").unwrap().unwrap().value();
        assert_eq!([ops(1), ops(2), ops(3)], [ops(0); 3]);
        check(&store, "after a crash");
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn listings_page_from_their_markers() {
        let (_, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        store.create_bucket("c", false, "o", None, None).await.unwrap();
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        for i in 0..7 {
            put_small(&store, "b", "k".into(), vec![i]).await.unwrap();
        }
        put_small(&store, "b", "l".into(), vec![9]).await.unwrap();
        let ids = |entries: Vec<VersionEntry>| -> Vec<(String, String, bool)> {
            entries.into_iter().filter_map(|e| if let VersionEntry::Version { key, meta, latest } = e { Some((key, meta.version_id(), latest)) } else { None }).collect()
        };
        let all = ids(store.list_versions("b", "", None, "", None, 1000).unwrap().entries);
        assert_eq!(all.len(), 8);
        let (mut paged, mut key_marker, mut version_marker) = (Vec::new(), String::new(), None);
        loop {
            let page = ids(store.list_versions("b", "", None, &key_marker, version_marker, 3).unwrap().entries);
            let Some((key, version, _)) = page.last().cloned() else { break };
            paged.extend(page);
            (key_marker, version_marker) = (key, VersionRef::parse(&version));
        }
        assert_eq!(paged, all);

        let upload = |bucket: &str, key: &str| Upload { bucket: bucket.into(), key: key.into(), headers: vec![], tags: vec![], retention: None, legal_hold: false, created: 0, checksum: None, sse: None, acl: None, owner: None };
        let mut want = Vec::new();
        for (bucket, key) in [("b", "y"), ("c", "a"), ("b", "x"), ("b", "x"), ("b", "z")] {
            let id = store.create_upload(upload(bucket, key), None).await.unwrap();
            if bucket == "b" {
                want.push((key.to_owned(), id));
            }
        }
        let (gone_key, gone_id) = want.pop().unwrap();
        store.abort_upload(&gone_id, "b", &gone_key).await.unwrap();
        want.sort();
        let listed = |store: &Store, prefix| store.list_uploads("b", prefix).unwrap().into_iter().map(|(id, up, _)| (up.key, id)).collect::<Vec<_>>();
        assert_eq!(listed(&store, ""), want);
        assert_eq!(listed(&store, "x"), want[..2]);
        let mut from = Vec::new();
        store.each_upload("b", "", (&want[1].0, &want[1].1), |id, up, _| {
            from.push((up.key, id.to_owned()));
            true
        })
        .unwrap();
        assert_eq!(from, want[1..]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn open_rebuilds_a_missing_upload_index() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let upload = |key: &str| Upload { bucket: "b".into(), key: key.into(), headers: vec![], tags: vec![], retention: None, legal_hold: false, created: 0, checksum: None, sse: None, acl: None, owner: None };
        let mut want = Vec::new();
        for key in ["y", "x", "x"] {
            want.push((key.to_owned(), store.create_upload(upload(key), None).await.unwrap()));
        }
        want.sort();
        let (s, snap) = (store.clone(), dir.join("snap"));
        let to = snap.clone();
        tokio::task::spawn_blocking(move || write_snapshot(&s.primary(), &to)).await.unwrap().unwrap();
        let raw = Database::open(snap.join("meta.redb")).unwrap();
        let tx = raw.begin_write().unwrap();
        tx.delete_table(UPLOAD_KEYS).unwrap();
        tx.commit().unwrap();
        drop(raw);
        let reopened = Store::open(Arc::new(Disks::open(vec![snap], None).unwrap()), 1 << 20).unwrap();
        let listed: Vec<_> = reopened.list_uploads("b", "").unwrap().into_iter().map(|(id, up, _)| (up.key, id)).collect();
        assert_eq!(listed, want);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replay_restores_acknowledged_writes() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        for i in 0..50 {
            put_small(&store, "b", format!("k{i:02}"), vec![i; 100]).await.unwrap();
        }
        put_small(&store, "b", "k00".into(), b"overwritten".to_vec()).await.unwrap();
        delete_one(&store, "k01", None).await;
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let v = put_small(&store, "b", "k02".into(), b"versioned".to_vec()).await.unwrap().unwrap();

        let copy = crash_copy(&dir);
        // The copy's database lacks the writes: only replay can bring them back.
        let raw = Database::open(copy.join("meta.redb")).unwrap();
        assert!(raw.begin_read().unwrap().open_table(BUCKETS).unwrap().get("b").unwrap().is_none(), "writes were already durable in redb");
        drop(raw);

        let recovered = Store::open(std::sync::Arc::new(crate::erasure::Disks::open(vec![copy.clone()], None).unwrap()), 1 << 20).unwrap();
        let body = |key: &str, version: Option<&str>| recovered.get("b", key, version.map(|v| VersionRef::parse(v).unwrap()), true).map(|r| r.1.unwrap().to_vec());
        assert_eq!(body("k00", None).unwrap(), b"overwritten");
        assert!(body("k01", None).is_err(), "deleted object came back");
        assert_eq!(body("k02", Some(&v)).unwrap(), b"versioned");
        assert_eq!(body("k02", Some("null")).unwrap(), vec![2; 100]);
        assert_eq!(body("k49", None).unwrap(), vec![49; 100]);
        assert_eq!(recovered.list("b", "", None, "", 1000).unwrap().objects.len(), 49);
        // New writes continue the sequence instead of reusing replayed version ids.
        assert!(recovered.next_seq() > VersionRef::parse(&v).map(|v| if let VersionRef::Seq(s) = v { s } else { 0 }).unwrap());
        fs::remove_dir_all(dir).unwrap();
        fs::remove_dir_all(copy).unwrap();
    }

    /// Random writes, overwrites and deletes, then a crash: redb as last made durable, the log
    /// as written, and the tail of its last segment torn by a write that was never
    /// acknowledged. The store reopens with every acknowledged write and nothing else, and
    /// again from a crash right after that replay.
    #[test]
    fn fuzz_crash_recovery() {
        // Without upkeep, so that thousands of cases do not run out of threads.
        let open = |dir: &Path| Store::open_without_upkeep(Arc::new(Disks::open(vec![dir.to_path_buf()], None).unwrap()), 1 << 20, None, Duration::ZERO).unwrap().store;
        let rt = tokio::runtime::Runtime::new().unwrap();
        crate::fuzz::run("fuzz_crash_recovery", 20, |rng| {
            rt.block_on(async {
                let dir = std::env::temp_dir().join(format!("objelith-test-{}", uuid::Uuid::new_v4().simple()));
                let store = open(&dir);
                store.create_bucket("b", false, "o", None, None).await.unwrap();
                let mut want: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
                for _ in 0..rng.below(60) + 1 {
                    let key = format!("k{}", rng.below(12));
                    match rng.below(10) {
                        0 => {
                            delete_one(&store, &key, None).await;
                            want.insert(key, None);
                        }
                        1 if rng.chance(5) => store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap(),
                        _ => {
                            let body = rng.data(4000);
                            put_small(&store, "b", key.clone(), body.clone()).await.unwrap();
                            want.insert(key, Some(body));
                        }
                    }
                }
                let copy = crash_copy(&dir);
                let segs = copy.join("segments");
                let last = fs::read_dir(&segs).unwrap().map(|e| e.unwrap().path()).max().unwrap();
                let tail = match rng.below(3) {
                    0 => Vec::new(),
                    1 => {
                        let len = rng.len(200);
                        let op = rng.bytes(len);
                        let record = segment::encode("b", "torn", rng.next(), &rng.data(4000), &op);
                        record[..rng.below(record.len())].to_vec()
                    }
                    _ => rng.data(300),
                };
                std::io::Write::write_all(&mut fs::OpenOptions::new().append(true).open(&last).unwrap(), &tail).unwrap();
                let check = |store: &Store, when: &str| {
                    for (key, body) in &want {
                        match (body, store.get("b", key, None, true)) {
                            (Some(b), Ok(got)) => assert!(got.1.as_deref() == Some(b.as_slice()), "{key} reads back wrong {when}"),
                            (None, Err(_)) => {}
                            (b, got) => panic!("{key} {when}: want {:?} bytes, got {:?}", b.as_ref().map(Vec::len), got.map(|g| g.1.map(|b| b.len()))),
                        }
                    }
                    let listed = store.list("b", "", None, "", 1000).unwrap().objects.len();
                    assert_eq!(listed, want.values().flatten().count(), "objects listed {when}");
                };
                let recovered = open(&copy);
                check(&recovered, "after the crash");
                let again = crash_copy(&copy);
                check(&open(&again), "after a crash right after replay");
                for d in [dir, copy, again] {
                    fs::remove_dir_all(d).unwrap();
                }
            });
        });
    }

    #[test]
    fn replay_drops_a_torn_raft_apply() {
        let dir = std::env::temp_dir().join(format!("objelith-torn-{}", uuid::Uuid::new_v4().simple()));
        let segs = Arc::new(Segments::open(dir.join("segments")).unwrap());
        let rec = |op: Op| segment::encode("", "", 0, &[], &encode(&op).unwrap());
        let bucket = |name: &str| rec(Op::CreateBucket { bucket: name.into(), created: 0, object_lock: false, owner: "o".into(), acl: None });
        let entry = |index, ops| rec(Op::Entry { index, term: 1, ops });
        // A whole entry, a local record, then an entry cut short after one of its two ops.
        let records = [entry(1, 2), bucket("a"), bucket("b"), bucket("local"), entry(2, 2), bucket("torn")];
        segs.writer_at(1).unwrap().append(&records.iter().map(Vec::as_slice).collect::<Vec<_>>(), true).unwrap();
        let db = Database::create(dir.join("meta.redb")).unwrap();
        replay(&db, &segs, Loc { seg: 2, offset: 0 }).unwrap();
        let tx = db.begin_read().unwrap();
        let buckets = tx.open_table(BUCKETS).unwrap();
        for (b, there) in [("a", true), ("b", true), ("local", true), ("torn", false)] {
            assert_eq!(buckets.get(b).unwrap().is_some(), there, "bucket {b}");
        }
        assert_eq!(tx.open_table(META).unwrap().get("raft_index").unwrap().unwrap().value(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_holds_the_state_at_its_index() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let key = |i: u64| format!("k{i:03}");
        let data = |i: u64| vec![i as u8; 1000];
        // As in a cluster: each write is followed by the Raft entry that carried it, so entry i
        // means keys 1..=i, and key i + 1 too if the read fell between its write and its entry.
        let writer = store.clone();
        let writes = tokio::spawn(async move {
            for i in 1..=400 {
                put_small(&writer, "b", key(i), data(i)).await.unwrap();
                writer.run(Op::Applied { index: i, term: 1 }, None).await.unwrap();
            }
        });
        while store.list("b", "", None, "", 1000).unwrap().objects.len() < 100 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let (s, snap) = (store.clone(), dir.join("snap"));
        let to = snap.clone();
        let index = tokio::task::spawn_blocking(move || write_snapshot(&s.primary(), &to)).await.unwrap().unwrap();
        writes.await.unwrap();

        // Opening it replays nothing the read did not see.
        let copy = Store::open(Arc::new(Disks::open(vec![snap], None).unwrap()), 1 << 20).unwrap();
        let tx = copy.primary().db.begin_read().unwrap();
        assert_eq!(tx.open_table(META).unwrap().get("raft_index").unwrap().unwrap().value(), index);
        let listed: Vec<String> = copy.list("b", "", None, "", 1000).unwrap().objects.into_iter().map(|o| o.0).collect();
        let n = listed.len() as u64;
        assert!(n == index || n == index + 1, "{n} keys in a snapshot through entry {index}");
        assert_eq!(listed, (1..=n).map(key).collect::<Vec<_>>());
        for i in 1..=n {
            assert_eq!(body(&copy, &key(i), None).unwrap(), data(i), "{}", key(i));
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn list_meta_matches_object_meta() {
        let cases = [
            ObjectMeta {
                size: 1234,
                etag: "deadbeef".into(),
                mtime: 1_700_000_000_123,
                headers: vec![("content-type".into(), "application/json".into()), ("x-amz-meta-a".into(), "1".into())],
                tags: vec![("k".into(), "v".into())],
                retention: Some(Retention { mode: LockMode::Governance, until: 2_000_000_000_000 }),
                legal_hold: true,
                owner: Some("alice".into()),
                data: Data::Segment(Loc { seg: 3, offset: 4096 }),
                ..ObjectMeta::new(7, vec![])
            },
            ObjectMeta {
                size: 9_000_000,
                etag: "cafebabe-2".into(),
                mtime: 1_710_000_000_456,
                owner: None,
                data: Data::Remote(Box::new(Tiered { class: "GLACIER".into(), remote: "cold".into(), bucket: "archive".into(), key: "t/k".into(), parts: Vec::new() })),
                ..ObjectMeta::new(9, vec![])
            },
        ];
        for meta in cases {
            let bytes = encode(&meta).unwrap();
            let list: ListObject = decode::<ListMeta>(&bytes).unwrap().into();
            assert_eq!(list.size, meta.size);
            assert_eq!(list.etag, meta.etag);
            assert_eq!(list.mtime, meta.mtime);
            assert_eq!(list.owner, meta.owner);
            assert_eq!(list.storage_class(), meta.storage_class());
            for need_owner in [false, true] {
                let fast = decode_list_ref(&bytes, need_owner).expect("fast decode");
                assert_eq!(fast.delete_marker, meta.delete_marker);
                assert_eq!(fast.size, meta.size);
                assert_eq!(fast.etag, meta.etag);
                assert_eq!(fast.mtime, meta.mtime);
                assert_eq!(fast.storage_class, meta.storage_class());
                if need_owner {
                    assert_eq!(fast.owner, meta.owner.as_deref());
                }
            }
        }
    }

    #[tokio::test]
    async fn a_changed_bucket_leaves_the_others_cached() {
        let (dir, store) = temp_store();
        for b in ["a", "b"] {
            assert!(store.bucket(b).is_err());
            store.create_bucket(b, false, "root", None, None).await.unwrap();
        }
        let (a, b) = (store.bucket("a").unwrap(), store.bucket("b").unwrap());
        store.update_bucket("a", BucketChange::Ownership(Some(Ownership::ObjectWriter))).await.unwrap();
        store.update_bucket("a", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        assert_eq!(store.bucket("a").unwrap().versioning, Versioning::Enabled);
        assert_eq!(store.ownership("a").unwrap(), Some(Ownership::ObjectWriter));
        assert_eq!(a.versioning, Versioning::Unversioned);
        assert!(Arc::ptr_eq(&b, &store.bucket("b").unwrap()), "b was read again though only a changed");
        // Mirroring a site turns versioning on in every bucket.
        store.put_settings(vec![(SITE.into(), "PEER".into())], Vec::new()).await.unwrap();
        assert_eq!(store.bucket("b").unwrap().versioning, Versioning::Enabled);
        store.delete_bucket("a").await.unwrap();
        assert!(store.bucket("a").is_err() && store.ownership("a").is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn objects_of_many_parts_are_not_cached() {
        let cache = ObjectCache::default();
        let part = Blob { id: 1, len: 1, stored: 1, compressed: false };
        for (parts, cached) in [(OBJ_PARTS_MAX, true), (OBJ_PARTS_MAX + 1, false)] {
            let key = parts.to_string();
            let meta = ObjectMeta { data: Data::Blobs(vec![part; parts]), ..ObjectMeta::new(1, vec![]) };
            cache.insert("b", &key, Arc::new(meta), cache.epoch("b", &key));
            assert_eq!(cache.get("b", &key).is_some(), cached, "{parts} parts");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn object_cache_invalidates_on_mutations() {
        let dir = std::env::temp_dir().join(format!("objelith-objcache-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(Arc::new(Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("b", false, "root", None, None).await.unwrap();
        put_small(&store, "b", "k".into(), b"v1".to_vec()).await.unwrap();
        assert!(store.get_cached_head("b", "k").unwrap().is_none());
        let (m1, b1, _) = store.get("b", "k", None, true).unwrap();
        assert_eq!(b1.unwrap().as_ref(), b"v1");
        assert_eq!(store.get_cached_head("b", "k").unwrap().unwrap().0.meta.etag, m1.etag);

        // Overwrite invalidates cached metadata.
        put_small(&store, "b", "k".into(), b"v2-longer".to_vec()).await.unwrap();
        assert!(store.get_cached_head("b", "k").unwrap().is_none());
        let (m2, b2, _) = store.get("b", "k", None, true).unwrap();
        assert_eq!(b2.unwrap().as_ref(), b"v2-longer");
        assert_eq!(m2.size, 9);
        assert_eq!(store.get_cached_head("b", "k").unwrap().unwrap().0.meta.size, 9);

        // Tag update invalidates cached metadata.
        store.update_version("b", "k", None, VersionChange::Tags(vec![("env".into(), "prod".into())])).await.unwrap();
        assert!(store.get_cached_head("b", "k").unwrap().is_none());
        assert_eq!(store.get("b", "k", None, false).unwrap().0.tags, vec![("env".into(), "prod".into())]);

        // Delete invalidates cached metadata.
        let target = DeleteTarget { key: "k".into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
        store.delete("b", vec![target], None).await.unwrap();
        assert!(store.get_cached_head("b", "k").unwrap().is_none());
        assert!(store.get("b", "k", None, false).is_err());

        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_page_cache_invalidates_on_mutations() {
        let dir = std::env::temp_dir().join(format!("objelith-listcache-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(Arc::new(Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("b1", false, "root", None, None).await.unwrap();
        store.create_bucket("b2", false, "root", None, None).await.unwrap();

        let make_key = |bucket: &str| ListCacheKey {
            bucket: bucket.to_owned(),
            v2: true,
            prefix: String::new(),
            delimiter: None,
            marker: String::new(),
            max: 1000,
            url: false,
            fetch_owner: false,
            token: None,
            start_after: None,
            owner: "root".to_owned(),
        };
        let k1 = make_key("b1");
        let k2 = make_key("b2");

        let e1 = store.list_cache_epoch("b1");
        let e2 = store.list_cache_epoch("b2");
        store.list_cache_put(k1.clone(), Bytes::from_static(b"<p1/>"), e1);
        store.list_cache_put(k2.clone(), Bytes::from_static(b"<p2/>"), e2);
        assert_eq!(store.list_cache_get(&k1).as_deref(), Some(&b"<p1/>"[..]));
        assert_eq!(store.list_cache_get(&k2).as_deref(), Some(&b"<p2/>"[..]));

        // Put into b1 invalidates b1 only, leaving b2 cached.
        put_small(&store, "b1", "a".into(), b"hi".to_vec()).await.unwrap();
        assert!(store.list_cache_get(&k1).is_none());
        assert_eq!(store.list_cache_get(&k2).as_deref(), Some(&b"<p2/>"[..]));

        // Stale epoch insert is rejected.
        store.list_cache_put(k1.clone(), Bytes::from_static(b"<stale/>"), e1);
        assert!(store.list_cache_get(&k1).is_none());

        // Fresh epoch insert succeeds, then Delete invalidates it.
        let e1b = store.list_cache_epoch("b1");
        store.list_cache_put(k1.clone(), Bytes::from_static(b"<fresh/>"), e1b);
        assert_eq!(store.list_cache_get(&k1).as_deref(), Some(&b"<fresh/>"[..]));
        let target = DeleteTarget { key: "a".into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
        store.delete("b1", vec![target], None).await.unwrap();
        assert!(store.list_cache_get(&k1).is_none());

        // Bucket deletion clears all cached pages.
        store.delete_bucket("b1").await.unwrap();
        assert!(store.list_cache_get(&k2).is_none());

        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn read_segment_body_returns_none_after_compaction() {
        let (dir, store) = temp_store();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        let data = |i: u32, generation: u32| vec![(i + generation) as u8; 1000];
        for i in 0..200u32 {
            put_small(&store, "b", format!("k{i:03}"), data(i, 0)).await.unwrap();
        }
        for i in (0..200u32).filter(|i| i % 10 != 0) {
            put_small(&store, "b", format!("k{i:03}"), data(i, 1)).await.unwrap();
        }
        let first = store.primary().segments.ids().unwrap()[0];

        // Populate object cache and hold the pre-compaction segment location, as an in-flight GET
        // fast path would if compaction retires the segment between cache hit and body read.
        let (_, b0, _) = store.get("b", "k000", None, true).unwrap();
        assert_eq!(b0.unwrap().as_ref(), data(0, 0).as_slice());
        let cached = store.get_cached_head("b", "k000").unwrap().unwrap().0;
        let stale_loc = match cached.meta.data {
            Data::Segment(loc) => loc,
            _ => panic!("expected segment storage"),
        };
        assert_eq!(stale_loc.seg, first);
        assert_eq!(
            store.read_segment_body(stale_loc, "b", "k000", cached.meta.stored_len()).unwrap().unwrap().as_ref(),
            data(0, 0).as_slice()
        );

        let s = store.clone();
        tokio::task::spawn_blocking(move || s.compact()).await.unwrap().unwrap();
        assert!(!store.primary().segments.ids().unwrap().contains(&first), "first segment was not compacted");

        // Stale location returns Ok(None) rather than an error, and fallback Store::get succeeds.
        assert!(store.read_segment_body(stale_loc, "b", "k000", cached.meta.stored_len()).unwrap().is_none());
        let (meta, body, _) = store.get("b", "k000", None, true).unwrap();
        assert_eq!(body.unwrap().as_ref(), data(0, 0).as_slice());
        let new_loc = match meta.data {
            Data::Segment(loc) => loc,
            _ => panic!("expected segment storage"),
        };
        assert_ne!(new_loc.seg, first);
        assert_eq!(
            store.read_segment_body(new_loc, "b", "k000", meta.stored_len()).unwrap().unwrap().as_ref(),
            data(0, 0).as_slice()
        );

        fs::remove_dir_all(dir).unwrap();
    }
}
