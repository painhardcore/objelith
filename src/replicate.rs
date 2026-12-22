//! Bucket replication. A versioned bucket's replication configuration copies its new object
//! versions, and optionally its delete markers, to a bucket on another S3 server. Like event
//! records, replication jobs are queued in the metadata before the write is acknowledged and
//! sent in order until the remote takes them, or set aside if it refuses them for good:
//! replication is asynchronous and survives restarts and remote outages.
//!
//! Remote S3 servers, for replication and tiering, are configured at startup:
//! `OBJELITH_REMOTE_ENDPOINT_<ID>=https://host[:port]`, with `OBJELITH_REMOTE_ACCESS_KEY_<ID>`
//! and `OBJELITH_REMOTE_SECRET_KEY_<ID>`. A rule's destination names a remote's bucket:
//! `arn:objelith:s3::<ID>:<bucket>`. `OBJELITH_TIER_<CLASS>=arn:objelith:s3::<ID>:<bucket>`
//! makes a bucket a storage class that lifecycle rules can transition versions to.

use std::{collections::BTreeMap, sync::Arc};

use hyper::{
    HeaderMap, Method, header,
    header::HeaderName,
};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};

use crate::{
    auth::Credentials,
    import::{self, Conn, Server},
    notify::{self, Event, Failure, Sink, Written},
    s3::{self, S3Error, State, XMLNS, tag, xml_tags, xml_unescape},
    sse::{self, DataKey},
    store::{ObjectMeta, PAST_1_0_2, VersionRef},
};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rule {
    pub id: String,
    pub enabled: bool,
    pub prefix: String,
    pub remote: String,
    pub bucket: String,
    pub delete_markers: bool,
    /// ExistingObjectReplication: once the rule is added, the latest version of each key it
    /// covers that was written before it is copied too ([`backfill`]).
    #[serde(default)]
    pub existing: bool,
}

/// Marks the writes replication makes, so that a server replicating back does not send them
/// on again; honored from callers allowed `s3:ReplicateObject`. Its value is `<time>;<ETag>` of
/// the original (see [`Written`]), or `true` from 1.0.2 and older.
pub const REPLICA: &str = "x-objelith-replica";

fn replica_headers(w: &Written) -> HeaderMap {
    HeaderMap::from_iter([(HeaderName::from_static(REPLICA), format!("{};{}", w.at_ms, w.etag).parse().expect("a number and an ETag are a valid header value"))])
}

/// ISO 8601 dates, as listings have them, end before it.
const YEAR_10000_MS: i64 = 253_402_300_800_000;

pub fn written(h: &HeaderMap) -> Option<Written> {
    let (at, etag) = h.get(REPLICA)?.to_str().ok()?.split_once(';')?;
    let at = at.parse().ok().filter(|t| (0..YEAR_10000_MS).contains(t))?;
    Some(Written { at_ms: at, etag: etag.to_owned() })
}

/// Notes in the shared state that every node of the cluster runs a release after 1.0.2.
pub async fn note_upgrade(st: Arc<State>) {
    while !st.store.setting(PAST_1_0_2).is_ok_and(|s| s.is_some()) {
        if st.store.leads() {
            let mut upgraded = true;
            for node in st.store.disks.other_nodes() {
                upgraded &= node.status().await.is_ok_and(|s| s.past_1_0_2);
            }
            if upgraded && let Err(e) = st.store.put_settings(vec![(PAST_1_0_2.into(), "1".into())], Vec::new()).await {
                warn!("cannot note that every node is upgraded: {e}");
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub(crate) struct Job {
    bucket: String,
    key: String,
    /// Copy this version, or, with none, delete the key, which leaves a delete marker there.
    version: Option<String>,
    dest: String,
    /// Left out if none, so that nodes of 1.0.2 and older can read the job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    marker: Option<String>,
}

enum Task<'a> {
    CopyVersion(&'a str),
    /// With the delete marker to repeat, unless the job was queued by 1.0.2 or older.
    DeleteKey { marker: Option<&'a str> },
    DropTieredCopy,
}

impl Job {
    /// The fields' stored form is kept, so that queued jobs stay readable.
    fn task(&self) -> Task<'_> {
        match &self.version {
            Some(v) => Task::CopyVersion(v),
            None if self.bucket.is_empty() => Task::DropTieredCopy,
            None => Task::DeleteKey { marker: self.marker.as_deref() },
        }
    }
}

enum Marker {
    WrittenAt(i64),
    /// The key is back, so its deletion must not be repeated.
    Removed,
}

/// Configured remote servers, by id, and tiers: storage classes, each a remote's bucket.
#[derive(Clone, Default)]
pub struct Remotes {
    pub servers: Arc<BTreeMap<String, Arc<Server>>>,
    pub tiers: Arc<BTreeMap<String, (String, String)>>,
}

impl Remotes {
    pub fn from_vars(vars: &crate::settings::Vars) -> Result<Remotes, String> {
        let region = crate::settings::var("OBJELITH_REGION").unwrap_or_else(|| "us-east-1".into());
        let mut servers = BTreeMap::new();
        for (name, url) in vars {
            let Some(id) = name.strip_prefix("OBJELITH_REMOTE_ENDPOINT_") else { continue };
            let var = |n: String| vars.get(&n).cloned().ok_or_else(|| format!("{n} must be set for {name}"));
            let creds = Credentials { access_key: var(format!("OBJELITH_REMOTE_ACCESS_KEY_{id}"))?, secret_key: var(format!("OBJELITH_REMOTE_SECRET_KEY_{id}"))? };
            servers.insert(id.to_owned(), Arc::new(Server::new(url, creds, &region).map_err(|e| format!("{name}: {e}"))?));
        }
        let mut tiers = BTreeMap::new();
        for (name, arn) in vars {
            let Some(class) = name.strip_prefix("OBJELITH_TIER_") else { continue };
            let dest = arn.strip_prefix("arn:objelith:s3::").and_then(|d| d.split_once(':')).filter(|(id, b)| servers.contains_key(*id) && !b.is_empty());
            let Some((remote, bucket)) = dest else { return Err(format!("{name} must be arn:objelith:s3::<remote>:<bucket>, with OBJELITH_REMOTE_ENDPOINT_<remote> set")) };
            if class == "STANDARD" {
                return Err(format!("{name}: STANDARD is the local storage class"));
            }
            tiers.insert(class.to_owned(), (remote.to_owned(), bucket.to_owned()));
        }
        Ok(Remotes { servers: Arc::new(servers), tiers: Arc::new(tiers) })
    }
}

/// The event queue a remote's jobs wait in.
pub fn queue(remote: &str) -> String {
    format!("arn:objelith:s3::{remote}")
}

/// Parses a ReplicationConfiguration; every destination must name a configured remote.
pub fn parse(xml: &str, remotes: &Remotes) -> Result<Vec<Rule>, S3Error> {
    let mut rules = Vec::new();
    for r in xml_tags(xml, "Rule") {
        let field = |x: &str, name| xml_tags(x, name).first().map(|v| xml_unescape(v.trim())).transpose();
        if !xml_tags(r, "Tag").is_empty() {
            return Err(S3Error::invalid_argument("Replication rules can filter by prefix only"));
        }
        let enabled = match field(r, "Status")?.as_deref() {
            Some("Enabled") => true,
            Some("Disabled") => false,
            _ => return Err(S3Error::malformed_xml()),
        };
        let dest = xml_tags(r, "Destination").first().map(|d| field(d, "Bucket")).transpose()?.flatten().ok_or_else(S3Error::malformed_xml)?;
        let (remote, bucket) = dest
            .strip_prefix("arn:objelith:s3::")
            .and_then(|d| d.split_once(':'))
            .filter(|(id, _)| remotes.servers.contains_key(*id))
            .ok_or_else(|| S3Error::invalid_argument(&format!("The destination {dest} is not arn:objelith:s3::<remote>:<bucket> with a configured remote")))?;
        let status = |name| -> Result<bool, S3Error> { Ok(xml_tags(r, name).first().map(|d| field(d, "Status")).transpose()?.flatten().as_deref() == Some("Enabled")) };
        let (delete_markers, existing) = (status("DeleteMarkerReplication")?, status("ExistingObjectReplication")?);
        // The prefix is in Filter, or, in the older form, in the rule itself.
        let prefix = match xml_tags(r, "Filter").first() {
            Some(f) => field(f, "Prefix")?,
            None => field(r, "Prefix")?,
        };
        let id = field(r, "ID")?.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        rules.push(Rule { id, enabled, prefix: prefix.unwrap_or_default(), remote: remote.to_owned(), bucket: bucket.to_owned(), delete_markers, existing });
    }
    if rules.is_empty() {
        return Err(S3Error::malformed_xml());
    }
    Ok(rules)
}

pub fn render(rules: &[Rule]) -> String {
    let mut x = format!("<ReplicationConfiguration{XMLNS}>");
    for r in rules {
        x += "<Rule>";
        tag(&mut x, "ID", &r.id);
        tag(&mut x, "Status", if r.enabled { "Enabled" } else { "Disabled" });
        x += "<Filter>";
        tag(&mut x, "Prefix", &r.prefix);
        x += "</Filter><DeleteMarkerReplication>";
        tag(&mut x, "Status", if r.delete_markers { "Enabled" } else { "Disabled" });
        x += "</DeleteMarkerReplication>";
        if r.existing {
            x += "<ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>";
        }
        x += "<Destination>";
        tag(&mut x, "Bucket", &format!("arn:objelith:s3::{}:{}", r.remote, r.bucket));
        x += "</Destination></Rule>";
    }
    x + "</ReplicationConfiguration>"
}

/// The jobs `event` queues: new versions, and delete markers where a rule asks for them. The
/// first enabled rule whose prefix matches the key decides. Deleting a version is not replicated.
pub fn records(rules: &[Rule], bucket: &str, event: &Event, past_1_0_2: bool) -> Option<(String, Vec<u8>)> {
    let rule = rules.iter().find(|r| r.enabled && event.key.starts_with(&r.prefix))?;
    let marker = match event.name {
        "s3:ObjectRemoved:DeleteMarkerCreated" if rule.delete_markers => true,
        n if n.starts_with("s3:ObjectCreated:") => false,
        _ => return None,
    };
    if marker && !past_1_0_2 {
        // Nodes of 1.0.2 cannot read a job that names the marker.
        let job = Job { bucket: bucket.to_owned(), key: event.key.to_owned(), version: None, dest: rule.bucket.clone(), marker: None };
        return Some((queue(&rule.remote), crate::codec::encode(&job)));
    }
    Some(copy_job(&rule.remote, bucket, event.key, event.version_id?, marker, &rule.bucket))
}

/// Queues a copy of the latest version of each key in `bucket` written before the rules that
/// `rules` adds to `old` with ExistingObjectReplication on; a key goes where it would on a new
/// write: to the first enabled rule its prefix matches. Returns how many it queued.
pub async fn backfill(st: &State, bucket: &str, old: &[Rule], rules: &[Rule]) -> Result<u64, S3Error> {
    let added = |r: &Rule| r.enabled && r.existing && !old.contains(r);
    if !rules.iter().any(added) {
        return Ok(0);
    }
    let (mut queued, mut after) = (0, String::new());
    loop {
        let batch = st.store.latest_versions(bucket, &after, 1000)?;
        let Some(last) = batch.last() else { return Ok(queued) };
        after = last.key.clone();
        let jobs: Vec<_> = batch
            .into_iter()
            .filter(|v| !v.delete_marker)
            .filter_map(|v| {
                let rule = rules.iter().find(|r| r.enabled && v.key.starts_with(&r.prefix)).filter(|r| added(r))?;
                Some(copy_job(&rule.remote, bucket, &v.key, &v.version_id, false, &rule.bucket))
            })
            .collect();
        queued += jobs.len() as u64;
        st.store.queue_events(jobs).await?;
    }
}

/// A job that copies `version` of `bucket`/`key`, a delete marker or not, to `dest` on `remote`.
pub fn copy_job(remote: &str, bucket: &str, key: &str, version: &str, marker: bool, dest: &str) -> (String, Vec<u8>) {
    let id = Some(version.to_owned());
    let (version, marker) = if marker { (None, id) } else { (id, None) };
    let job = Job { bucket: bucket.to_owned(), key: key.to_owned(), version, dest: dest.to_owned(), marker };
    (queue(remote), crate::codec::encode(&job))
}

/// A job that deletes `key` from a remote's `bucket`: a tiered copy no version needs anymore.
pub fn delete_job(remote: &str, bucket: &str, key: &str) -> (String, Vec<u8>) {
    let job = Job { bucket: String::new(), key: key.to_owned(), version: None, dest: bucket.to_owned(), marker: None };
    (queue(remote), crate::codec::encode(&job))
}

/// The key a job of [`records`] or [`delete_job`] is about, as `bucket/key`: the source bucket's,
/// or for a tiered copy the remote's.
pub fn job_key(record: &[u8]) -> Option<String> {
    let job: Job = crate::codec::decode(record).ok()?;
    Some(format!("{}/{}", if job.bucket.is_empty() { &job.dest } else { &job.bucket }, job.key))
}

/// Whether `queue` holds replication and tiering jobs, not event records.
pub fn is_queue(queue: &str) -> bool {
    queue.starts_with("arn:objelith:s3::")
}

/// Starts a replication worker for each remote.
pub fn spawn(state: &Arc<State>, remotes: &Remotes) -> Vec<tokio::task::JoinHandle<()>> {
    remotes.servers.iter().map(|(id, server)| tokio::spawn(notify::deliver(state.store.clone(), queue(id), Replica { state: state.clone(), conn: Conn::new(server), remote: id.clone() }))).collect()
}

struct Replica {
    state: Arc<State>,
    conn: Conn,
    remote: String,
}

impl Sink for Replica {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        let job: Job = crate::codec::decode(&record).map_err(|e| Failure::Refused(format!("unreadable replication job: {e}")))?;
        let what = if job.version.is_some() { "copying to" } else { "deleting" };
        self.run(&job).await.map_err(|e| {
            // Such as NoSuchBucket, for a remote bucket deleted since.
            let refused = import::status_of(e.as_ref()).is_some_and(notify::refuses) || unreadable(e.as_ref());
            let e = format!("{what} {}/{}: {e}", job.dest, job.key);
            if refused { Failure::Refused(e) } else { Failure::Down(e) }
        })
    }
}

fn unreadable(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source()).any(|e| {
        e.downcast_ref::<S3Error>().is_some_and(S3Error::is_internal) || e.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::InvalidData)
    })
}

impl Replica {
    async fn run(&mut self, job: &Job) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        match self.copy(job).await {
            // A bucket the peer site does not have yet: create it, as `site` would soon.
            Err(e) if e.to_string().contains("NoSuchBucket") && job.bucket == job.dest && self.state.store.setting(crate::store::SITE).map_err(|e| e.message)?.as_deref() == Some(self.remote.as_str()) => {
                crate::site::create(&mut self.conn, &job.dest).await?;
                self.copy(job).await
            }
            done => done,
        }
    }

    /// With all its versions, so that a tier bucket with versioning does not keep its data behind a
    /// delete marker. Its key is unique.
    async fn drop_tiered_copy(&mut self, job: &Job) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let q = [("versions", String::new()), ("prefix", job.key.clone())];
        let res = self.conn.send(Method::GET, &job.dest, "", &q, HeaderMap::new(), import::empty()).await?;
        let listed = import::body_text(res).await?;
        let mut versions = Vec::new();
        for entry in xml_tags(&listed, "Version").into_iter().chain(xml_tags(&listed, "DeleteMarker")) {
            let field = |name| xml_tags(entry, name).first().map(|v| xml_unescape(v)).transpose().map_err(|e| e.message);
            if field("Key")?.as_deref() == Some(job.key.as_str())
                && let Some(id) = field("VersionId")?
            {
                versions.push(id);
            }
        }
        if versions.is_empty() {
            return self.delete_key(job, None).await;
        }
        for id in versions {
            let res = self.conn.send(Method::DELETE, &job.dest, &job.key, &[("versionId", id)], HeaderMap::new(), import::empty()).await?;
            import::body_text(res).await?;
        }
        Ok(())
    }

    async fn delete_key(&mut self, job: &Job, marker: Option<&str>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let headers = match marker.and_then(VersionRef::parse) {
            None => HeaderMap::from_iter([(HeaderName::from_static(REPLICA), header::HeaderValue::from_static("true"))]),
            Some(marker) => match self.marker(job, marker).await? {
                Marker::WrittenAt(at_ms) => replica_headers(&Written { at_ms, etag: String::new() }),
                Marker::Removed => return Ok(()),
            },
        };
        let res = self.conn.send(Method::DELETE, &job.dest, &job.key, &[], headers, import::empty()).await?;
        import::body_text(res).await?;
        Ok(())
    }

    async fn marker(&self, job: &Job, marker: VersionRef) -> Result<Marker, Box<dyn std::error::Error + Send + Sync>> {
        let (b, k, store) = (job.bucket.clone(), job.key.clone(), self.state.store.clone());
        let at = tokio::task::spawn_blocking(move || store.written_at(&b, &k, marker)).await?.map_err(|e| e.message)?;
        Ok(at.map_or(Marker::Removed, Marker::WrittenAt))
    }

    async fn copy(&mut self, job: &Job) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let v = match job.task() {
            Task::CopyVersion(v) => v,
            Task::DeleteKey { marker } => return self.delete_key(job, marker).await,
            Task::DropTieredCopy => return self.drop_tiered_copy(job).await,
        };
        let version = VersionRef::parse(v).ok_or("bad version id")?;
        let (b, k, store) = (job.bucket.clone(), job.key.clone(), self.state.store.clone());
        let (meta, small, _) = match tokio::task::spawn_blocking(move || store.get(&b, &k, Some(version), true)).await? {
            Ok(got) => got,
            // Deleted since: nothing left to copy.
            Err(e) if matches!(e.code, "NoSuchBucket" | "NoSuchKey" | "NoSuchVersion") => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        if meta.sse.as_ref().is_some_and(|s| s.mode == sse::Mode::Customer) {
            warn!("not replicating {}/{} version {v}: it is encrypted with a customer key", job.bucket, job.key);
            return Ok(());
        }
        let data_key = self.state.keys.open(meta.sse.as_ref(), None).await.map_err(|e| e.message)?;
        let mut headers = replica_headers(&Written { at_ms: meta.mtime, etag: meta.etag.clone() });
        for (k, v) in &meta.headers {
            headers.insert(HeaderName::from_bytes(k.as_bytes())?, crate::s3::stored_header_value(k, v)?);
        }
        if !meta.tags.is_empty() {
            let enc = |s: &str| utf8_percent_encode(s, NON_ALPHANUMERIC).to_string();
            headers.insert("x-amz-tagging", meta.tags.iter().map(|(k, v)| format!("{}={}", enc(k), enc(v))).collect::<Vec<_>>().join("&").parse()?);
        }
        // A multipart version is copied in the same parts, so its ETag is the same on the remote
        // and one over the remote's single-PUT limit (5 GiB on S3) goes through.
        if meta.etag.contains('-') {
            let complete = replica_headers(&Written { at_ms: meta.mtime, etag: meta.etag.clone() });
            return upload_parts(&self.state, &mut self.conn, (&job.dest, &job.key), &meta, &meta.part_lens(), UploadHeaders { create: headers, complete }, data_key).await;
        }
        headers.insert(header::CONTENT_LENGTH, meta.size.into());
        let body = s3::object_body(&self.state, &meta, small, 0, meta.size, data_key).await?;
        let res = self.conn.send(Method::PUT, &job.dest, &job.key, &[], headers, body).await?;
        import::body_text(res).await?;
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct UploadHeaders {
    create: HeaderMap,
    complete: HeaderMap,
}

pub(crate) async fn upload_parts(st: &State, conn: &mut Conn, to: (&str, &str), meta: &ObjectMeta, lens: &[u64], headers: UploadHeaders, key: Option<DataKey>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (bucket, name) = to;
    let res = conn.send(Method::POST, bucket, name, &[("uploads", String::new())], headers.create, import::empty()).await?;
    let created = import::body_text(res).await?;
    let id = xml_tags(&created, "UploadId").first().map(|v| xml_unescape(v)).transpose().map_err(|e| e.message)?.ok_or("CreateMultipartUpload returned no UploadId")?;
    let result = async {
        let (mut start, mut done) = (0, String::from("<CompleteMultipartUpload>"));
        for (len, n) in lens.iter().zip(1..) {
            let (body, sum) = import::summed(s3::object_body(st, meta, None, start, start + len, key.clone()).await?);
            start += len;
            let h = HeaderMap::from_iter([(header::CONTENT_LENGTH, (*len).into())]);
            let up = conn.send(Method::PUT, bucket, name, &[("partNumber", format!("{n}")), ("uploadId", id.clone())], h, body).await?;
            let etag = up.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).ok_or("UploadPart returned no ETag")?.to_owned();
            sum.check(up.headers())?;
            import::body_text(up).await?;
            done += &format!("<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        done += "</CompleteMultipartUpload>";
        let mut h = headers.complete;
        h.insert(header::CONTENT_LENGTH, done.len().into());
        let res = conn.send(Method::POST, bucket, name, &[("uploadId", id.clone())], h, import::full(done)).await?;
        // CompleteMultipartUpload can fail after a 200, in its body.
        let body = import::body_text(res).await?;
        if body.contains("<Error>") { Err(format!("CompleteMultipartUpload failed: {body}").into()) } else { Ok(()) }
    }
    .await;
    if result.is_err()
        && let Err(e) = conn.send(Method::DELETE, bucket, name, &[("uploadId", id.clone())], HeaderMap::new(), import::empty()).await
    {
        warn!("aborting upload {id} of {bucket}/{name}: {e}");
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_version_that_cannot_be_read_is_set_aside() {
        assert!(unreadable(&S3Error::internal("b/k: too few intact shards")));
        assert!(unreadable(&std::io::Error::from(std::io::ErrorKind::InvalidData)));
        assert!(!unreadable(&S3Error::new(hyper::StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "disks are offline")));
        assert!(!unreadable(&std::io::Error::from(std::io::ErrorKind::ConnectionReset)));
    }

    #[test]
    fn parses_renders_and_queues() {
        let server = Arc::new(Server::new("http://h:1", Credentials { access_key: "a".into(), secret_key: "s".into() }, "r").unwrap());
        let remotes = Remotes { servers: Arc::new(BTreeMap::from([("R1".to_owned(), server)])), tiers: Arc::default() };
        let xml = "<ReplicationConfiguration><Role>x</Role><Rule><ID>r</ID><Status>Enabled</Status><Filter><Prefix>img/</Prefix></Filter>\
                   <DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication>\
                   <Destination><Bucket>arn:objelith:s3::R1:dst</Bucket></Destination></Rule></ReplicationConfiguration>";
        let rules = parse(xml, &remotes).unwrap();
        assert_eq!(rules, vec![Rule { id: "r".into(), enabled: true, prefix: "img/".into(), remote: "R1".into(), bucket: "dst".into(), delete_markers: true, existing: false }]);
        let with_existing = parse(&xml.replace("</DeleteMarkerReplication>", "</DeleteMarkerReplication><ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>"), &remotes).unwrap();
        assert!(with_existing[0].existing);
        assert_eq!(parse(&render(&with_existing), &remotes).unwrap(), with_existing);
        assert_eq!(parse(&render(&rules), &remotes).unwrap(), rules);
        assert!(parse(&xml.replace("::R1:", "::R2:"), &remotes).is_err());

        let ev = |name, key| Event { name, key, created: None, version_id: Some("v1"), seq: 1 };
        let (q, rec) = records(&rules, "src", &ev("s3:ObjectCreated:Put", "img/a"), true).unwrap();
        assert_eq!(q, "arn:objelith:s3::R1");
        let job: Job = crate::codec::decode(&rec).unwrap();
        assert_eq!(job, Job { bucket: "src".into(), key: "img/a".into(), version: Some("v1".into()), dest: "dst".into(), marker: None });
        let (_, rec) = records(&rules, "src", &ev("s3:ObjectRemoved:DeleteMarkerCreated", "img/a"), true).unwrap();
        let job: Job = crate::codec::decode(&rec).unwrap();
        assert_eq!((job.version, job.marker.as_deref()), (None, Some("v1")));
        let (_, rec) = records(&rules, "src", &ev("s3:ObjectRemoved:DeleteMarkerCreated", "img/a"), false).unwrap();
        assert_eq!(rec, crate::codec::encode(&("src", "img/a", None::<String>, "dst")), "as 1.0.2 writes it");
        assert!(records(&rules, "src", &ev("s3:ObjectRemoved:Delete", "img/a"), true).is_none());
        assert!(records(&rules, "src", &ev("s3:ObjectCreated:Put", "doc/a"), true).is_none());
    }
}
