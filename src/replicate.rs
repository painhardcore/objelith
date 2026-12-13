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
    notify::{self, Event, Failure, Sink},
    s3::{self, S3Error, State, XMLNS, tag, xml_tags, xml_unescape},
    sse::{self, DataKey},
    store::{ObjectMeta, VersionRef},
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
/// on again; honored from callers allowed `s3:ReplicateObject`.
pub const REPLICA: &str = "x-objelith-replica";

fn replica_headers() -> HeaderMap {
    HeaderMap::from_iter([(HeaderName::from_static(REPLICA), "true".parse().expect("a valid header value"))])
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub(crate) struct Job {
    bucket: String,
    key: String,
    /// Copy this version, or, with none, delete the key, which leaves a delete marker there.
    version: Option<String>,
    dest: String,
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
pub fn records(rules: &[Rule], bucket: &str, event: &Event) -> Option<(String, Vec<u8>)> {
    let rule = rules.iter().find(|r| r.enabled && event.key.starts_with(&r.prefix))?;
    let version = match event.name {
        "s3:ObjectRemoved:DeleteMarkerCreated" if rule.delete_markers => None,
        n if n.starts_with("s3:ObjectCreated:") => Some(event.version_id?.to_owned()),
        _ => return None,
    };
    let job = Job { bucket: bucket.to_owned(), key: event.key.to_owned(), version, dest: rule.bucket.clone() };
    Some((queue(&rule.remote), crate::codec::encode(&job)))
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
        let Some((last, _)) = batch.last() else { return Ok(queued) };
        after = last.clone();
        let jobs: Vec<_> = batch
            .into_iter()
            .filter_map(|(key, version)| {
                let rule = rules.iter().find(|r| r.enabled && key.starts_with(&r.prefix)).filter(|r| added(r))?;
                let job = Job { bucket: bucket.to_owned(), key, version: Some(version), dest: rule.bucket.clone() };
                Some((queue(&rule.remote), crate::codec::encode(&job)))
            })
            .collect();
        queued += jobs.len() as u64;
        st.store.queue_events(jobs).await?;
    }
}

/// A job that copies `version` of `bucket`/`key` to the same bucket on `remote`.
pub fn copy_job(remote: &str, bucket: &str, key: &str, version: &str) -> (String, Vec<u8>) {
    let job = Job { bucket: bucket.to_owned(), key: key.to_owned(), version: Some(version.to_owned()), dest: bucket.to_owned() };
    (queue(remote), crate::codec::encode(&job))
}

/// A job that deletes `key` from a remote's `bucket`: a tiered copy no version needs anymore.
pub fn delete_job(remote: &str, bucket: &str, key: &str) -> (String, Vec<u8>) {
    let job = Job { bucket: String::new(), key: key.to_owned(), version: None, dest: bucket.to_owned() };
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
            let refused = import::status_of(e.as_ref()).is_some_and(notify::refuses);
            let e = format!("{what} {}/{}: {e}", job.dest, job.key);
            if refused { Failure::Refused(e) } else { Failure::Down(e) }
        })
    }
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

    async fn copy(&mut self, job: &Job) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(v) = &job.version else {
            // A tiered copy, with no source bucket, goes with all its versions, so a tier bucket
            // with versioning does not keep its data behind a delete marker. Its key is unique.
            let mut versions = Vec::new();
            if job.bucket.is_empty() {
                let q = [("versions", String::new()), ("prefix", job.key.clone())];
                let res = self.conn.send(Method::GET, &job.dest, "", &q, HeaderMap::new(), import::empty()).await?;
                let listed = import::body_text(res).await?;
                for entry in xml_tags(&listed, "Version").into_iter().chain(xml_tags(&listed, "DeleteMarker")) {
                    let field = |name| xml_tags(entry, name).first().map(|v| xml_unescape(v)).transpose().map_err(|e| e.message);
                    if field("Key")?.as_deref() == Some(job.key.as_str())
                        && let Some(id) = field("VersionId")?
                    {
                        versions.push(id);
                    }
                }
            }
            if versions.is_empty() {
                let res = self.conn.send(Method::DELETE, &job.dest, &job.key, &[], replica_headers(), import::empty()).await?;
                import::body_text(res).await?;
            }
            for id in versions {
                let res = self.conn.send(Method::DELETE, &job.dest, &job.key, &[("versionId", id)], HeaderMap::new(), import::empty()).await?;
                import::body_text(res).await?;
            }
            return Ok(());
        };
        let version = VersionRef::parse(v).ok_or("bad version id")?;
        let (b, k, store) = (job.bucket.clone(), job.key.clone(), self.state.store.clone());
        let (meta, small, _) = match tokio::task::spawn_blocking(move || store.get(&b, &k, Some(version), true)).await? {
            Ok(got) => got,
            // Deleted since: nothing left to copy.
            Err(e) if matches!(e.code, "NoSuchBucket" | "NoSuchKey" | "NoSuchVersion") => return Ok(()),
            Err(e) => return Err(e.message.into()),
        };
        if meta.sse.as_ref().is_some_and(|s| s.mode == sse::Mode::Customer) {
            warn!("not replicating {}/{} version {v}: it is encrypted with a customer key", job.bucket, job.key);
            return Ok(());
        }
        let data_key = self.state.keys.open(meta.sse.as_ref(), None).await.map_err(|e| e.message)?;
        let mut headers = replica_headers();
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
            return self.copy_parts(job, &meta, headers, data_key).await;
        }
        headers.insert(header::CONTENT_LENGTH, meta.size.into());
        let body = s3::object_body(&self.state, &meta, small, 0, meta.size, data_key).await.map_err(|e| e.message)?;
        let res = self.conn.send(Method::PUT, &job.dest, &job.key, &[], headers, body).await?;
        import::body_text(res).await?;
        Ok(())
    }

    async fn copy_parts(&mut self, job: &Job, meta: &ObjectMeta, headers: HeaderMap, key: Option<DataKey>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let res = self.conn.send(Method::POST, &job.dest, &job.key, &[("uploads", String::new())], headers, import::empty()).await?;
        let created = import::body_text(res).await?;
        let id = xml_tags(&created, "UploadId").first().map(|v| xml_unescape(v)).transpose().map_err(|e| e.message)?.ok_or("CreateMultipartUpload returned no UploadId")?;
        let result = self.upload_parts(job, meta, &id, key).await;
        if result.is_err()
            && let Err(e) = self.conn.send(Method::DELETE, &job.dest, &job.key, &[("uploadId", id.clone())], HeaderMap::new(), import::empty()).await
        {
            warn!("aborting upload {id} of {}/{}: {e}", job.dest, job.key);
        }
        result
    }

    async fn upload_parts(&mut self, job: &Job, meta: &ObjectMeta, id: &str, key: Option<DataKey>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (mut start, mut done) = (0, String::from("<CompleteMultipartUpload>"));
        for (i, len) in meta.part_lens().into_iter().enumerate() {
            let body = s3::object_body(&self.state, meta, None, start, start + len, key.clone()).await.map_err(|e| e.message)?;
            start += len;
            let mut h = HeaderMap::new();
            h.insert(header::CONTENT_LENGTH, len.into());
            let n = i + 1;
            let up = self.conn.send(Method::PUT, &job.dest, &job.key, &[("partNumber", n.to_string()), ("uploadId", id.to_owned())], h, body).await?;
            let etag = up.headers().get(header::ETAG).and_then(|v| v.to_str().ok()).ok_or("UploadPart returned no ETag")?.to_owned();
            import::body_text(up).await?;
            done += &format!("<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        done += "</CompleteMultipartUpload>";
        let mut h = replica_headers();
        h.insert(header::CONTENT_LENGTH, done.len().into());
        let res = self.conn.send(Method::POST, &job.dest, &job.key, &[("uploadId", id.to_owned())], h, import::full(done)).await?;
        // CompleteMultipartUpload can fail after a 200, in its body.
        let body = import::body_text(res).await?;
        if body.contains("<Error>") {
            return Err(format!("CompleteMultipartUpload failed: {body}").into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let (q, rec) = records(&rules, "src", &ev("s3:ObjectCreated:Put", "img/a")).unwrap();
        assert_eq!(q, "arn:objelith:s3::R1");
        let job: Job = crate::codec::decode(&rec).unwrap();
        assert_eq!(job, Job { bucket: "src".into(), key: "img/a".into(), version: Some("v1".into()), dest: "dst".into() });
        let (_, rec) = records(&rules, "src", &ev("s3:ObjectRemoved:DeleteMarkerCreated", "img/a")).unwrap();
        assert_eq!(crate::codec::decode::<Job>(&rec).unwrap().version, None);
        assert!(records(&rules, "src", &ev("s3:ObjectRemoved:Delete", "img/a")).is_none());
        assert!(records(&rules, "src", &ev("s3:ObjectCreated:Put", "doc/a")).is_none());
    }
}
