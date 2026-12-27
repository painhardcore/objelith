//! Batch jobs: expire, or re-wrap the data keys of, every version of a bucket that a filter
//! picks. A job's record, in its own table, holds its progress and where it got to; the leader
//! works through the bucket a page at a time and records both after each page, so a job goes on
//! where it stopped after a restart or a change of leader. Pausing, resuming and cancelling only
//! change the record's state, which the worker checks after each page.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::StatusCode;
use serde::{Deserialize, Serialize};

use crate::s3::{S3Error, State, parse_iso8601_ms, unix_ms};
use crate::sse;
use crate::store::{DeleteTarget, Expect, ObjectMeta, Tags, VersionChange, VersionEntry, VersionRef};

const PAGE: usize = 1000;
const REWRAPS_IN_FLIGHT: usize = 16;
const DAY_MS: i64 = 86_400_000;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Deletes current versions as a DELETE does, adding a delete marker if versioned; deletes
    /// noncurrent versions and delete markers for good.
    Expire,
    /// Wraps the data keys of SSE-S3 and SSE-KMS versions with another key; the data stays.
    Rotate,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum Versions {
    #[default]
    Current,
    Noncurrent,
    All,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    #[default]
    Running,
    Paused,
    Done,
    Failed,
    Cancelled,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Filter {
    pub prefix: String,
    pub versions: Versions,
    /// Last modified before and from, in Unix milliseconds.
    pub before: Option<i64>,
    pub after: Option<i64>,
    /// Every one of these tags.
    pub tags: Tags,
    pub min_size: Option<u64>,
    pub max_size: Option<u64>,
    /// Takes delete markers too, by prefix, age and `versions` only (expiry).
    pub delete_markers: bool,
}

impl Filter {
    fn matches(&self, meta: &ObjectMeta, latest: bool) -> bool {
        let which = match self.versions {
            Versions::Current => latest,
            Versions::Noncurrent => !latest,
            Versions::All => true,
        };
        let age = self.before.is_none_or(|t| meta.mtime < t) && self.after.is_none_or(|t| meta.mtime >= t);
        if meta.delete_marker {
            return self.delete_markers && which && age;
        }
        which
            && age
            && self.min_size.is_none_or(|s| meta.size >= s)
            && self.max_size.is_none_or(|s| meta.size <= s)
            && self.tags.iter().all(|t| meta.tags.contains(t))
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Progress {
    pub scanned: u64,
    pub matched: u64,
    pub bytes: u64,
    pub done: u64,
    /// Matched but left as they are: unencrypted or SSE-C versions for a rotation, and versions
    /// that changed since the scan.
    pub skipped: u64,
    pub failed: u64,
    pub last_error: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Job {
    pub id: String,
    pub action: Action,
    pub bucket: String,
    pub filter: Filter,
    /// What a rotation wraps data keys with: "sse-s3" or "kms:<key id>".
    pub to: Option<String>,
    pub dry_run: bool,
    pub state: JobState,
    pub error: Option<String>,
    pub created: i64,
    pub finished: Option<i64>,
    pub progress: Progress,
    /// The last version it went through.
    pub marker: Option<(String, Option<VersionRef>)>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Change {
    Create(Box<Job>),
    /// Recorded only while the job runs; `end` finishes it, as done or failed with an error.
    Progress { progress: Progress, marker: Option<(String, Option<VersionRef>)>, end: Option<(JobState, Option<String>)>, at: i64 },
    /// Pausing, resuming (a paused or failed job) or cancelling.
    State { to: JobState, at: i64 },
    Delete,
}

fn conflict(m: String) -> S3Error {
    S3Error::new(StatusCode::CONFLICT, "Conflict", m)
}

pub fn apply(current: Option<Job>, id: &str, change: Change) -> Result<Option<Job>, S3Error> {
    let missing = || S3Error::new(StatusCode::NOT_FOUND, "NoSuchJob", format!("There is no batch job {id}"));
    match change {
        Change::Create(job) => match current {
            Some(_) => Err(conflict(format!("Batch job {id} exists"))),
            None => Ok(Some(*job)),
        },
        Change::Progress { progress, marker, end, at } => {
            let mut job = current.ok_or_else(missing)?;
            if job.state == JobState::Running {
                job.progress = progress;
                job.marker = marker;
                if let Some((state, error)) = end {
                    (job.state, job.error, job.finished) = (state, error, Some(at));
                }
            }
            Ok(Some(job))
        }
        Change::State { to, at } => {
            let mut job = current.ok_or_else(missing)?;
            let allowed = match to {
                JobState::Paused => job.state == JobState::Running,
                JobState::Running => matches!(job.state, JobState::Paused | JobState::Failed),
                JobState::Cancelled => matches!(job.state, JobState::Running | JobState::Paused),
                JobState::Done | JobState::Failed => false,
            };
            if !allowed {
                return Err(conflict(format!("Batch job {id} is {}", format!("{:?}", job.state).to_lowercase())));
            }
            job.state = to;
            job.finished = (to == JobState::Cancelled).then_some(at);
            if to == JobState::Running {
                job.error = None;
            }
            Ok(Some(job))
        }
        Change::Delete => match current {
            None => Err(missing()),
            Some(j) if j.state == JobState::Running => Err(conflict(format!("Batch job {id} is running: cancel it first"))),
            Some(_) => Ok(None),
        },
    }
}

/// A new job, as the admin API takes it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct New {
    action: Action,
    bucket: String,
    #[serde(default)]
    prefix: String,
    versions: Option<Versions>,
    older_than_days: Option<u32>,
    newer_than_days: Option<u32>,
    /// Dates or times, ISO 8601.
    before: Option<String>,
    after: Option<String>,
    #[serde(default)]
    tags: BTreeMap<String, String>,
    min_size: Option<u64>,
    max_size: Option<u64>,
    #[serde(default)]
    delete_markers: bool,
    to: Option<String>,
    #[serde(default)]
    dry_run: bool,
}

fn bad(m: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", m)
}

fn date(s: Option<&str>, name: &str) -> Result<Option<i64>, S3Error> {
    s.map(|s| {
        let s = s.trim();
        parse_iso8601_ms(s).or_else(|| parse_iso8601_ms(&format!("{s}T00:00:00Z"))).ok_or_else(|| bad(&format!("{name} must be a date or time, as 2026-01-31 or 2026-01-31T12:00:00Z")))
    })
    .transpose()
}

pub fn target(to: &str) -> Option<sse::Request> {
    match to {
        "sse-s3" => Some(sse::Request::S3),
        _ => to.strip_prefix("kms:").filter(|id| !id.is_empty()).map(|id| sse::Request::Kms(id.to_owned())),
    }
}

impl New {
    pub async fn job(self, st: &State, now: i64) -> Result<Job, S3Error> {
        st.store.bucket(&self.bucket)?;
        let cutoff = |days: Option<u32>| days.map(|d| now - i64::from(d) * DAY_MS);
        let before = [cutoff(self.older_than_days), date(self.before.as_deref(), "before")?].into_iter().flatten().min();
        let after = [cutoff(self.newer_than_days), date(self.after.as_deref(), "after")?].into_iter().flatten().max();
        if let (Some(min), Some(max)) = (self.min_size, self.max_size)
            && min > max
        {
            return Err(bad("min_size is above max_size"));
        }
        match (self.action, &self.to) {
            (Action::Rotate, Some(to)) => st.keys.create(&target(to).ok_or_else(|| bad("to is sse-s3 or kms:<key id>"))?).await.map(drop)?,
            (Action::Rotate, None) => return Err(bad("A rotation needs to: sse-s3 or kms:<key id>")),
            (Action::Expire, Some(_)) => return Err(bad("to is for rotations")),
            (Action::Expire, None) => {}
        }
        if self.delete_markers && self.action == Action::Rotate {
            return Err(bad("Delete markers have no data to rotate"));
        }
        let versions = self.versions.unwrap_or(if self.action == Action::Rotate { Versions::All } else { Versions::Current });
        let filter = Filter { prefix: self.prefix, versions, before, after, tags: self.tags.into_iter().collect(), min_size: self.min_size, max_size: self.max_size, delete_markers: self.delete_markers };
        let id = format!("{}-{}", if self.action == Action::Expire { "expire" } else { "rotate" }, &uuid::Uuid::new_v4().simple().to_string()[..8]);
        Ok(Job { id, action: self.action, bucket: self.bucket, filter, to: self.to, dry_run: self.dry_run, state: JobState::Running, error: None, created: now, finished: None, progress: Progress::default(), marker: None })
    }
}

static WORKING: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Works on every running job, while this node leads.
pub async fn run(st: Arc<State>) {
    loop {
        tokio::time::sleep(Duration::from_secs(2)).await;
        if !st.store.leads() {
            continue;
        }
        let jobs = match st.store.jobs() {
            Ok(j) => j,
            Err(e) => {
                warn!("batch jobs: {}", e.message);
                continue;
            }
        };
        for job in jobs.into_iter().filter(|j| j.state == JobState::Running) {
            if !WORKING.lock().expect("batch lock poisoned").insert(job.id.clone()) {
                continue;
            }
            let st = st.clone();
            tokio::spawn(async move {
                let id = job.id.clone();
                match work(&st, job).await {
                    Ok(()) => {}
                    Err(e) if e.is_retryable() => warn!("batch job {id} goes on later: {e}"),
                    Err(e) => {
                        warn!("batch job {id}: {e}");
                        if let Err(e) = fail(&st, &id, e.message).await {
                            warn!("batch job {id}: cannot record that it failed: {e}");
                        }
                    }
                }
                WORKING.lock().expect("batch lock poisoned").remove(&id);
            });
        }
    }
}

async fn fail(st: &State, id: &str, error: String) -> Result<(), S3Error> {
    let Some(job) = st.store.job(id)? else { return Ok(()) };
    st.store.change_job(id, Change::Progress { progress: job.progress, marker: job.marker, end: Some((JobState::Failed, Some(error))), at: unix_ms() }).await
}

async fn work(st: &Arc<State>, mut job: Job) -> Result<(), S3Error> {
    let resumed = job.marker.as_ref().map(|m| format!(" from {m:?}")).unwrap_or_default();
    info!("batch job {}: {:?} of {}{resumed}", job.id, job.action, job.bucket);
    let to = job.to.as_deref().and_then(target);
    let origin = crate::notify::Origin { request_id: String::new(), ip: None, principal: "service:batch".into(), source: crate::notify::Source::Client };
    loop {
        if !st.store.leads() {
            return Ok(());
        }
        let (store, bucket, prefix) = (st.store.clone(), job.bucket.clone(), job.filter.prefix.clone());
        let (key_marker, version_marker) = job.marker.clone().unwrap_or_default();
        let page = tokio::task::spawn_blocking(move || store.list_versions(&bucket, &prefix, None, &key_marker, version_marker, PAGE)).await.map_err(|e| S3Error::internal(e.to_string()))??;
        let p = &mut job.progress;
        let mut deletes = Vec::new();
        let mut rotations = Vec::new();
        for e in &page.entries {
            let VersionEntry::Version { key, meta, latest } = e else { continue };
            p.scanned += 1;
            if !job.filter.matches(meta, *latest) {
                continue;
            }
            p.matched += 1;
            p.bytes += meta.size;
            let version = VersionRef::parse(&meta.version_id());
            match job.action {
                Action::Rotate if job.dry_run || !matches!(meta.sse.as_ref().map(|s| &s.mode), Some(sse::Mode::S3 | sse::Mode::Kms(_))) => {
                    if meta.sse.as_ref().is_some_and(|s| s.mode != sse::Mode::Customer) {
                        p.done += 1;
                    } else {
                        p.skipped += 1;
                    }
                }
                Action::Rotate => rotations.push((key.clone(), version, meta.seq, meta.sse.clone().expect("matched above"))),
                Action::Expire if job.dry_run => p.done += 1,
                Action::Expire => {
                    let current = *latest && !meta.delete_marker && job.filter.versions == Versions::Current;
                    let expect = if current { Expect { if_match: Some(meta.etag.clone()), ..Expect::default() } } else { Expect::default() };
                    deletes.push(DeleteTarget { key: key.clone(), version: (!current).then_some(version).flatten(), proposed_seq: st.store.next_seq(), expect, bypass_governance: false });
                }
            }
        }
        let news = if rotations.is_empty() {
            Vec::new()
        } else {
            st.keys.rewrap_many(&rotations.iter().map(|r| r.3.clone()).collect::<Vec<_>>(), to.as_ref().expect("checked when the job was made")).await
        };
        let mut rotating = tokio::task::JoinSet::new();
        for ((key, version, seq, from), new) in rotations.into_iter().zip(news) {
            if rotating.len() >= REWRAPS_IN_FLIGHT {
                let r = rotating.join_next().await.expect("rotations are running");
                tally(&mut job.progress, r.map_err(|e| S3Error::internal(e.to_string()))?);
            }
            let (st, bucket) = (st.clone(), job.bucket.clone());
            rotating.spawn(async move { st.store.update_version(&bucket, &key, version, VersionChange::Rewrap { seq, from, to: new? }).await.map(drop) });
        }
        while let Some(r) = rotating.join_next().await {
            tally(&mut job.progress, r.map_err(|e| S3Error::internal(e.to_string()))?);
        }
        if !deletes.is_empty() {
            let meta = st.store.bucket(&job.bucket)?;
            for r in st.store.delete(&job.bucket, deletes, crate::s3::notice(&meta, &origin, None)).await? {
                tally(&mut job.progress, r.map(drop));
            }
        }
        job.marker = match page.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) => Some((key.clone(), VersionRef::parse(&meta.version_id()))),
            Some(VersionEntry::Prefix(_)) | None => job.marker,
        };
        let end = (!page.truncated).then_some((JobState::Done, None));
        st.store.change_job(&job.id, Change::Progress { progress: job.progress.clone(), marker: job.marker.clone(), end: end.clone(), at: unix_ms() }).await?;
        if end.is_some() {
            let p = &job.progress;
            info!("batch job {}: done; {} of {} versions matched, {} done, {} skipped, {} failed", job.id, p.matched, p.scanned, p.done, p.skipped, p.failed);
            return Ok(());
        }
        if st.store.job(&job.id)?.is_none_or(|j| j.state != JobState::Running) {
            return Ok(());
        }
    }
}

fn tally(p: &mut Progress, r: Result<(), S3Error>) {
    match r {
        Ok(()) => p.done += 1,
        Err(e) if e.code == "PreconditionFailed" || e.code == "NoSuchVersion" || e.code == "NoSuchKey" => p.skipped += 1,
        Err(e) => {
            p.failed += 1;
            p.last_error = Some(e.message);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(state: JobState) -> Job {
        Job { id: "j".into(), action: Action::Expire, bucket: "b".into(), filter: Filter::default(), to: None, dry_run: false, state, error: None, created: 0, finished: None, progress: Progress::default(), marker: None }
    }

    #[test]
    fn states_change_only_as_allowed() {
        let progress = |end| Change::Progress { progress: Progress { done: 5, ..Progress::default() }, marker: None, end, at: 9 };
        let paused = apply(Some(job(JobState::Running)), "j", Change::State { to: JobState::Paused, at: 1 }).unwrap().unwrap();
        assert_eq!(apply(Some(paused.clone()), "j", progress(None)).unwrap().unwrap().progress.done, 0, "a paused job's worker records nothing");
        assert_eq!(apply(Some(paused.clone()), "j", Change::State { to: JobState::Paused, at: 1 }).unwrap_err().code, "Conflict");
        let done = apply(Some(job(JobState::Running)), "j", progress(Some((JobState::Done, None)))).unwrap().unwrap();
        assert_eq!((done.state, done.finished, done.progress.done), (JobState::Done, Some(9), 5));
        assert_eq!(apply(Some(done), "j", Change::State { to: JobState::Running, at: 1 }).unwrap_err().code, "Conflict");
        let failed = job(JobState::Failed);
        assert_eq!(apply(Some(failed), "j", Change::State { to: JobState::Running, at: 1 }).unwrap().unwrap().state, JobState::Running, "a failed job resumes");
        assert_eq!(apply(Some(job(JobState::Running)), "j", Change::Delete).unwrap_err().code, "Conflict");
        assert_eq!(apply(Some(paused), "j", Change::Delete).unwrap(), None);
        assert_eq!(apply(Some(job(JobState::Done)), "j", Change::Create(Box::new(job(JobState::Running)))).unwrap_err().code, "Conflict");
    }

    #[test]
    fn filters_pick_versions() {
        let meta = |size, mtime, marker| ObjectMeta { size, mtime, delete_marker: marker, tags: vec![("t".into(), "1".into())], ..ObjectMeta::new(1, Vec::new()) };
        let f = Filter { before: Some(100), min_size: Some(10), tags: vec![("t".into(), "1".into())], ..Filter::default() };
        assert!(f.matches(&meta(10, 99, false), true));
        assert!(!f.matches(&meta(10, 99, false), false), "noncurrent");
        assert!(!f.matches(&meta(10, 100, false), true), "too new");
        assert!(!f.matches(&meta(9, 99, false), true), "too small");
        assert!(!f.matches(&meta(10, 99, true), true), "delete markers only when asked");
        assert!(Filter { delete_markers: true, ..f.clone() }.matches(&meta(0, 99, true), true));
        assert!(!Filter { tags: vec![("t".into(), "2".into())], ..f.clone() }.matches(&meta(10, 99, false), true));
        assert!(Filter { versions: Versions::All, ..f }.matches(&meta(10, 99, false), false));
    }
}
