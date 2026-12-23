//! Bucket lifecycle rules: expiring current versions, noncurrent versions and delete markers,
//! transitioning versions to remote tiers, and aborting stale multipart uploads. A background
//! task on the leader applies them through the store's ordinary logged deletes, so object lock
//! and conditional logic apply unchanged. It runs every tenth of a lifecycle day (at most hourly),
//! as soon as a bucket's rules change, and when the next current version falls due, so expired
//! objects go within about a second.

use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
    time::Duration,
};

use hyper::StatusCode;
use serde::{Deserialize, Serialize};

use crate::{
    s3::{S3Error, State, iso8601, parse_iso8601_ms, tag, unix_ms, xml_tags, xml_unescape},
    store::{Expiry, ObjectMeta, Store, Tags, VersionEntry, VersionRef},
    tier,
};

const DAY_MS: i64 = 86_400_000;

/// Wakes the lifecycle task once changed rules are committed.
pub static RULES_CHANGED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// How long a lifecycle "day" lasts. OBJELITH_LIFECYCLE_DAY_SECS shortens it for testing, like
/// RGW's rgw_lc_debug_interval.
static DAY: LazyLock<i64> = LazyLock::new(|| std::env::var("OBJELITH_LIFECYCLE_DAY_SECS").ok().and_then(|s| s.parse::<i64>().ok()).map_or(DAY_MS, |s| s * 1000));

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Filter {
    pub prefix: String,
    pub tags: Tags,
    pub size_gt: Option<u64>,
    pub size_lt: Option<u64>,
}

impl Filter {
    fn only_prefix(&self) -> bool {
        self.tags.is_empty() && self.size_gt.is_none() && self.size_lt.is_none()
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rule {
    pub id: String,
    pub enabled: bool,
    pub filter: Filter,
    /// The prefix came as a rule-level <Prefix>, not inside <Filter>; GET returns it the same way.
    pub legacy_prefix: bool,
    pub expire_days: Option<u32>,
    /// Unix milliseconds.
    pub expire_date: Option<i64>,
    /// Remove delete markers that have no older versions left.
    pub expired_delete_marker: bool,
    pub noncurrent_days: Option<u32>,
    /// Noncurrent versions to keep however old they are.
    pub newer_noncurrent: Option<u32>,
    pub abort_upload_days: Option<u32>,
    pub transition: Option<Transition>,
    /// `days` counts from when the version became noncurrent.
    pub noncurrent_transition: Option<Transition>,
    /// When the current version expires, every version of its key goes, and no delete marker
    /// is left: MinIO's `ExpiredObjectAllVersions`.
    #[serde(default)]
    pub expire_all_versions: bool,
    /// Once a key's newest version is a delete marker this many days old, every version of the
    /// key goes: MinIO's `DelMarkerExpiration`.
    #[serde(default)]
    pub delete_marker_days: Option<u32>,
}

/// Moves versions to the tier `class`, `days` after they were written or on `date`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Transition {
    pub days: Option<u32>,
    /// Unix milliseconds.
    pub date: Option<i64>,
    pub class: String,
}

impl Transition {
    fn due(&self, since: i64, now: i64, day: i64) -> bool {
        self.days.map(|d| after_days(since, d, day)).or(self.date).is_some_and(|t| t <= now)
    }
}

impl Rule {
    fn matches(&self, key: &str, meta: &ObjectMeta) -> bool {
        let f = &self.filter;
        self.enabled
            && key.starts_with(&f.prefix)
            && f.tags.iter().all(|t| meta.tags.contains(t))
            && f.size_gt.is_none_or(|n| meta.size > n)
            && f.size_lt.is_none_or(|n| meta.size < n)
    }

    fn expiry(&self, meta: &ObjectMeta, day: i64) -> Option<i64> {
        match (self.expire_days, self.expire_date) {
            (Some(d), _) => Some(after_days(meta.mtime, d, day)),
            (None, date) => date,
        }
    }
}

/// `days` after `t`. Real days end at the next midnight UTC, as on S3.
fn after_days(t: i64, days: u32, day: i64) -> i64 {
    let t = t + i64::from(days) * day;
    if day == DAY_MS { t.div_euclid(DAY_MS) * DAY_MS + if t.rem_euclid(DAY_MS) == 0 { 0 } else { DAY_MS } } else { t }
}

pub fn expiration_header(rules: &[Rule], key: &str, meta: &ObjectMeta) -> Option<String> {
    let (at, id) = rules.iter().filter(|r| r.matches(key, meta)).filter_map(|r| Some((r.expiry(meta, DAY_MS)?, &r.id))).min()?;
    Some(format!("expiry-date=\"{}\", rule-id=\"{id}\"", crate::s3::http_date(at)))
}

fn invalid(m: &str) -> S3Error {
    S3Error::invalid_argument(m)
}

fn number<T: std::str::FromStr>(s: &str) -> Result<T, S3Error> {
    s.trim().parse().map_err(|_| invalid("Invalid number in lifecycle configuration"))
}

fn first<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    xml_tags(xml, name).first().copied()
}

fn only_plain_tags_below_root(xml: &str) -> bool {
    xml.split('<').skip(1).all(|t| {
        let tag = t[..t.find('>').unwrap_or(t.len())].trim_end_matches('/').trim_end();
        tag.starts_with(['/', '?', '!']) || tag.starts_with("LifecycleConfiguration ") || tag.bytes().all(|b| b.is_ascii_alphanumeric())
    })
}

/// Parses a LifecycleConfiguration. Rules without an ID get `new_id()`; transitions must name
/// one of `tiers`.
pub fn parse(xml: &str, mut new_id: impl FnMut() -> String, tiers: &BTreeMap<String, (String, String)>) -> Result<Vec<Rule>, S3Error> {
    if !only_plain_tags_below_root(xml) {
        return Err(S3Error::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "Only the root element of a lifecycle configuration may have attributes or a namespace prefix"));
    }
    let mut rules: Vec<Rule> = Vec::new();
    for r in xml_tags(xml, "Rule") {
        let id = first(r, "ID").map(xml_unescape).transpose()?.unwrap_or_else(&mut new_id);
        if id.len() > 255 {
            return Err(invalid("Rule ID must be at most 255 characters"));
        }
        if rules.iter().any(|o| o.id == id) {
            return Err(invalid("Rule ID must be unique"));
        }
        let enabled = match first(r, "Status").map(str::trim) {
            Some("Enabled") => true,
            Some("Disabled") => false,
            _ => return Err(S3Error::malformed_xml()),
        };
        let (filter, legacy_prefix) = match first(r, "Filter") {
            Some(f) => {
                let mut tags = Vec::new();
                for t in xml_tags(f, "Tag") {
                    tags.push((xml_unescape(first(t, "Key").ok_or_else(S3Error::malformed_xml)?)?, xml_unescape(first(t, "Value").unwrap_or(""))?));
                }
                let filter = Filter {
                    prefix: first(f, "Prefix").map(xml_unescape).transpose()?.unwrap_or_default(),
                    tags,
                    size_gt: first(f, "ObjectSizeGreaterThan").map(number).transpose()?,
                    size_lt: first(f, "ObjectSizeLessThan").map(number).transpose()?,
                };
                (filter, false)
            }
            None => (Filter { prefix: first(r, "Prefix").map(xml_unescape).transpose()?.unwrap_or_default(), ..Filter::default() }, true),
        };
        // S3 only takes dates at midnight UTC.
        let date = |s: &str| parse_iso8601_ms(s).filter(|t| t % DAY_MS == 0).ok_or_else(|| invalid("Invalid date in lifecycle configuration"));
        let days = |s: &str| number::<u32>(s).and_then(|d| if d == 0 { Err(invalid("Days must be a positive integer")) } else { Ok(d) });
        let transition = |name, days_tag| -> Result<Option<Transition>, S3Error> {
            let all = xml_tags(r, name);
            let Some(t) = all.first() else { return Ok(None) };
            if all.len() > 1 {
                return Err(invalid("Only one transition of each kind per rule is supported"));
            }
            let class = first(t, "StorageClass").map(|c| xml_unescape(c.trim())).transpose()?.ok_or_else(S3Error::malformed_xml)?;
            if !tiers.contains_key(&class) {
                return Err(S3Error::new(StatusCode::BAD_REQUEST, "InvalidStorageClass", "The storage class you specified is not valid"));
            }
            let t = Transition { days: first(t, days_tag).map(number).transpose()?, date: first(t, "Date").map(date).transpose()?, class };
            if t.days.is_some() == t.date.is_some() {
                return Err(S3Error::malformed_xml());
            }
            Ok(Some(t))
        };
        let expiration = first(r, "Expiration").unwrap_or("");
        let noncurrent = first(r, "NoncurrentVersionExpiration");
        let rule = Rule {
            id,
            enabled,
            filter,
            legacy_prefix,
            expire_days: first(expiration, "Days").map(days).transpose()?,
            expire_date: first(expiration, "Date").map(date).transpose()?,
            expired_delete_marker: first(expiration, "ExpiredObjectDeleteMarker").is_some_and(|v| v.trim() == "true"),
            noncurrent_days: noncurrent.and_then(|n| first(n, "NoncurrentDays")).map(days).transpose()?,
            newer_noncurrent: noncurrent.and_then(|n| first(n, "NewerNoncurrentVersions")).map(number).transpose()?,
            abort_upload_days: first(r, "AbortIncompleteMultipartUpload").and_then(|a| first(a, "DaysAfterInitiation")).map(days).transpose()?,
            transition: transition("Transition", "Days")?,
            noncurrent_transition: transition("NoncurrentVersionTransition", "NoncurrentDays")?,
            expire_all_versions: first(expiration, "ExpiredObjectAllVersions").is_some_and(|v| v.trim() == "true"),
            delete_marker_days: first(r, "DelMarkerExpiration").map(|d| first(d, "Days").ok_or_else(S3Error::malformed_xml).and_then(days)).transpose()?,
        };
        if rule.expire_all_versions && rule.expire_days.is_none() && rule.expire_date.is_none() {
            return Err(invalid("ExpiredObjectAllVersions needs Days or Date in the same Expiration"));
        }
        if !rule.filter.only_prefix() {
            for (set, name) in [(rule.delete_marker_days.is_some(), "DelMarkerExpiration"), (rule.expired_delete_marker, "ExpiredObjectDeleteMarker"), (rule.abort_upload_days.is_some(), "AbortIncompleteMultipartUpload")] {
                if set {
                    return Err(invalid(&format!("{name} can only be filtered by prefix")));
                }
            }
        }
        if rule.noncurrent_transition.as_ref().is_some_and(|t| t.date.is_some()) {
            return Err(S3Error::malformed_xml());
        }
        if noncurrent.is_some() && rule.noncurrent_days.is_none() {
            return Err(invalid("NoncurrentVersionExpiration needs NoncurrentDays"));
        }
        let expires = rule.expire_days.is_some() || rule.expire_date.is_some() || rule.expired_delete_marker || rule.noncurrent_days.is_some() || rule.delete_marker_days.is_some();
        if !expires && rule.abort_upload_days.is_none() && rule.transition.is_none() && rule.noncurrent_transition.is_none() {
            return Err(invalid("At least one action needs to be specified in a rule"));
        }
        if rule.expire_days.is_some() && rule.expire_date.is_some() {
            return Err(S3Error::malformed_xml());
        }
        rules.push(rule);
    }
    if rules.is_empty() || rules.len() > 1000 {
        return Err(S3Error::malformed_xml());
    }
    Ok(rules)
}

pub fn render(rules: &[Rule]) -> String {
    let mut x = String::from("<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    for r in rules {
        x += "<Rule>";
        tag(&mut x, "ID", &r.id);
        let f = &r.filter;
        if r.legacy_prefix {
            tag(&mut x, "Prefix", &f.prefix);
        } else {
            let mut conditions = String::new();
            let mut count = 0;
            if !f.prefix.is_empty() {
                tag(&mut conditions, "Prefix", &f.prefix);
                count += 1;
            }
            for (k, v) in &f.tags {
                conditions += "<Tag>";
                tag(&mut conditions, "Key", k);
                tag(&mut conditions, "Value", v);
                conditions += "</Tag>";
                count += 1;
            }
            for (name, n) in [("ObjectSizeGreaterThan", f.size_gt), ("ObjectSizeLessThan", f.size_lt)] {
                if let Some(n) = n {
                    tag(&mut conditions, name, &n.to_string());
                    count += 1;
                }
            }
            x += &match count {
                0 => "<Filter><Prefix></Prefix></Filter>".to_owned(),
                1 => format!("<Filter>{conditions}</Filter>"),
                _ => format!("<Filter><And>{conditions}</And></Filter>"),
            };
        }
        tag(&mut x, "Status", if r.enabled { "Enabled" } else { "Disabled" });
        if r.expire_days.is_some() || r.expire_date.is_some() || r.expired_delete_marker || r.expire_all_versions {
            x += "<Expiration>";
            if let Some(d) = r.expire_days {
                tag(&mut x, "Days", &d.to_string());
            }
            if let Some(d) = r.expire_date {
                tag(&mut x, "Date", &iso8601(d));
            }
            if r.expired_delete_marker {
                tag(&mut x, "ExpiredObjectDeleteMarker", "true");
            }
            if r.expire_all_versions {
                tag(&mut x, "ExpiredObjectAllVersions", "true");
            }
            x += "</Expiration>";
        }
        if let Some(d) = r.delete_marker_days {
            x += &format!("<DelMarkerExpiration><Days>{d}</Days></DelMarkerExpiration>");
        }
        if let Some(d) = r.noncurrent_days {
            x += "<NoncurrentVersionExpiration>";
            tag(&mut x, "NoncurrentDays", &d.to_string());
            if let Some(n) = r.newer_noncurrent {
                tag(&mut x, "NewerNoncurrentVersions", &n.to_string());
            }
            x += "</NoncurrentVersionExpiration>";
        }
        for (name, days_tag, t) in [("Transition", "Days", &r.transition), ("NoncurrentVersionTransition", "NoncurrentDays", &r.noncurrent_transition)] {
            let Some(t) = t else { continue };
            x += &format!("<{name}>");
            if let Some(d) = t.days {
                tag(&mut x, days_tag, &d.to_string());
            }
            if let Some(d) = t.date {
                tag(&mut x, "Date", &iso8601(d));
            }
            tag(&mut x, "StorageClass", &t.class);
            x += &format!("</{name}>");
        }
        if let Some(d) = r.abort_upload_days {
            x += &format!("<AbortIncompleteMultipartUpload><DaysAfterInitiation>{d}</DaysAfterInitiation></AbortIncompleteMultipartUpload>");
        }
        x += "</Rule>";
    }
    x + "</LifecycleConfiguration>"
}

#[derive(Debug, PartialEq)]
enum Action {
    Expire(Expiry),
    Transition { key: String, seq: u64, tags: Tags, class: String },
    Abort(String, String),
}

pub async fn run(state: Arc<State>) {
    let every = Duration::from_millis((*DAY / 10).clamp(1000, 3_600_000) as u64);
    let mut wait = every;
    loop {
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = RULES_CHANGED.notified() => {}
        }
        wait = every;
        if !state.store.leads() {
            continue;
        }
        match apply_all(&state).await {
            Ok(Some(next)) => wait = wait.min(Duration::from_millis((next - unix_ms()).max(1000) as u64)),
            Ok(None) => {}
            Err(e) => warn!("lifecycle: {e}"),
        }
    }
}

/// Applies every bucket's due rules; returns when the next current version falls due.
async fn apply_all(state: &State) -> Result<Option<i64>, S3Error> {
    let s = state.store.clone();
    let buckets = tokio::task::spawn_blocking(move || s.list_buckets()).await??;
    let mut soonest = None;
    for (bucket, _, _) in buckets {
        match apply(state, &bucket).await {
            Ok(next) => soonest = soonest.into_iter().chain(next).min(),
            Err(e) if e.is_retryable() => return Err(e),
            Err(e) if e.code == "NoSuchBucket" => {}
            Err(e) => warn!("lifecycle of {bucket}: {e}"),
        }
    }
    Ok(soonest)
}

async fn apply(state: &State, bucket: &str) -> Result<Option<i64>, S3Error> {
    let store = &state.store;
    let (s, b) = (store.clone(), bucket.to_owned());
    let Due { rules, actions, next } = tokio::task::spawn_blocking(move || due(&s, &b, unix_ms(), *DAY)).await??;
    let mut targets = Vec::new();
    let mut tier_down = false;
    for a in actions {
        match a {
            Action::Expire(e) => targets.push(Expiry { proposed_marker_seq: store.next_seq(), ..e }),
            Action::Transition { key, seq, tags, class } => {
                if !tier_down && let Err(e) = tier::transition(state, bucket, &key, seq, &tags, &class).await {
                    warn!("lifecycle: transitioning {bucket}/{key} to {class}: {e}");
                    tier_down = matches!(e, crate::notify::Failure::Down(_));
                }
            }
            Action::Abort(id, key) => match store.abort_upload(&id, bucket, &key).await {
                Ok(garbage) => store.remove_blobs(&garbage),
                Err(e) if e.code == "NoSuchUpload" => {} // completed or aborted meanwhile
                Err(e) => return Err(e),
            },
        }
    }
    for batch in targets.chunks(1000) {
        // Client errors, such as a locked version, leave that version alone.
        for d in store.expire(bucket, rules.clone(), batch.to_vec()).await?.into_iter().flatten() {
            store.remove_blobs(&d.garbage);
        }
    }
    Ok(next)
}

/// A bucket's rules, what is due, and when its next current version falls due.
struct Due {
    rules: Vec<Rule>,
    actions: Vec<Action>,
    next: Option<i64>,
}

// Lists the whole bucket each scan; keep a per-bucket due index if buckets get huge.
fn due(store: &Store, bucket: &str, now: i64, day: i64) -> Result<Due, S3Error> {
    let rules = store.bucket(bucket)?.lifecycle.clone();
    let (mut out, mut next) = (Vec::new(), None);
    if rules.is_empty() {
        return Ok(Due { rules, actions: out, next });
    }
    let expiry = |key: &str, meta: &ObjectMeta, current: bool, purge: bool| {
        let version = VersionRef::parse(&meta.version_id()).expect("own version id");
        Action::Expire(Expiry { key: key.to_owned(), version, seq: meta.seq, tags: meta.tags.clone(), current, proposed_marker_seq: 0, purge })
    };
    let seen = |key: &str, meta: &ObjectMeta, current: bool| expiry(key, meta, current, false);
    let mut purging: Option<String> = None;
    // Versions come newest first per key; a noncurrent version became noncurrent when the
    // version above it was written.
    let (mut key_marker, mut version_marker) = (String::new(), None);
    let mut lone_marker: Option<(String, Action)> = None;
    let (mut noncurrent_index, mut successor_mtime) = (0u32, 0i64);
    loop {
        let page = store.list_versions(bucket, "", None, &key_marker, version_marker, 1000)?;
        for e in &page.entries {
            let VersionEntry::Version { key, meta, latest } = e else { continue };
            if let Some((k, a)) = lone_marker.take()
                && k != *key
            {
                out.push(a);
            }
            if *latest {
                purging = None;
            } else if purging.as_ref() == Some(key) {
                out.push(expiry(key, meta, false, true));
                continue;
            }
            if *latest {
                (noncurrent_index, successor_mtime) = (0, meta.mtime);
                let rule_hits = rules.iter().filter(|r| r.matches(key, meta));
                if !meta.delete_marker {
                    next = rule_hits.clone().filter_map(|r| r.expiry(meta, day)).filter(|&t| t > now).chain(next).min();
                }
                let marker_expired = |r: &Rule| r.enabled && key.starts_with(&r.filter.prefix) && r.delete_marker_days.is_some_and(|d| after_days(meta.mtime, d, day) <= now);
                let all_expired = |r: &&Rule| r.expire_all_versions && r.expiry(meta, day).is_some_and(|t| t <= now);
                if (meta.delete_marker && rules.iter().any(marker_expired)) || (!meta.delete_marker && rule_hits.clone().any(|r| all_expired(&r))) {
                    purging = Some(key.clone());
                    out.push(expiry(key, meta, false, true));
                    continue;
                }
                if meta.delete_marker {
                    // Only removable once no older versions remain; decided at the next key.
                    let expired = |r: &Rule| r.expired_delete_marker || r.filter.only_prefix() && r.expire_days.is_some_and(|d| after_days(meta.mtime, d, day) <= now);
                    if rules.iter().any(|r| r.enabled && key.starts_with(&r.filter.prefix) && expired(r)) {
                        lone_marker = Some((key.clone(), seen(key, meta, false)));
                    }
                } else if rule_hits.clone().filter_map(|r| r.expiry(meta, day)).any(|t| t <= now) {
                    out.push(seen(key, meta, true));
                } else if meta.tierable()
                    && let Some(t) = rule_hits.filter_map(|r| r.transition.as_ref()).find(|t| t.due(meta.mtime, now, day))
                {
                    out.push(Action::Transition { key: key.clone(), seq: meta.seq, tags: meta.tags.clone(), class: t.class.clone() });
                }
            } else {
                noncurrent_index += 1;
                let since = std::mem::replace(&mut successor_mtime, meta.mtime);
                let expired = rules.iter().filter(|r| r.matches(key, meta)).any(|r| {
                    r.noncurrent_days.is_some_and(|d| after_days(since, d, day) <= now) && noncurrent_index > r.newer_noncurrent.unwrap_or(0)
                });
                if expired {
                    out.push(seen(key, meta, false));
                } else if meta.tierable()
                    && let Some(t) = rules.iter().filter(|r| r.matches(key, meta)).filter_map(|r| r.noncurrent_transition.as_ref()).find(|t| t.due(since, now, day))
                {
                    out.push(Action::Transition { key: key.clone(), seq: meta.seq, tags: meta.tags.clone(), class: t.class.clone() });
                }
            }
        }
        match page.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) if page.truncated => {
                key_marker = key.clone();
                version_marker = VersionRef::parse(&meta.version_id());
            }
            _ => break,
        }
    }
    out.extend(lone_marker.map(|(_, a)| a));
    for (id, up, _) in store.list_uploads(bucket, "")? {
        let stale = rules.iter().any(|r| r.enabled && up.key.starts_with(&r.filter.prefix) && r.abort_upload_days.is_some_and(|d| after_days(up.created, d, day) <= now));
        if stale {
            out.push(Action::Abort(id, up.key));
        }
    }
    Ok(Due { rules, actions: out, next })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_render_roundtrip() {
        let xml = "<LifecycleConfiguration><Rule><ID>a</ID><Prefix>logs/</Prefix><Status>Enabled</Status><Expiration><Days>3</Days></Expiration></Rule>\
                   <Rule><Filter><And><Prefix>p/</Prefix><Tag><Key>k</Key><Value>v</Value></Tag></And></Filter><Status>Disabled</Status>\
                   <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>2</NewerNoncurrentVersions></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>";
        let tiers = BTreeMap::from([("COLD".to_owned(), ("R1".to_owned(), "cold".to_owned()))]);
        let rules = parse(xml, || "generated".into(), &tiers).unwrap();
        assert_eq!(rules[0].filter.prefix, "logs/");
        assert!(rules[0].legacy_prefix);
        assert_eq!(rules[1].id, "generated");
        assert_eq!(rules[1].filter.tags, [("k".into(), "v".into())]);
        assert_eq!(parse(&render(&rules), || unreachable!(), &tiers).unwrap(), rules);
        let xml = "<LifecycleConfiguration><Rule><ID>t</ID><Filter></Filter><Status>Enabled</Status><Transition><Days>0</Days><StorageClass>COLD</StorageClass></Transition>\
                   <NoncurrentVersionTransition><NoncurrentDays>2</NoncurrentDays><StorageClass>COLD</StorageClass></NoncurrentVersionTransition></Rule></LifecycleConfiguration>";
        let rules = parse(xml, String::new, &tiers).unwrap();
        assert_eq!(rules[0].transition, Some(Transition { days: Some(0), date: None, class: "COLD".into() }));
        assert_eq!(rules[0].noncurrent_transition, Some(Transition { days: Some(2), date: None, class: "COLD".into() }));
        assert_eq!(parse(&render(&rules), String::new, &tiers).unwrap(), rules);

        let bad = |rule: &str| parse(&format!("<LifecycleConfiguration><Rule>{rule}</Rule></LifecycleConfiguration>"), String::new, &tiers).unwrap_err().code;
        assert_eq!(bad("<Status>Enabled</Status><Transition><Days>1</Days><StorageClass>GLACIER</StorageClass></Transition>"), "InvalidStorageClass");
        assert_eq!(bad("<ID>x</ID><Status>On</Status>"), "MalformedXML");
        assert_eq!(bad("<Status>Enabled</Status><Expiration><Days>0</Days></Expiration>"), "InvalidArgument");
        assert_eq!(bad("<Status>Enabled</Status><Expiration><Date>20200101</Date></Expiration>"), "InvalidArgument");
        assert_eq!(bad("<Status>Enabled</Status><Expiration><Date>1970-08-23T03:28:21Z</Date></Expiration>"), "InvalidArgument", "not midnight");
        assert_eq!(bad("<Status>Enabled</Status>"), "InvalidArgument", "no action");
        assert_eq!(bad("<Status>Enabled</Status><NoncurrentVersionExpiration><NewerNoncurrentVersions>3</NewerNoncurrentVersions></NoncurrentVersionExpiration>"), "InvalidArgument", "no days");
        let expire = |filter: &str| bad(&format!("<Filter>{filter}</Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration>"));
        assert_eq!(expire("<Prefix xml:space=\"preserve\">logs/</Prefix>"), "NotImplemented");
        assert_eq!(expire("<s3:Prefix>logs/</s3:Prefix>"), "NotImplemented");
        let ok = format!("<LifecycleConfiguration xmlns=\"{}\"><Rule><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>", "http://s3.amazonaws.com/doc/2006-03-01/");
        assert!(parse(&ok, String::new, &tiers).is_ok());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delete_marker_goes_once_it_is_alone() {
        use crate::store::{BucketChange, DeleteTarget, Expect, Versioning};
        use crate::md5::Md5;
        let dir = std::env::temp_dir().join(format!("objelith-lc-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(std::sync::Arc::new(crate::erasure::Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("b", false, "o", None, None).await.unwrap();
        store.update_bucket("b", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let meta = ObjectMeta { etag: crate::hex::encode(Md5::digest(b"x")), size: 1, ..ObjectMeta::new(store.next_seq(), vec![]) };
        let version = store.put("b", "logs/a", meta, Some(b"x"), Expect::default()).await.unwrap().1.unwrap();
        let marker = DeleteTarget { key: "logs/a".into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false };
        store.delete("b", vec![marker], None).await.unwrap();
        let xml = "<LifecycleConfiguration><Rule><ID>r</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status>\
                   <Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>\
                   <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>";
        store.update_bucket("b", BucketChange::Lifecycle(parse(xml, String::new, &BTreeMap::new()).unwrap())).await.unwrap();
        let day = 1000;
        let run = async |days: i64| {
            let Due { rules, actions, .. } = due(&store, "b", unix_ms() + days * day, day).unwrap();
            let targets: Vec<Expiry> = actions.into_iter().map(|a| match a {
                Action::Expire(e) => Expiry { proposed_marker_seq: store.next_seq(), ..e },
                a => panic!("unexpected {a:?}"),
            }).collect();
            let chosen = targets.iter().map(|t| t.version).collect::<Vec<_>>();
            store.expire("b", rules, targets).await.unwrap();
            chosen
        };
        assert_eq!(run(0).await, []);
        assert_eq!(run(1).await, [VersionRef::parse(&version).unwrap()]);
        let lone = run(1).await;
        assert_eq!(lone.len(), 1);
        assert!(store.get("b", "logs/a", Some(lone[0]), false).is_err());
        assert_eq!(run(2).await, []);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn scan_finds_due_versions() {
        use crate::store::{BucketChange, Expect, Versioning};
        use crate::md5::Md5;
        let dir = std::env::temp_dir().join(format!("objelith-lc-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(std::sync::Arc::new(crate::erasure::Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("scanned", false, "o", None, None).await.unwrap();
        store.update_bucket("scanned", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let put = |key: &'static str| {
            let meta = ObjectMeta { etag: crate::hex::encode(Md5::digest(b"x")), size: 1, ..ObjectMeta::new(store.next_seq(), vec![]) };
            store.put("scanned", key, meta, Some(b"x"), Expect::default())
        };
        let mut versions = Vec::new();
        for _ in 0..4 {
            versions.push(put("logs/a").await.unwrap().1.unwrap());
        }
        put("keep/a").await.unwrap();
        let xml = "<LifecycleConfiguration><Rule><ID>r</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status>\
                   <Expiration><Days>2</Days></Expiration><NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays>\
                   <NewerNoncurrentVersions>1</NewerNoncurrentVersions></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>";
        store.update_bucket("scanned", BucketChange::Lifecycle(parse(xml, String::new, &BTreeMap::new()).unwrap())).await.unwrap();

        let day = 1000;
        let at = |days: i64| due(&store, "scanned", unix_ms() + days * day, day).unwrap();
        let seen = |days: i64| {
            let Due { actions, .. } = at(days);
            actions.into_iter().map(|a| match a {
                Action::Expire(e) => (e.current, e.version),
                a => panic!("unexpected {a:?}"),
            }).collect::<Vec<_>>()
        };
        assert_eq!(seen(0), []);
        let next = at(0).next.expect("the current version falls due");
        assert!((unix_ms() + day..=unix_ms() + 2 * day).contains(&next), "due in two lifecycle days");
        // After a day the two oldest noncurrent versions go; the newest noncurrent one is kept.
        let v = |i: usize| (false, VersionRef::parse(&versions[i]).unwrap());
        assert_eq!(seen(1), [v(1), v(0)]);
        assert_eq!(seen(3), [(true, VersionRef::parse(&versions[3]).unwrap()), v(1), v(0)]);

        // A version written after the scan is not what it chose: it stays current, with no
        // delete marker on top. The noncurrent versions it chose go.
        let Due { rules, actions, .. } = at(3);
        let latest = put("logs/a").await.unwrap().1.unwrap();
        let targets = actions.into_iter().map(|a| match a {
            Action::Expire(e) => Expiry { proposed_marker_seq: store.next_seq(), ..e },
            a => panic!("unexpected {a:?}"),
        });
        let mut watch = crate::notify::watch(Some("scanned".into()));
        assert_eq!(store.expire("scanned", rules.clone(), targets.collect()).await.unwrap().len(), 2);
        // Watchers hear of the two it expired, not the stale target it skipped. Other tests
        // share the channel, so only lifecycle events count.
        let mut expired = Vec::new();
        while expired.len() < 2 {
            use http_body_util::BodyExt;
            let line = tokio::time::timeout(std::time::Duration::from_secs(5), watch.frame()).await.expect("watchers hear of expiries").unwrap().unwrap().into_data().unwrap();
            let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
            if v["event"] == "s3:LifecycleExpiration:Delete" {
                expired.push(v["versionId"].as_str().unwrap().to_owned());
            }
        }
        assert_eq!(expired, [versions[1].clone(), versions[0].clone()]);
        let (meta, ..) = store.get("scanned", "logs/a", None, false).unwrap();
        assert_eq!(meta.version_id(), latest);
        assert!(store.get("scanned", "logs/a", VersionRef::parse(&versions[0]), false).is_err());
        let oldest = put("logs/b").await.unwrap().1.unwrap();
        let mut newer = Vec::new();
        for _ in 0..2 {
            newer.push(put("logs/b").await.unwrap().1.unwrap());
        }
        let Due { rules: b_rules, actions, .. } = at(1);
        let targets: Vec<Expiry> = actions
            .into_iter()
            .filter_map(|a| match a {
                Action::Expire(e) if e.key == "logs/b" => Some(Expiry { proposed_marker_seq: store.next_seq(), ..e }),
                _ => None,
            })
            .collect();
        assert_eq!(targets.iter().map(|t| t.version).collect::<Vec<_>>(), [VersionRef::parse(&oldest).unwrap()]);
        let removals = newer.iter().map(|v| crate::store::DeleteTarget { key: "logs/b".into(), version: VersionRef::parse(v), proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false });
        store.delete("scanned", removals.collect(), None).await.unwrap();
        assert!(store.expire("scanned", b_rules, targets).await.unwrap().is_empty());
        assert_eq!(store.get("scanned", "logs/b", None, false).unwrap().0.version_id(), oldest);
        // Rules that changed since the scan expire nothing.
        let Due { actions, .. } = at(3);
        store.update_bucket("scanned", BucketChange::Lifecycle(Vec::new())).await.unwrap();
        let targets = actions.into_iter().map(|a| match a {
            Action::Expire(e) => e,
            a => panic!("unexpected {a:?}"),
        });
        assert!(store.expire("scanned", rules, targets.collect()).await.unwrap().is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn purges_every_version_of_expired_keys() {
        use crate::store::{BucketChange, DeleteTarget, Expect, Versioning};
        use crate::md5::Md5;
        let dir = std::env::temp_dir().join(format!("objelith-lc-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(std::sync::Arc::new(crate::erasure::Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        store.create_bucket("purge", false, "o", None, None).await.unwrap();
        store.update_bucket("purge", BucketChange::Versioning(Versioning::Enabled)).await.unwrap();
        let put = |key: &'static str| {
            let meta = ObjectMeta { etag: crate::hex::encode(Md5::digest(b"x")), size: 1, ..ObjectMeta::new(store.next_seq(), vec![]) };
            store.put("purge", key, meta, Some(b"x"), Expect::default())
        };
        for key in ["all/a", "all/a", "all/a", "gone/x", "gone/x", "kept/y", "kept/y"] {
            put(key).await.unwrap();
        }
        for key in ["gone/x", "kept/y"] {
            store.delete("purge", vec![DeleteTarget { key: key.into(), version: None, proposed_seq: store.next_seq(), expect: Expect::default(), bypass_governance: false }], None).await.unwrap();
        }
        let xml = "<LifecycleConfiguration>\
                   <Rule><ID>all</ID><Filter><Prefix>all/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>2</Days><ExpiredObjectAllVersions>true</ExpiredObjectAllVersions></Expiration></Rule>\
                   <Rule><ID>markers</ID><Filter><Prefix>gone/</Prefix></Filter><Status>Enabled</Status><DelMarkerExpiration><Days>1</Days></DelMarkerExpiration></Rule>\
                   </LifecycleConfiguration>";
        let rules = parse(xml, String::new, &BTreeMap::new()).unwrap();
        assert_eq!(parse(&render(&rules), String::new, &BTreeMap::new()).unwrap(), rules);
        store.update_bucket("purge", BucketChange::Lifecycle(rules)).await.unwrap();

        let day = 1000;
        let purges = |days: i64| {
            let Due { actions, .. } = due(&store, "purge", unix_ms() + days * day, day).unwrap();
            actions.into_iter().map(|a| match a {
                Action::Expire(e) => e,
                a => panic!("unexpected {a:?}"),
            }).collect::<Vec<_>>()
        };
        assert!(purges(0).is_empty());
        let after_one = purges(1);
        assert!(after_one.iter().all(|e| e.purge && e.key == "gone/x"));
        assert_eq!(after_one.len(), 3);
        let Due { rules, .. } = due(&store, "purge", unix_ms(), day).unwrap();
        let targets: Vec<Expiry> = purges(2).into_iter().map(|e| Expiry { proposed_marker_seq: store.next_seq(), ..e }).collect();
        assert_eq!(targets.iter().filter(|e| e.key == "all/a").count(), 3);
        // A version of all/a written after the scan stops its purge: none of its versions go.
        put("all/a").await.unwrap();
        let done = store.expire("purge", rules, targets).await.unwrap();
        assert_eq!(done.iter().filter(|d| d.is_ok()).count(), 3);
        let left = store.list_versions("purge", "", None, "", None, 1000).unwrap();
        let keys: Vec<_> = left.entries.iter().filter_map(|e| match e {
            VersionEntry::Version { key, .. } => Some(key.as_str()),
            _ => None,
        }).collect();
        assert_eq!(keys, ["all/a", "all/a", "all/a", "all/a", "kept/y", "kept/y", "kept/y"], "no delete markers are left behind");

        let bad = |rule: &str| parse(&format!("<LifecycleConfiguration><Rule>{rule}</Rule></LifecycleConfiguration>"), String::new, &BTreeMap::new()).unwrap_err().code;
        assert_eq!(bad("<Status>Enabled</Status><Expiration><ExpiredObjectAllVersions>true</ExpiredObjectAllVersions></Expiration>"), "InvalidArgument");
        assert_eq!(bad("<Filter><Tag><Key>k</Key><Value>v</Value></Tag></Filter><Status>Enabled</Status><DelMarkerExpiration><Days>1</Days></DelMarkerExpiration>"), "InvalidArgument");
        assert_eq!(bad("<Filter><ObjectSizeGreaterThan>5</ObjectSizeGreaterThan></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>"), "InvalidArgument");
        assert_eq!(bad("<Status>Enabled</Status><DelMarkerExpiration></DelMarkerExpiration>"), "MalformedXML");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn real_days_end_at_midnight() {
        let noon = 10 * DAY_MS + DAY_MS / 2;
        assert_eq!(after_days(noon, 1, DAY_MS), 12 * DAY_MS);
        assert_eq!(after_days(10 * DAY_MS, 1, DAY_MS), 11 * DAY_MS);
        assert_eq!(after_days(noon, 1, 10_000), noon + 10_000, "test days are not rounded");
    }
}
