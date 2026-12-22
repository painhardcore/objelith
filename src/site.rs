//! Site replication: this server mirrors every bucket, with its objects and delete markers, and
//! its users, policies and groups to a peer site: a configured remote that is another objelith,
//! reached with the peer's root keys. Two servers that name each other mirror both ways.
//!
//! - Objects: each write queues a copy for the peer (see `store::SITE`), and turning site
//!   replication on queues a copy of each key's latest version ([`resync`]). Deleting a bucket
//!   or a version is not mirrored, so a mistake on one site leaves the other's copy.
//! - Buckets: each one is created on the peer, with versioning on.
//! - Users, policies and groups: sent whole to the peer when they change, with the set last taken
//!   in from it. The peer writes what changed between the two, and sends back its own set, of
//!   which this site takes in what differs from what it sent ([`merge`]). Either way the base of
//!   the merge is a set both sites have had, whatever else they exchange meanwhile: against any
//!   other, what one site has yet to see would look like something it removed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::{HeaderMap, Method};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    admin::{CHANGES, PREFIX},
    import::{self, Conn},
    replicate,
    s3::{S3Error, State, iso8601, unix_ms, xml_tags, xml_unescape},
    store::{Iam, IamGroup, IamUser, Named, SITE, SITE_SYNCED, Store},
};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// When the last sync with the peer went through, and the last error since, if any.
static LAST: Mutex<(Option<i64>, Option<String>)> = Mutex::new((None, None));

/// Users, policies and groups as sent to the peer, and kept as the set last taken in from it.
fn wire(iam: &Iam) -> String {
    B64.encode(crate::codec::encode(iam))
}

fn unwire(s: &str) -> Result<Iam, S3Error> {
    let raw = B64.decode(s).map_err(|e| S3Error::invalid_argument(&format!("users, policies and groups: {e}")))?;
    crate::codec::decode(&raw).map_err(|e| S3Error::invalid_argument(&format!("users, policies and groups: {e}")))
}

/// Each user, policy and group as one side changed it since `base`, a set both sites have had; one both changed differently goes to the greater encoding, so both sites pick the
/// same. A change wins over a removal.
pub fn merge(base: &Iam, ours: &Iam, theirs: &Iam) -> Result<Iam, S3Error> {
    fn three<T: Serialize + DeserializeOwned>(key: impl Fn(&T) -> &str, base: &[T], ours: &[T], theirs: &[T]) -> Result<Vec<T>, S3Error> {
        let map = |v: &[T]| v.iter().map(|x| (key(x).to_owned(), crate::codec::encode(x))).collect::<BTreeMap<_, _>>();
        let (b, o, t) = (map(base), map(ours), map(theirs));
        let names: BTreeSet<&String> = b.keys().chain(o.keys()).chain(t.keys()).collect();
        names
            .into_iter()
            .filter_map(|n| {
                let (b, o, t) = (b.get(n), o.get(n), t.get(n));
                if o == t || t == b { o } else if o == b { t } else { o.max(t) }
            })
            .map(|raw| crate::codec::decode(raw).map_err(|e| S3Error::internal(e.to_string())))
            .collect()
    }
    Ok(Iam {
        users: three(|u: &IamUser| &u.id, &base.users, &ours.users, &theirs.users)?,
        policies: three(|p: &Named| &p.0, &base.policies, &ours.policies, &theirs.policies)?,
        groups: three(|g: &IamGroup| &g.name, &base.groups, &ours.groups, &theirs.groups)?,
    })
}

/// The set this site last took in from the peer, and its own: what it sends. Read in this order,
/// the first is never newer than the second.
fn offer(store: &Store) -> Result<(Iam, Iam), S3Error> {
    let base = store.setting(SITE_SYNCED)?.as_deref().map(unwire).transpose()?.unwrap_or_default();
    Ok((base, store.iam()?))
}

/// What `merged` adds to or changes in `ours`, and the names it drops.
fn changes<T: Serialize + Clone>(key: impl Fn(&T) -> &str, ours: &[T], merged: &[T]) -> (Vec<T>, Vec<String>) {
    let had: BTreeMap<&str, Vec<u8>> = ours.iter().map(|x| (key(x), crate::codec::encode(x))).collect();
    let keep: BTreeSet<&str> = merged.iter().map(&key).collect();
    let put = merged.iter().filter(|x| had.get(key(x)) != Some(&crate::codec::encode(x))).cloned().collect();
    (put, had.keys().filter(|k| !keep.contains(*k)).map(|k| (*k).to_owned()).collect())
}

async fn take_in_if_loadable(st: &State, base: &Iam, theirs: &Iam) -> Result<(), S3Error> {
    let _guard = CHANGES.lock().await;
    let merged = merge(base, &st.store.iam()?, theirs)?;
    st.users().with_stored(merged).map_err(|e| S3Error::invalid_argument(&format!("cannot take in the peer's users, policies and groups: {e}")))?;
    merge_in(&st.store, base, theirs).await
}

/// Takes in what the peer changed since `base`, a set both sites have had, and keeps `theirs` as
/// the next such set. It writes only what the peer changed, one by one, so it can't undo another
/// change made here meanwhile; after a failure, the next sync does the rest.
async fn merge_in(store: &Store, base: &Iam, theirs: &Iam) -> Result<(), S3Error> {
    let ours = store.iam()?;
    let merged = merge(base, &ours, theirs)?;
    let gone = |r: Result<(), S3Error>| r.or_else(|e| if e.status == hyper::StatusCode::NOT_FOUND { Ok(()) } else { Err(e) });

    // Policies come before and go after what they are attached to.
    let (policies, dropped_policies) = changes(|p: &Named| &p.0, &ours.policies, &merged.policies);
    for (name, raw) in &policies {
        store.put_policy(name, raw).await?;
    }
    let (mut users, dropped) = changes(|u: &IamUser| &u.id, &ours.users, &merged.users);
    for id in &dropped {
        gone(store.delete_user(id).await)?;
    }
    // An access key that moved is free only once its old user was written: try again while that helps.
    while !users.is_empty() {
        let (before, mut refused, mut error) = (users.len(), Vec::new(), None);
        for u in users {
            if let Err(e) = store.put_user(u.clone()).await {
                refused.push(u);
                error = Some(e);
            }
        }
        users = refused;
        if let Some(e) = error.filter(|_| users.len() == before) {
            return Err(e);
        }
    }
    let (groups, dropped) = changes(|g: &IamGroup| &g.name, &ours.groups, &merged.groups);
    for g in groups {
        store.put_group(g).await?;
    }
    for name in &dropped {
        gone(store.delete_group(name).await)?;
    }
    for name in &dropped_policies {
        gone(store.delete_policy(name).await)?;
    }

    let w = wire(theirs);
    if store.setting(SITE_SYNCED)?.as_ref() != Some(&w) {
        store.put_settings(vec![(SITE_SYNCED.into(), w)], Vec::new()).await?;
    }
    Ok(())
}

/// `PUT /_admin/v1/site/iam` {"iam", "base"}, from the peer: takes in what it changed in its users,
/// policies and groups since `base`, and sends back this site's.
pub async fn receive(st: &State, body: &str) -> Result<Value, S3Error> {
    let v: Value = serde_json::from_str(body).map_err(|e| S3Error::invalid_argument(&e.to_string()))?;
    let theirs = unwire(v["iam"].as_str().ok_or_else(|| S3Error::invalid_argument("Expected {\"iam\"}"))?)?;
    let base = match v["base"].as_str() {
        Some(b) => unwire(b)?,
        None => offer(&st.store)?.0, // a peer that runs 1.0.0
    };
    take_in_if_loadable(st, &base, &theirs).await?;
    Ok(json!({"iam": wire(&st.store.iam()?)}))
}

/// Queues a copy of the latest version of every key in every bucket for `site`; returns how many.
pub async fn resync(st: &State, site: &str) -> Result<u64, S3Error> {
    let mut queued = 0;
    for (bucket, ..) in st.store.list_buckets()? {
        let mut after = String::new();
        loop {
            let batch = st.store.latest_versions(&bucket, &after, 1000)?;
            let Some(last) = batch.last() else { break };
            after = last.key.clone();
            // Nodes of 1.0.2 cannot read a job for a delete marker.
            let known = batch.iter().filter(|v| !v.delete_marker || st.store.past_1_0_2());
            let jobs: Vec<_> = known.map(|v| replicate::copy_job(site, &bucket, &v.key, &v.version_id, v.delete_marker, &bucket)).collect();
            queued += jobs.len() as u64;
            st.store.queue_events(jobs).await?;
        }
    }
    Ok(queued)
}

/// What the admin API reports about site replication.
pub fn status(st: &State) -> Result<Value, S3Error> {
    let Some(site) = st.store.setting(SITE)? else { return Ok(json!({"site": null})) };
    let (waiting, parked, _) = st.store.queue_status(0)?;
    let queue = replicate::queue(&site);
    let (ok, error) = LAST.lock().expect("site status lock poisoned").clone();
    Ok(json!({
        "site": site,
        "host": st.remotes().servers.get(&site).map(|s| s.host()),
        "users_synced": st.store.setting(SITE_SYNCED)? == Some(wire(&st.store.iam()?)),
        "buckets": st.store.list_buckets()?.len(),
        "waiting": waiting.get(&queue).copied().unwrap_or(0),
        "parked": parked.get(&queue).copied().unwrap_or(0),
        "last_sync": ok.map(iso8601),
        "error": error,
    }))
}

/// Creates buckets on the peer and sends it changed users, policies and groups, every two
/// seconds, from the node that leads.
pub fn spawn(st: Arc<State>) {
    tokio::spawn(async move {
        // Buckets known to be on the peer, so it is listed only when one is new.
        let mut there = BTreeSet::new();
        let mut last_site = None;
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let site = match st.store.setting(SITE) {
                Ok(s) => s,
                Err(e) => {
                    warn!("cannot read the site replication setting: {e}");
                    continue;
                }
            };
            if site != last_site {
                there.clear();
                last_site.clone_from(&site);
            }
            let Some(server) = site.filter(|_| st.store.leads()).and_then(|s| st.remotes().servers.get(&s).cloned()) else { continue };
            let result = sync(&st, &mut Conn::new(&server), &mut there).await;
            let mut last = LAST.lock().expect("site status lock poisoned");
            match result {
                Ok(()) => *last = (Some(unix_ms()), None),
                Err(e) => {
                    let e = e.to_string();
                    if last.1.as_ref() != Some(&e) {
                        warn!("site replication to {}: {e}", server.host());
                    }
                    last.1 = Some(e);
                }
            }
        }
    });
}

pub async fn create(conn: &mut Conn, bucket: &str) -> Result<(), Error> {
    match conn.send(Method::PUT, bucket, "", &[], HeaderMap::new(), import::empty()).await {
        Ok(res) => drop(import::body_text(res).await?),
        Err(e) if e.to_string().contains("BucketAlreadyOwnedByYou") => {}
        Err(e) => return Err(e),
    }
    let on = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
    import::body_text(conn.send(Method::PUT, bucket, "", &[("versioning", String::new())], HeaderMap::new(), import::full(on.to_owned())).await?).await?;
    Ok(())
}

async fn sync(st: &State, conn: &mut Conn, there: &mut BTreeSet<String>) -> Result<(), Error> {
    let buckets = st.store.list_buckets().map_err(|e| e.message)?;
    if buckets.iter().any(|(b, ..)| !there.contains(b)) {
        let listed = import::body_text(conn.send(Method::GET, "", "", &[], HeaderMap::new(), import::empty()).await?).await?;
        there.clear();
        for name in xml_tags(&listed, "Name") {
            there.insert(xml_unescape(name).map_err(|e| e.message)?);
        }
        for (b, ..) in &buckets {
            if !there.contains(b) {
                create(conn, b).await?;
                there.insert(b.clone());
            }
        }
    }
    let (base, ours) = offer(&st.store).map_err(|e| e.message)?;
    let body = json!({"iam": wire(&ours), "base": wire(&base)});
    if body["base"] != body["iam"] {
        let reply = import::body_text(conn.send(Method::PUT, PREFIX, "v1/site/iam", &[], HeaderMap::new(), import::full(body.to_string())).await?).await?;
        let theirs = serde_json::from_str::<Value>(&reply)?["iam"].as_str().map(unwire).transpose().map_err(|e| e.message)?.ok_or("the peer sent no users")?;
        take_in_if_loadable(st, &ours, &theirs).await.map_err(|e| e.message)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn users(ids: &[(&str, &str)]) -> Iam {
        let user = |(id, key): &(&str, &str)| IamUser { id: (*id).into(), email: None, access_key: (*key).into(), secret_key: "s".into(), policies: Vec::new(), keys: Vec::new(), disabled: false, rate: None, limits: Default::default() };
        Iam { users: ids.iter().map(user).collect(), ..Iam::default() }
    }

    fn ids(iam: &Iam) -> Vec<(&str, &str)> {
        iam.users.iter().map(|u| (u.id.as_str(), u.access_key.as_str())).collect()
    }

    #[test]
    fn both_sites_changes_are_kept_and_a_clash_goes_the_same_way_on_both() {
        let base = users(&[("a", "1"), ("gone", "1")]);
        let ours = users(&[("a", "1"), ("dan", "1")]);
        let theirs = users(&[("a", "1"), ("eve", "1"), ("gone", "1")]);
        assert_eq!(ids(&merge(&base, &ours, &theirs).unwrap()), [("a", "1"), ("dan", "1"), ("eve", "1")], "adds on both sides kept, a removal on one side kept");

        let (ours, theirs) = (users(&[("a", "2")]), users(&[("a", "3")]));
        let here = merge(&base, &ours, &theirs).unwrap();
        assert_eq!(ids(&here), ids(&merge(&base, &theirs, &ours).unwrap()), "both sites pick the same");
        assert_eq!(ids(&merge(&base, &ours, &here).unwrap()), ids(&here), "the sender takes the merge back");
    }

    #[tokio::test]
    async fn exchanges_that_cross_lose_no_account() {
        let dirs = [(); 2].map(|()| std::env::temp_dir().join(format!("objelith-test-{}", uuid::Uuid::new_v4().simple())));
        let [a, b] = [&dirs[0], &dirs[1]].map(|d| Store::open(Arc::new(crate::erasure::Disks::open(vec![d.clone()], None).unwrap()), 1 << 20).unwrap());
        async fn add(s: &Store, id: &str, key: &str) {
            s.put_user(users(&[(id, key)]).users.remove(0)).await.unwrap();
        }
        let names = |s: &Store| s.iam().unwrap().users.into_iter().map(|u| u.id).collect::<Vec<_>>();
        // What `to` answers to what `from` sent.
        async fn send(to: &Store, (base, iam): &(Iam, Iam)) -> Iam {
            merge_in(to, base, iam).await.unwrap();
            to.iam().unwrap()
        }

        add(&a, "dan", "1").await;
        add(&b, "eve", "2").await;
        let sent = offer(&a).unwrap();
        let late = send(&b, &sent).await;
        // Before that answer arrives, b changes again and syncs on its own.
        add(&b, "fay", "3").await;
        let sent_b = offer(&b).unwrap();
        add(&a, "gus", "4").await;
        let answer = send(&a, &sent_b).await;
        merge_in(&b, &sent_b.1, &answer).await.unwrap();
        merge_in(&a, &sent.1, &late).await.unwrap();
        assert_eq!(names(&a), ["dan", "eve", "fay", "gus"]);
        assert_eq!(names(&b), ["dan", "eve", "fay", "gus"]);

        // A removal follows, and so does a key that moves to another user.
        a.delete_user("dan").await.unwrap();
        add(&a, "fay", "5").await;
        add(&a, "eve", "3").await;
        let sent = offer(&a).unwrap();
        let answer = send(&b, &sent).await;
        merge_in(&a, &sent.1, &answer).await.unwrap();
        assert_eq!(ids(&b.iam().unwrap()), [("eve", "3"), ("fay", "5"), ("gus", "4")]);
        for s in [&a, &b] {
            let (base, ours) = offer(s).unwrap();
            assert_eq!(wire(&base), wire(&ours), "both sites are in step");
        }
        for d in dirs {
            std::fs::remove_dir_all(d).unwrap();
        }
    }
}
