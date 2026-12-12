//! Site replication: this server mirrors every bucket, with its objects and delete markers, and
//! its users, policies and groups to a peer site: a configured remote that is another objelith,
//! reached with the peer's root keys. Two servers that name each other mirror both ways.
//!
//! - Objects: each write queues a copy for the peer (see `store::SITE`), and turning site
//!   replication on queues a copy of each key's latest version ([`resync`]). Deleting a bucket
//!   or a version is not mirrored, so a mistake on one site leaves the other's copy.
//! - Buckets: each one is created on the peer, with versioning on.
//! - Users, policies and groups: sent whole to the peer when they change, and merged there with
//!   its own against the set both last agreed on ([`merge`]); the merge comes back, so both end
//!   with it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::{HeaderMap, Method};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    admin::PREFIX,
    import::{self, Conn},
    replicate,
    s3::{S3Error, State, iso8601, unix_ms, xml_tags, xml_unescape},
    store::{Iam, IamGroup, IamUser, Named, SITE, SITE_SYNCED},
};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// When the last sync with the peer went through, and the last error since, if any.
static LAST: Mutex<(Option<i64>, Option<String>)> = Mutex::new((None, None));

/// Users, policies and groups as sent to the peer, and kept as the set both agreed on.
fn wire(iam: &Iam) -> String {
    B64.encode(crate::codec::encode(iam))
}

fn unwire(s: &str) -> Result<Iam, S3Error> {
    let raw = B64.decode(s).map_err(|e| S3Error::invalid_argument(&format!("users, policies and groups: {e}")))?;
    crate::codec::decode(&raw).map_err(|e| S3Error::invalid_argument(&format!("users, policies and groups: {e}")))
}

/// Each user, policy and group as one side changed it since `base`, the set both sites last
/// agreed on; one both changed differently goes to the greater encoding, so both sites pick the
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

/// Merges `theirs` into this site's users, policies and groups, and keeps the result as the set
/// both agree on.
async fn merge_in(st: &State, theirs: &Iam) -> Result<Iam, S3Error> {
    let agreed = st.store.setting(SITE_SYNCED)?;
    let base = agreed.as_deref().map(unwire).transpose()?.unwrap_or_default();
    let ours = st.store.iam()?;
    let merged = merge(&base, &ours, theirs)?;
    let w = wire(&merged);
    if agreed.as_ref() != Some(&w) || wire(&ours) != w {
        st.store.replace_iam(unwire(&w)?, w).await?;
    }
    Ok(merged)
}

/// `PUT /_admin/v1/site/iam` {"iam"}, from the peer: merges its users, policies and groups in
/// and sends back the merge.
pub async fn receive(st: &State, body: &str) -> Result<Value, S3Error> {
    let v: Value = serde_json::from_str(body).map_err(|e| S3Error::invalid_argument(&e.to_string()))?;
    let theirs = unwire(v["iam"].as_str().ok_or_else(|| S3Error::invalid_argument("Expected {\"iam\"}"))?)?;
    Ok(json!({"iam": wire(&merge_in(st, &theirs).await?)}))
}

/// Queues a copy of the latest version of every key in every bucket for `site`; returns how many.
pub async fn resync(st: &State, site: &str) -> Result<u64, S3Error> {
    let mut queued = 0;
    for (bucket, ..) in st.store.list_buckets()? {
        let mut after = String::new();
        loop {
            let batch = st.store.latest_versions(&bucket, &after, 1000)?;
            let Some((last, _)) = batch.last() else { break };
            after = last.clone();
            queued += batch.len() as u64;
            st.store.queue_events(batch.iter().map(|(key, version)| replicate::copy_job(site, &bucket, key, version)).collect()).await?;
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
                    warn!("cannot read the site replication setting: {e:?}");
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

/// Creates `bucket` on the peer, with versioning on; one that is already there is left as it is.
pub async fn create(conn: &mut Conn, bucket: &str) -> Result<(), Error> {
    if let Err(e) = import::body_text(conn.send(Method::PUT, bucket, "", &[], HeaderMap::new(), import::empty()).await?).await
        && !e.to_string().contains("BucketAlreadyOwnedByYou")
    {
        return Err(e);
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
    let ours = st.store.iam().map_err(|e| e.message)?;
    let body = json!({"iam": wire(&ours)});
    if st.store.setting(SITE_SYNCED).map_err(|e| e.message)?.as_deref() != body["iam"].as_str() {
        let reply = import::body_text(conn.send(Method::PUT, PREFIX, "v1/site/iam", &[], HeaderMap::new(), import::full(body.to_string())).await?).await?;
        let theirs = serde_json::from_str::<Value>(&reply)?["iam"].as_str().map(unwire).transpose().map_err(|e| e.message)?.ok_or("the peer sent no users")?;
        merge_in(st, &theirs).await.map_err(|e| e.message)?;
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
}
