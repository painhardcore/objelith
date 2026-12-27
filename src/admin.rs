//! The admin API: users and their access keys, groups, IAM policies, bucket quotas, usage, pools, how an object is stored, the cluster's disks, the
//! event and replication queue, the live request trace, live version changes, the nodes' messages and the metrics, as JSON (metrics as Prometheus text) under `/_admin/v1/`, for the root user only.
//! `objelith admin ...` is its command-line client.

use std::{
    collections::{BTreeMap, HashMap},
    error::Error,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use hyper::{HeaderMap, Method, Response, StatusCode, header};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    auth::{self, Credentials, Payload},
    cluster::{Endpoint, Peer},
    erasure,
    import::{self, Conn, Server},
    notify, policy, replicate,
    settings,
    s3::{Body, S3Error, State, full, iso8601},
    s3::unix_ms,
    site,
    store::{self, AccessKey, BucketChange, Data, Iam, IamGroup, IamUser, VersionRef},
};

/// The first path segment of admin requests: never a bucket name, since buckets have no `_`.
pub const PREFIX: &str = "_admin";

/// Changes to users and policies are checked against all the others before they are stored, one
/// at a time, so a stored set never conflicts.
pub(crate) static CHANGES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn handle(st: &State, method: &Method, path: &str, mut payload: Payload, user: Option<&auth::User>, signed: &auth::Users) -> Result<Response<Body>, S3Error> {
    // For users other than root too: what they may change, so the console offers only that.
    if (method, path) == (&Method::POST, "v1/me/allowed") {
        let Some(me) = user else { return Err(S3Error::access_denied()) };
        return allowed(st, signed, &me.id, &body(&mut payload).await?);
    }
    // And a new secret for the key the request is signed with.
    if (method, path) == (&Method::POST, "v1/me/secret") {
        let Some(me) = user.filter(|u| u.stored) else { return Err(S3Error::access_denied()) };
        let secret = new_secret();
        let key = me.creds.access_key.clone();
        change_stored_user(st, &me.id, |u| {
            match u.keys.iter_mut().find(|k| k.access_key == key) {
                Some(k) => k.secret_key = secret.clone(),
                None => u.secret_key = secret.clone(),
            }
            Ok(())
        })
        .await?;
        return json(json!({"access_key": key, "secret_key": secret}));
    }
    if !user.is_some_and(auth::User::is_root) {
        return Err(S3Error::access_denied());
    }
    let not_found = || S3Error::new(StatusCode::NOT_FOUND, "NotFound", "No such admin API");
    let parts: Vec<&str> = path.strip_prefix("v1/").ok_or_else(not_found)?.split('/').collect();
    match (method.clone(), parts.as_slice()) {
        (Method::GET, ["users"]) => users(st),
        (Method::PUT, ["users", id]) => put_user(st, id, &body(&mut payload).await?).await,
        (Method::DELETE, ["users", id]) => delete_if_allowed(st, delete_user_and_memberships(st, id), |u| u.by_id(id).is_none_or(|u| u.stored), &format!("user {id}")).await,
        (Method::POST, ["users", id, action @ ("disable" | "enable")]) => {
            change_stored_user(st, id, |u| {
                u.disabled = *action == "disable";
                Ok(())
            })
            .await?;
            Ok(Response::new(full("")))
        }
        (Method::POST, ["users", id, "keys"]) => add_key(st, id, &body(&mut payload).await?).await,
        (Method::POST, ["users", id, "secret"]) => {
            let secret = new_secret();
            let user = change_stored_user(st, id, |u| {
                u.secret_key = secret.clone();
                Ok(())
            })
            .await?;
            json(json!({"access_key": user.access_key, "secret_key": secret}))
        }
        (Method::PUT, ["users", id, "rate"]) => {
            let (rate, limits) = rate(&body(&mut payload).await?)?;
            change_stored_user(st, id, |u| {
                (u.rate, u.limits) = (rate, limits);
                Ok(())
            })
            .await
            .map(|_| Response::new(full("")))
        }
        (Method::PUT, ["users", id, "keys", key, "rate"]) => {
            let (rate, limits) = rate(&body(&mut payload).await?)?;
            change_stored_user(st, id, |u| {
                let k = u.keys.iter_mut().find(|k| k.access_key == *key).ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("User {id} has no access key {key}")))?;
                (k.rate, k.limits) = (rate, limits);
                Ok(())
            })
            .await
            .map(|_| Response::new(full("")))
        }
        (Method::DELETE, ["users", id, "keys", key]) => change_stored_user(st, id, |u| {
            let before = u.keys.len();
            u.keys.retain(|k| k.access_key != *key);
            if u.keys.len() == before { Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("User {id} has no access key {key}"))) } else { Ok(()) }
        })
        .await
        .map(|_| Response::new(full(""))),
        (Method::GET, ["groups"]) => json(st.users().groups().iter().map(|g| json!({"name": g.name, "members": g.members, "policies": g.policies})).collect()),
        (Method::PUT, ["groups", name]) => put_group(st, name, &body(&mut payload).await?).await,
        (Method::DELETE, ["groups", name]) => delete_if_allowed(st, async { st.store.delete_group(name).await }, |_| true, &format!("group {name}")).await,
        (Method::GET, ["policies"]) => policies(st),
        (Method::PUT, ["policies", name]) => put_policy(st, name, &body(&mut payload).await?).await,
        (Method::DELETE, ["policies", name]) => {
            let builtin = policy::BUILTIN.iter().any(|(n, _)| n == name);
            delete_if_allowed(st, async { st.store.delete_policy(name).await }, |_| !builtin, &format!("built-in policy {name}")).await
        }
        (Method::GET, ["usage"]) => usage(st),
        (Method::GET, ["encryption"]) => encryption(st).await,
        (Method::GET, ["kms", "keys"]) => {
            let keys = vault(st)?.list().await?;
            json(json!({"keys": keys.into_iter().map(|(name, version)| json!({"name": name, "version": version})).collect::<Vec<_>>()}))
        }
        (Method::POST, ["kms", "keys", name]) => {
            vault(st)?.create(name).await?;
            Ok(Response::new(full("")))
        }
        (Method::POST, ["kms", "keys", name, "rotate"]) => {
            vault(st)?.rotate(name).await?;
            Ok(Response::new(full("")))
        }
        (Method::GET, ["tls"]) => json(crate::acme::status()),
        (Method::POST, ["tls", "renew"]) => {
            crate::acme::renew(true).await.map_err(|e| S3Error::new(if crate::acme::status()["source"] == "acme" { StatusCode::BAD_GATEWAY } else { StatusCode::NOT_IMPLEMENTED }, "TlsRenewal", e))?;
            json(crate::acme::status())
        }
        (Method::GET, ["site"]) => json(site::status(st)?),
        (Method::POST, ["profile", seconds]) => json(profile(seconds).await?),
        (Method::PUT, ["site"]) => put_site(st, Some(&body(&mut payload).await?)).await,
        (Method::DELETE, ["site"]) => put_site(st, None).await,
        (Method::POST, ["site", "resync"]) => {
            let site = st.store.setting(store::SITE)?.ok_or_else(|| bad("Site replication is off"))?;
            json(json!({"queued": site::resync(st, &site).await?}))
        }
        // Every user, policy and group of the peer, twice: about 500 bytes for a plain user.
        (Method::PUT, ["site", "iam"]) => json(site::receive(st, &body_to(&mut payload, 64 << 20).await?).await?),
        (Method::GET, ["inspect", version, bucket, key @ ..]) if !key.is_empty() => inspect(st, version, bucket, &key.join("/")).await,
        (Method::GET, ["pools"]) => pools(st).await,
        (Method::GET, ["cluster"]) => cluster(st).await,
        (Method::POST, ["speedtest"]) => speedtest(st, erasure::SPEED_TEST_BYTES).await,
        (Method::POST, ["speedtest", mib]) => {
            let bytes = mib.parse::<u64>().ok().map(|m| m << 20).filter(|b| (1..=erasure::SPEED_TEST_MAX_BYTES).contains(b));
            speedtest(st, bytes.ok_or_else(|| bad(&format!("Test with 1 to {} MiB", erasure::SPEED_TEST_MAX_BYTES >> 20)))?).await
        }
        (Method::POST, ["restart"]) => {
            crate::restart_soon();
            json(json!({"restarting": true}))
        }
        (Method::POST, ["nodes", node, "restart"]) => {
            peer(st, node)?.restart().await.map_err(node_error)?;
            json(json!({"restarting": true}))
        }
        (Method::GET, ["watch", bucket @ ..]) if bucket.len() <= 1 => Ok(Response::builder().header(header::CONTENT_TYPE, "application/x-ndjson").body(notify::watch(bucket.first().map(|b| b.to_string()))).expect("a valid response")),
        (Method::GET, ["logs"]) => Ok(Response::builder().header(header::CONTENT_TYPE, "application/x-ndjson").body(crate::log::follow_nodes(crate::log::here(None), "/_node/v1/logs", peers(st))).expect("a valid response")),
        (Method::GET, ["trace"]) => Ok(Response::builder().header(header::CONTENT_TYPE, "application/x-ndjson").body(crate::log::follow_nodes(crate::audit::trace_here(), "/_node/v1/trace", peers(st))).expect("a valid response")),
        (Method::GET, ["diagnostics"]) => diagnostics(st, 0).await,
        (Method::GET, ["duplicates", exact @ ..]) if exact.is_empty() || exact == ["exact"] => {
            let (md5s, read) = if exact.is_empty() { Default::default() } else { crate::dupes::md5s(st).await? };
            let (store, hashed) = (st.store.clone(), md5s.len());
            let mut r = tokio::task::spawn_blocking(move || crate::dupes::estimate(&store, 20, &md5s)).await.map_err(|e| S3Error::internal(e.to_string()))??;
            if !exact.is_empty() {
                r["read"] = json!({"versions": hashed, "bytes": read});
            }
            json(r)
        }
        (Method::GET, ["diagnostics", seconds]) => {
            let seconds = seconds.parse::<u64>().ok().filter(|s| (1..=MAX_PROFILE_SECS).contains(s)).ok_or_else(|| bad(&format!("Profile for 1 to {MAX_PROFILE_SECS} seconds")))?;
            diagnostics(st, seconds).await
        }
        (Method::GET, ["metrics"]) => {
            crate::s3::metrics_response(st, true).await
        }
        (Method::GET, ["metrics", "history"]) => json(crate::metrics::graph_lines(&crate::metrics::history())),
        (Method::GET, ["metrics", "history", "all"]) => {
            let peers = peers(st);
            let asks: Vec<_> = peers.iter().cloned().map(|p| tokio::spawn(async move { tokio::time::timeout(Duration::from_secs(2), p.samples()).await })).collect();
            let (mut nodes, mut missing) = (vec![crate::metrics::history()], Vec::new());
            for (p, ask) in peers.iter().zip(asks) {
                match ask.await {
                    Ok(Ok(Ok(samples))) => nodes.push(samples),
                    _ => missing.push(&p.base),
                }
            }
            let mut lines = crate::metrics::graph_lines(&crate::metrics::sum_from_newest(nodes));
            lines["missing"] = json!(missing);
            json(lines)
        }
        (Method::GET, ["nodes", node, "metrics"]) => {
            let text = peer(st, node)?.metrics().await.map_err(node_error)?;
            Ok(Response::builder().header(header::CONTENT_TYPE, "text/plain; version=0.0.4").body(full(text)).expect("a valid response"))
        }
        (Method::GET, ["nodes", node, "metrics", "history"]) => json(crate::metrics::graph_lines(&peer(st, node)?.samples().await.map_err(node_error)?)),
        (Method::POST, ["nodes", node, "profile", seconds]) => {
            let profile = peer(st, node)?.profile_json(seconds).await.map_err(node_error)?;
            Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(profile)).expect("a valid response"))
        }
        (Method::PUT | Method::DELETE, ["pools", tag, "decommission"]) => decommission(st, tag, *method == Method::PUT).await,
        (Method::GET, ["queue"]) => queue(st).await,
        (Method::GET, ["config"]) => config(st),
        (Method::GET, ["connections", "remote", id, "buckets"]) => {
            let server = st.remotes().servers.get(*id).cloned().ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("No remote {id}")))?;
            let names = import::bucket_names(&server).await.map_err(|e| S3Error::new(StatusCode::BAD_GATEWAY, "RemoteError", format!("Cannot list the buckets of remote {id}: {e}")))?;
            json(json!(names))
        }
        (Method::GET, ["settings"]) => json(json!(st.store.settings()?.into_iter().filter(|(n, _)| settings::changeable(n)).collect::<BTreeMap<_, _>>())),
        (Method::PUT, ["settings"]) => import_settings(st, &body(&mut payload).await?).await,
        (Method::PUT, ["settings", name]) => put_general(st, name, Some(&body(&mut payload).await?)).await,
        (Method::DELETE, ["settings", name]) => put_general(st, name, None).await,
        (Method::PUT, ["connections", kind, id]) => put_connection(st, kind, id, Some(&body(&mut payload).await?)).await,
        (Method::DELETE, ["connections", kind, id]) => put_connection(st, kind, id, None).await,
        (Method::POST, ["queue", action @ ("retry" | "drop")]) => {
            #[derive(Deserialize)]
            struct Chosen {
                target: Option<String>,
                number: Option<u64>,
            }
            let body = body(&mut payload).await?;
            let c: Chosen = if body.trim().is_empty() { Chosen { target: None, number: None } } else { serde_json::from_str(&body).map_err(|e| bad(&format!("Expected {{\"target\", \"number\"}}, both optional: {e}")))? };
            if c.target.is_none() && c.number.is_some() {
                return Err(bad("A number needs its target"));
            }
            let n = st.store.unpark_events(c.target, c.number, *action == "retry").await?;
            json(json!({"jobs": n}))
        }
        (Method::GET, ["jobs"]) => json(json!(st.store.jobs()?)),
        (Method::POST, ["jobs"]) => {
            let new: crate::batch::New = serde_json::from_str(&body(&mut payload).await?).map_err(|e| bad(&format!("Expected a batch job: {e}")))?;
            let job = new.job(st, crate::s3::unix_ms()).await?;
            st.store.change_job(&job.id.clone(), crate::batch::Change::Create(Box::new(job.clone()))).await?;
            json(json!(job))
        }
        (Method::GET, ["jobs", id]) => json(json!(st.store.job(id)?.ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchJob", format!("There is no batch job {id}")))?)),
        (Method::POST, ["jobs", id, action @ ("pause" | "resume" | "cancel")]) => {
            let to = match *action {
                "pause" => crate::batch::JobState::Paused,
                "resume" => crate::batch::JobState::Running,
                _ => crate::batch::JobState::Cancelled,
            };
            st.store.change_job(id, crate::batch::Change::State { to, at: crate::s3::unix_ms() }).await?;
            Ok(Response::new(full("")))
        }
        (Method::DELETE, ["jobs", id]) => {
            st.store.change_job(id, crate::batch::Change::Delete).await?;
            Ok(Response::new(full("")))
        }
        (Method::POST, ["buckets", bucket, "inventory", id, "run"]) => {
            let config = st.store.bucket(bucket)?.inventory.iter().find(|c| c.id == *id).cloned().ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchConfiguration", format!("Bucket {bucket} has no inventory configuration {id}")))?;
            json(json!({"manifest": crate::inventory::deliver(st, bucket, &config).await?, "bucket": config.destination}))
        }
        (Method::PUT, ["buckets", bucket, "rate"]) => {
            let (rate, limits) = rate(&body(&mut payload).await?)?;
            st.store.update_bucket(bucket, BucketChange::Limits { rate, limits }).await?;
            Ok(Response::new(full("")))
        }
        (Method::PUT, ["buckets", bucket, "quota"]) => {
            #[derive(Deserialize)]
            struct Quota {
                quota: Option<u64>,
            }
            let q: Quota = serde_json::from_str(&body(&mut payload).await?).map_err(|e| bad(&format!("Expected {{\"quota\": bytes or null}}: {e}")))?;
            st.store.update_bucket(bucket, BucketChange::Quota(q.quota)).await?;
            Ok(Response::new(full("")))
        }
        _ => Err(not_found()),
    }
}

async fn body(payload: &mut Payload) -> Result<String, S3Error> {
    body_to(payload, 64 << 10).await
}

async fn body_to(payload: &mut Payload, limit: usize) -> Result<String, S3Error> {
    String::from_utf8(payload.read_all(limit).await?).map_err(|_| bad("The body must be UTF-8 JSON"))
}

fn bad(msg: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", msg)
}

fn json(v: Value) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(v.to_string()))?)
}

/// Whether the server secret that SSE-S3 and SSE-KMS keys derive from is set, and a test that
/// wraps and unwraps a data key with it; the buckets that encrypt by default; and the versions
/// and bytes under each encryption and key.
async fn encryption(st: &State) -> Result<Response<Body>, S3Error> {
    let store = st.store.clone();
    let (defaults, versions) = tokio::task::spawn_blocking(move || store.encryption_usage()).await??;
    let mode = |m: &crate::sse::Mode| match m {
        crate::sse::Mode::S3 => json!({"encryption": "SSE-S3", "key": null}),
        crate::sse::Mode::Kms(id) => json!({"encryption": "SSE-KMS", "key": id}),
        crate::sse::Mode::Customer => json!({"encryption": "SSE-C", "key": null}),
    };
    let configured = st.keys.configured();
    let test = match configured {
        true => Some(st.keys.self_test().await.err().map(|e| e.message)),
        false => None,
    };
    json(json!({
        "configured": configured,
        "kms": st.keys.vault().map_or(if configured { "secret" } else { "none" }, |_| "vault"),
        "endpoint": st.keys.vault().map(|v| v.endpoint()),
        "test": test.map(|t| t.unwrap_or_else(|| "ok".to_owned())),
        "buckets": defaults.iter().map(|(b, m)| { let mut v = mode(m); v["bucket"] = json!(b); v }).collect::<Vec<_>>(),
        "versions": versions.iter().map(|((e, k), (n, bytes))| json!({"encryption": e, "key": k, "versions": n, "bytes": bytes})).collect::<Vec<_>>(),
    }))
}

fn vault(st: &State) -> Result<&crate::kms::Vault, S3Error> {
    st.keys.vault().ok_or_else(|| {
        let why = if st.keys.configured() { "Keys derived from OBJELITH_KMS_SECRET need no creating: any key id works" } else { "No KMS is configured" };
        S3Error::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", format!("{why}. Set OBJELITH_KMS_VAULT_ENDPOINT to keep keys in HashiCorp Vault."))
    })
}

/// One version of an object, the newest for `latest`, as stored: its metadata record and, for a
/// body in blobs, where each shard is and whether it is intact, which reads the whole body.
async fn inspect(st: &State, version: &str, bucket: &str, key: &str) -> Result<Response<Body>, S3Error> {
    let version = match version {
        "latest" => None,
        v => Some(VersionRef::parse(v).ok_or_else(|| bad(&format!("{v} is not a version id")))?),
    };
    let (meta, _, _) = st.store.get(bucket, key, version, false)?;
    let (disks, blobs) = (st.store.disks.clone(), meta.blobs().to_vec());
    let checked = tokio::task::spawn_blocking(move || {
        blobs.iter().map(|b| Ok(json!({"id": format!("{:032x}", b.id), "len": b.len, "stored": b.stored, "compressed": b.compressed, "shards": disks.inspect(b.id, b.stored)?}))).collect::<std::io::Result<Vec<_>>>()
    })
    .await??;
    let stored_in = match &meta.data {
        Data::Segment(_) => "segment",
        Data::Blobs(_) => "blobs",
        Data::Remote(_) => "remote tier",
    };
    // Blob ids are 128 bits, more than a JSON number holds: the record names them in hex.
    let mut record = (*meta).clone();
    if let Data::Blobs(b) = &mut record.data {
        b.clear();
    }
    let mut record = serde_json::to_value(&record).map_err(|e| S3Error::internal(format!("Cannot encode the record: {e}")))?;
    if !meta.blobs().is_empty() {
        record["data"] = json!({"Blobs": meta.blobs().iter().map(|b| format!("{:032x}", b.id)).collect::<Vec<_>>()});
    }
    json(json!({"bucket": bucket, "key": key, "version_id": meta.version_id(), "stored_in": stored_in, "blobs": checked, "record": record}))
}

/// Each pool: its disks, shards, free space and size (in blob bytes: the smallest of its online
/// disks, times its data shards), whether it is being emptied, what it holds, and for one being
/// emptied, "ready" once it can leave the endpoint list, or why it cannot yet.
async fn pools(st: &State) -> Result<Response<Body>, S3Error> {
    let disks = &st.store.disks;
    let draining = st.store.draining()?;
    let usage = {
        type Usage = Arc<HashMap<u16, (u64, u64)>>;
        static SHARED_SCAN: tokio::sync::Mutex<Option<(std::time::Instant, Usage)>> = tokio::sync::Mutex::const_new(None);
        const SHARED_FOR: Duration = Duration::from_secs(4);
        let mut last = SHARED_SCAN.lock().await;
        match &*last {
            Some((at, usage)) if at.elapsed() < SHARED_FOR => usage.clone(),
            _ => {
                let store = st.store.clone();
                let usage = Arc::new(tokio::task::spawn_blocking(move || store.pool_usage()).await??);
                *last = Some((std::time::Instant::now(), usage.clone()));
                usage
            }
        }
    };
    let mut removal = HashMap::new();
    for &tag in &draining {
        let blobs = usage.get(&tag).map_or(0, |u| u.0);
        let why = if st.pools_whose_removal_changes_voters.contains(&tag) {
            "without it, other nodes would vote in Raft or be numbered differently, which a start refuses".to_owned()
        } else if blobs > 0 {
            format!("{blobs} blobs are left to move")
        } else {
            let disks = disks.clone();
            let checked = tokio::task::spawn_blocking(move || Ok::<_, std::io::Error>((disks.pool_holds_shards(tag)?, disks.pool_keeps_raft(tag)?.map(|e| e.to_string())))).await?;
            match checked {
                Ok((false, None)) => "ready".to_owned(),
                Ok((false, Some(disk))) => format!("{disk} keeps its node's Raft state: restart that node with this pool still listed, and the state moves to another pool's disk"),
                Ok((true, _)) => "shard files remain on its disks: writes that chose it before every node knew it was draining may still be landing".to_owned(),
                Err(e) => format!("not every disk answered: {e}"),
            }
        };
        removal.insert(tag, why);
    }
    json(
        disks
            .pools
            .iter()
            .map(|p| {
                let (blobs, bytes) = usage.get(&p.tag).copied().unwrap_or_default();
                json!({
                    "pool": format!("{:04x}", p.tag),
                    "disks": p.disks().map(|d| disks.endpoints[d].to_string()).collect::<Vec<_>>(),
                    "online": p.disks().filter(|&d| disks.is_online(d)).count(),
                    "data_shards": p.data,
                    "parity_shards": p.parity,
                    "free_bytes": disks.pool_free(p),
                    "total_bytes": disks.pool_total(p),
                    "decommissioning": draining.contains(&p.tag),
                    "removal": removal.get(&p.tag),
                    "blobs": blobs,
                    "blob_bytes": bytes,
                })
            })
            .collect(),
    )
}

pub async fn profile(seconds: &str) -> Result<Value, S3Error> {
    let seconds = seconds.parse::<u64>().ok().filter(|s| (1..=MAX_PROFILE_SECS).contains(s)).ok_or_else(|| bad(&format!("Profile for 1 to {MAX_PROFILE_SECS} seconds")))?;
    tokio::task::spawn_blocking(move || crate::profile::record(seconds)).await.map_err(|e| S3Error::internal(e.to_string()))?
}

fn peer(st: &State, host_port: &str) -> Result<Arc<Peer>, S3Error> {
    peers(st).into_iter().find(|p| p.host_port() == host_port).ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchNode", format!("{host_port} is not another node of this cluster")))
}

fn node_error(e: std::io::Error) -> S3Error {
    S3Error::new(StatusCode::BAD_GATEWAY, "NodeError", e.to_string())
}

/// The other nodes with disks in the set.
fn peers(st: &State) -> Vec<Arc<Peer>> {
    let mut peers: Vec<Arc<Peer>> = Vec::new();
    for e in &st.store.disks.endpoints {
        if let Endpoint::Remote { node, .. } = e
            && !peers.iter().any(|p| Arc::ptr_eq(p, node))
        {
            peers.push(node.clone());
        }
    }
    peers
}

async fn diagnostics(st: &State, profile_secs: u64) -> Result<Response<Body>, S3Error> {
    let taken = unix_ms();
    let profiling = (profile_secs > 0).then(|| tokio::task::spawn_blocking(move || crate::profile::record(profile_secs)));
    let mut reports = tokio::task::JoinSet::new();
    for peer in peers(st) {
        reports.spawn(async move {
            let report = tokio::time::timeout(Duration::from_secs(10), peer.diag()).await.unwrap_or_else(|_| Err(std::io::Error::other("no answer in 10 seconds")));
            (peer.base.clone(), report.map_err(|e| e.to_string()).and_then(|b| serde_json::from_slice::<Value>(&b).map_err(|e| e.to_string())))
        });
    }
    let mut zip = crate::diag::Zip::new(taken);
    let site = site::status(st).map(|v| Response::new(full(v.to_string())));
    let views = [
        ("cluster.json", cluster(st).await),
        ("pools.json", pools(st).await),
        ("config.json", config(st)),
        ("queue.json", queue(st).await),
        ("usage.json", usage(st)),
        ("encryption.json", encryption(st).await),
        ("site.json", site),
        ("metrics.txt", crate::s3::metrics_response(st, true).await),
        ("health-write.json", Ok(crate::s3::health(st, true))),
        ("health-read.json", Ok(crate::s3::health(st, false))),
    ];
    let mut files = Vec::new();
    for (name, res) in views {
        let data = match res {
            Ok(r) => http_body_util::BodyExt::collect(r.into_body()).await.map(|b| b.to_bytes().to_vec()).unwrap_or_else(|e| format!("reading it failed: {e}").into_bytes()),
            Err(e) => json!({"error": e.code, "message": e.message}).to_string().into_bytes(),
        };
        zip.add(name, crate::diag::without_userinfo(&String::from_utf8_lossy(&data)).as_bytes());
        files.push(name.to_owned());
    }
    let local: Vec<_> = st.store.disks.endpoints.iter().filter_map(|e| if let Endpoint::Local(p) = e { Some(p.clone()) } else { None }).collect();
    let mut nodes = vec![("this-node".to_owned(), Ok(crate::diag::node(&local)))];
    while let Some(done) = reports.join_next().await {
        nodes.push(done.map_err(|e| S3Error::internal(e.to_string()))?);
    }
    for (node, report) in &nodes {
        let dir = format!("nodes/{}", node.trim_start_matches("https://").trim_start_matches("http://").replace([':', '/'], "-"));
        let mut add = |name: &str, data: Vec<u8>| {
            zip.add(&format!("{dir}/{name}"), crate::diag::without_userinfo(&String::from_utf8_lossy(&data)).as_bytes());
            files.push(format!("{dir}/{name}"));
        };
        match report {
            Ok(r) => {
                add("system.json", serde_json::to_vec_pretty(&json!({"system": r["system"], "disks": r["disks"], "environment": r["environment"]})).expect("JSON values serialize"));
                add("logs.jsonl", r["logs"].as_array().into_iter().flatten().map(|l| format!("{l}\n")).collect::<String>().into_bytes());
                add("history.json", r["history"].to_string().into_bytes());
            }
            Err(e) => add("error.txt", format!("{e}\n").into_bytes()),
        }
    }
    if let Some(p) = profiling {
        match p.await.map_err(|e| S3Error::internal(e.to_string()))? {
            Ok(mut p) => {
                if let Some(svg) = p.as_object_mut().and_then(|o| o.remove("flamegraph")).and_then(|s| s.as_str().map(str::to_owned)) {
                    zip.add("profile.svg", svg.as_bytes());
                    files.push("profile.svg".into());
                }
                zip.add("profile.json", p.to_string().as_bytes());
            }
            Err(e) => zip.add("profile.json", json!({"error": e.code, "message": e.message}).to_string().as_bytes()),
        }
        files.push("profile.json".into());
    }
    let summary = json!({
        "taken": iso8601(taken),
        "version": env!("CARGO_PKG_VERSION"),
        "answered_by": "this-node",
        "nodes": nodes.iter().map(|(n, r)| json!({"node": n, "reported": r.is_ok()})).collect::<Vec<_>>(),
        "profile_seconds": (profile_secs > 0).then_some(profile_secs),
        "files": files,
        "hidden": "Secret keys, passwords, tokens, and the user and password in URLs",
    });
    zip.add("summary.json", &serde_json::to_vec_pretty(&summary).expect("JSON values serialize"));
    let name = format!("objelith-diagnostics-{}.zip", iso8601(taken)[..19].replace(':', ""));
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/zip")
        .header(header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}\""))
        .body(full(zip.finish()))
        .expect("a valid response"))
}

async fn cluster(st: &State) -> Result<Response<Body>, S3Error> {
    let disks = &st.store.disks;
    let asks: Vec<_> = (0..disks.endpoints.len())
        .map(|d| {
            let disks = disks.clone();
            disks.is_online(d).then(|| {
                tokio::spawn(async move {
                    tokio::time::timeout(Duration::from_secs(2), erasure::disk_space(&disks.endpoints[d])).await.unwrap_or_else(|_| Err(std::io::Error::other("no answer within 2 s")))
                })
            })
        })
        .collect();
    let peers = peers(st);
    let statuses: Vec<_> = peers.iter().cloned().map(|p| tokio::spawn(async move { tokio::time::timeout(Duration::from_secs(2), p.status()).await })).collect();
    let mut out = Vec::new();
    for ((d, e), ask) in disks.endpoints.iter().enumerate().zip(asks) {
        let space = match ask {
            Some(t) => Some(t.await.map_err(std::io::Error::other).and_then(|r| r)),
            None => None,
        };
        let node = match e {
            Endpoint::Local(_) => None,
            Endpoint::Remote { node, .. } => Some(node.base.clone()),
        };
        let pool = disks.pools.iter().find(|p| p.disks().contains(&d)).map(|p| format!("{:04x}", p.tag));
        out.push(json!({
            "disk": e.to_string(),
            "node": node,
            "pool": pool,
            // Online only if it answered just now, not merely if it was online at the last check.
            "online": matches!(space, Some(Ok(_))),
            "free_bytes": space.as_ref().and_then(|s| s.as_ref().ok()).map(|s| s.0),
            "total_bytes": space.as_ref().and_then(|s| s.as_ref().ok()).and_then(|s| s.1),
            "error": space.as_ref().and_then(|s| s.as_ref().err()).map(ToString::to_string),
        }));
    }
    let mut nodes = Vec::new();
    for (p, status) in peers.iter().zip(statuses) {
        let status = status.await.ok().and_then(|s| s.ok()?.ok());
        nodes.push(json!({"node": p.base, "reachable": p.reachable.load(Ordering::Relaxed), "leader": p.leads.load(Ordering::Relaxed), "status": status}));
    }
    // `null` when this node leads (see `leads`), or while no leader is known.
    let leader = peers.iter().find(|p| p.leads.load(Ordering::Relaxed)).map(|p| &p.base);
    json(json!({"leads": st.store.leads(), "leader": leader, "status": crate::cluster::status(), "nodes": nodes, "disks": out}))
}

/// Each online disk's write and read speed over a file of `bytes`, in bytes a second, testing
/// one disk at a time so disks sharing a device or a node's network do not slow each other's
/// numbers. The JSON array goes out a disk at a time, so a long test keeps its connection.
async fn speedtest(st: &State, bytes: u64) -> Result<Response<Body>, S3Error> {
    static RUNNING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    // Clears RUNNING however the test ends.
    struct Running;
    impl Drop for Running {
        fn drop(&mut self) {
            RUNNING.store(false, Ordering::Release);
        }
    }
    if RUNNING.swap(true, Ordering::AcqRel) {
        return Err(S3Error::new(StatusCode::CONFLICT, "SpeedTestRunning", "A disk speed test is already running on this node"));
    }
    let running = Running;
    let disks = st.store.disks.clone();
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    // Spawned, so a test the client leaves still finishes before another may start. A failed
    // send only says the client left.
    tokio::spawn(async move {
        let _running = running;
        for (d, e) in disks.endpoints.iter().enumerate() {
            let r = match disks.is_online(d) {
                true => erasure::disk_speed(e, bytes).await.map_err(|e| e.to_string()),
                false => Err("offline".to_owned()),
            };
            let v = json!({
                "disk": e.to_string(),
                "write_bps": r.as_ref().ok().map(|r| r.0),
                "read_bps": r.as_ref().ok().map(|r| r.1),
                "error": r.err(),
            });
            drop(tx.send(Ok(format!("{}{v}", if d == 0 { "[" } else { "," }).into())).await);
        }
        drop(tx.send(Ok(if disks.endpoints.is_empty() { "[]" } else { "]" }.into())).await);
    });
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(crate::s3::channel_body(rx))?)
}

/// Starts or stops emptying a pool; one pool always takes new blobs.
async fn decommission(st: &State, tag: &str, on: bool) -> Result<Response<Body>, S3Error> {
    let pools = &st.store.disks.pools;
    let tag = u16::from_str_radix(tag, 16).ok().filter(|t| pools.iter().any(|p| p.tag == *t)).ok_or_else(|| bad(&format!("No pool {tag}; see GET pools")))?;
    st.store.drain(tag, on).await?;
    Ok(Response::new(full("")))
}

/// This node's settings, secrets left out: those it was started with and those added through the
/// admin API. With the event targets, remote servers and tiers they configure, by the names bucket
/// configurations use, and where each comes from: "environment" or "admin".
fn config(st: &State) -> Result<Response<Body>, S3Error> {
    let c = st.connections();
    let hide = |k: &str, v: &str| if settings::secret(k) { "(set)".to_owned() } else { v.to_owned() };
    let env: BTreeMap<String, String> = std::env::vars().filter(|(k, _)| k.starts_with("OBJELITH_")).collect();
    let mut listed: Vec<Value> = env.iter().map(|(k, v)| json!({"name": k, "value": hide(k, v), "from": "environment"})).collect();
    listed.extend(c.vars.iter().filter(|(k, _)| !env.contains_key(*k) && ![store::SITE_SYNCED, store::PAST_1_0_2].contains(&k.as_str())).map(|(k, v)| json!({"name": k, "value": hide(k, v), "from": "admin"})));
    listed.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let from = |kind: &str, id: &str| {
        let (_, name) = settings::fields(kind, id).expect("a known kind").swap_remove(0);
        if env.contains_key(&name) { "environment" } else { "admin" }
    };
    let targets: Vec<Value> = c
        .targets
        .0
        .iter()
        .map(|(arn, t)| {
            let id = arn.strip_prefix("arn:objelith:sqs::").and_then(|r| r.rsplit_once(':')).map_or("", |(id, _)| id);
            match t {
                notify::Target::Webhook(h) => json!({"arn": arn, "id": id, "kind": "webhook", "where": h.uri.to_string(), "from": from("webhook", id)}),
                notify::Target::Kafka(crate::kafka::Config { brokers, topic, .. }) => json!({"arn": arn, "id": id, "kind": "kafka", "where": format!("{} topic {topic}", brokers.join(",")), "from": from("kafka", id)}),
                notify::Target::Nats { address, subject, .. } => json!({"arn": arn, "id": id, "kind": "nats", "where": format!("{address} subject {subject}"), "from": from("nats", id)}),
                notify::Target::Broker(b) => json!({"arn": arn, "id": id, "kind": b.kind(), "where": b.place(), "from": from(b.kind(), id)}),
            }
        })
        .collect();
    let remotes: Vec<Value> = c.remotes.servers.iter().map(|(id, s)| json!({"id": id, "arn": format!("arn:objelith:s3::{id}"), "host": s.host(), "from": from("remote", id)})).collect();
    let tiers: Vec<Value> = c.remotes.tiers.iter().map(|(class, (remote, bucket))| json!({"class": class, "remote": remote, "bucket": bucket, "from": from("tier", class)})).collect();
    json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "started": iso8601(*crate::STARTED_UNIX_MS),
        "settings": listed,
        "targets": targets,
        "remotes": remotes,
        "tiers": tiers,
        "general": settings::GENERAL.iter().map(|g| {
            let (value, from) = match (env.get(g.name), c.vars.get(g.name)) {
                (Some(v), _) => (Some(hide(g.name, v)), "environment"),
                (None, Some(v)) => (Some(hide(g.name, v)), "admin"),
                (None, None) => (None, "default"),
            };
            json!({"name": g.name, "about": g.about, "default": g.default, "live": g.live, "number": g.number, "secret": settings::secret(g.name), "value": value, "from": from})
        }).collect::<Vec<_>>(),
    }))
}

/// Turns site replication on to the remote in `body` {"remote"}, and queues a copy of every
/// object for it, or turns it off.
async fn put_site(st: &State, body: Option<&str>) -> Result<Response<Body>, S3Error> {
    let guard = CHANGES.lock().await;
    let Some(b) = body else {
        st.store.put_settings(Vec::new(), vec![store::SITE.into(), store::SITE_SYNCED.into()]).await?;
        return json(json!({"site": null}));
    };
    #[derive(Deserialize)]
    struct Site {
        remote: String,
    }
    let Site { remote } = serde_json::from_str(b).map_err(|e| bad(&format!("Expected {{\"remote\"}}: {e}")))?;
    if !st.remotes().servers.contains_key(&remote) {
        return Err(bad(&format!("No remote {remote}: add it first")));
    }
    st.store.put_settings(vec![(store::SITE.into(), remote.clone())], vec![store::SITE_SYNCED.into()]).await?;
    drop(guard);
    json(json!({"site": remote, "queued": site::resync(st, &remote).await?}))
}

/// Sets (`body` {"value"}) or clears a general setting. One the environment sets can't be changed.
async fn put_general(st: &State, name: &str, body: Option<&str>) -> Result<Response<Body>, S3Error> {
    let g = settings::GENERAL.iter().find(|g| g.name == name).ok_or_else(|| bad(&format!("{name} is not a setting the admin API changes; those are {}", settings::GENERAL.iter().map(|g| g.name).collect::<Vec<_>>().join(", "))))?;
    if std::env::var(name).is_ok() {
        return Err(S3Error::new(StatusCode::CONFLICT, "SetAtStartup", format!("The environment sets {name}: change it there")));
    }
    let value = match body {
        None => None,
        Some(b) => {
            #[derive(Deserialize)]
            struct Value {
                value: String,
            }
            let v: Value = serde_json::from_str(b).map_err(|e| bad(&format!("Expected {{\"value\"}}: {e}")))?;
            let v = v.value.trim().to_owned();
            if v.is_empty() {
                return Err(bad("An empty value: remove the setting instead, to use the default"));
            }
            Some(v)
        }
    };
    let _guard = CHANGES.lock().await;
    let mut vars = st.store.settings()?;
    match &value {
        Some(v) => vars.insert(name.to_owned(), v.clone()),
        None => vars.remove(name),
    };
    settings::Connections::parse(vars).map_err(|e| bad(&e))?;
    let (set, remove) = match value {
        Some(v) => (vec![(name.to_owned(), v)], Vec::new()),
        None => (Vec::new(), vec![name.to_owned()]),
    };
    st.store.put_settings(set, remove).await?;
    json(json!({"name": name, "live": g.live}))
}

/// Adds or changes (`fields` given) or removes a remote, tier or event target, as the settings
/// its `fields` stand for. A change keeps the fields it leaves out, so secrets need not be sent
/// again, and clears those sent empty. One the environment configures can't be changed here.
async fn put_connection(st: &State, kind: &str, id: &str, fields: Option<&str>) -> Result<Response<Body>, S3Error> {
    let names = settings::fields(kind, id).ok_or_else(|| bad("The kinds are remote, tier, webhook, kafka, nats, mqtt, redis, postgres and amqp"))?;
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
        return Err(bad("Ids are 1-64 letters, digits and _"));
    }
    let given: BTreeMap<String, String> = match fields {
        Some(b) => serde_json::from_str(b).map_err(|e| bad(&format!("Expected {{\"field\": \"value\"}}: {e}")))?,
        None => BTreeMap::new(),
    };
    if let Some(f) = given.keys().find(|f| !names.iter().any(|(n, _)| n == f)) {
        let known: Vec<&str> = names.iter().map(|(n, _)| *n).collect();
        return Err(bad(&format!("A {kind} has no field {f}; its fields are {}", known.join(", "))));
    }
    let set: Vec<(String, String)> = names.iter().filter_map(|(f, name)| given.get(*f).filter(|v| !v.is_empty()).map(|v| (name.clone(), v.clone()))).collect();
    let remove: Vec<String> = names.iter().filter(|(f, _)| fields.is_none() || given.contains_key(*f)).map(|(_, name)| name.clone()).collect();
    let _guard = CHANGES.lock().await;
    if names.iter().any(|(_, n)| std::env::var_os(n).is_some()) {
        return Err(S3Error::new(StatusCode::CONFLICT, "Conflict", format!("The {kind} {id} is set by the environment, not through the admin API")));
    }
    let mut next = st.store.settings()?;
    if fields.is_none() && !remove.iter().any(|n| next.contains_key(n)) {
        return Err(S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("No {kind} {id} was added through the admin API")));
    }
    next.retain(|n, _| !remove.contains(n));
    next.extend(set.iter().cloned());
    settings::Connections::parse(next).map_err(|e| bad(&e))?;
    st.store.put_settings(set, remove).await?;
    Ok(Response::new(full("")))
}

/// Replaces the general settings, remotes, tiers and event targets added through the admin API
/// with `body`'s, a `GET settings` export: those it leaves out are removed. Site replication is
/// kept, as it names this cluster's own peer.
async fn import_settings(st: &State, body: &str) -> Result<Response<Body>, S3Error> {
    let given: BTreeMap<String, String> = serde_json::from_str(body).map_err(|e| bad(&format!("Expected {{\"NAME\": \"value\"}}, as GET settings gives: {e}")))?;
    if let Some(n) = given.keys().find(|n| !settings::changeable(n)) {
        return Err(bad(&format!("{n} is not a setting the admin API changes")));
    }
    if let Some((n, _)) = given.iter().find(|(_, v)| v.trim().is_empty()) {
        return Err(bad(&format!("{n} is empty: leave it out instead")));
    }
    let set_here: Vec<&str> = given.keys().filter(|n| std::env::var_os(n).is_some()).map(String::as_str).collect();
    if !set_here.is_empty() {
        return Err(S3Error::new(StatusCode::CONFLICT, "SetAtStartup", format!("The environment sets {}: leave them out of the file", set_here.join(", "))));
    }
    let _guard = CHANGES.lock().await;
    let mut next = st.store.settings()?;
    let remove: Vec<String> = next.keys().filter(|n| settings::changeable(n) && !given.contains_key(*n)).cloned().collect();
    next.retain(|n, _| !remove.contains(n));
    next.extend(given.clone());
    settings::Connections::parse(next).map_err(|e| bad(&e))?;
    st.store.put_settings(given.into_iter().collect(), remove).await?;
    Ok(Response::new(full("")))
}

fn allowed(st: &State, users: &auth::Users, user: &str, body: &str) -> Result<Response<Body>, S3Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Ask {
        bucket: Option<String>,
        #[serde(default)]
        prefix: String,
    }
    let ask: Ask = serde_json::from_str(body).map_err(|e| bad(&e.to_string()))?;
    if ask.prefix.len() > 1024 {
        return Err(bad("prefix is longer than a key may be"));
    }
    let meta = ask.bucket.as_ref().map(|b| st.store.bucket(b)).transpose()?;
    let bucket = ask.bucket.as_deref().zip(meta.as_deref());
    json(json!(crate::s3::may(bucket, users, user, &ask.prefix)))
}

async fn queue(st: &State) -> Result<Response<Body>, S3Error> {
    let store = st.store.clone();
    let (waiting, parked, first) = tokio::task::spawn_blocking(move || store.queue_status(1000)).await??;
    let jobs: Vec<Value> = first
        .into_iter()
        .map(|(target, number, p)| {
            let key = if replicate::is_queue(&target) { replicate::job_key(&p.record) } else { notify::record_key(&p.record) };
            json!({"target": target, "number": number, "key": key, "attempts": p.attempts, "error": p.error, "parked": iso8601(p.at)})
        })
        .collect();
    // Only the leader delivers, so the reasons are on whichever node that is.
    let asks: Vec<_> = peers(st).into_iter().map(|p| tokio::spawn(async move { tokio::time::timeout(Duration::from_secs(2), p.queue_errors()).await })).collect();
    let mut errors = notify::errors(&st.store);
    for ask in asks {
        // A node that does not answer is not delivering for long; the queue shows without it.
        if let Ok(Ok(Ok(theirs))) = ask.await {
            errors.extend(theirs);
        }
    }
    errors.retain(|target, _| waiting.contains_key(target));
    json(json!({"waiting": waiting, "parked": parked, "jobs": jobs, "errors": errors}))
}

fn users(st: &State) -> Result<Response<Body>, S3Error> {
    let users = st.users();
    let stored = st.store.iam()?.users;
    // Secrets are never shown.
    let list = users.all().iter().map(|u| {
        let groups: Vec<&str> = users.groups().iter().filter(|g| g.members.contains(&u.id)).map(|g| g.name.as_str()).collect();
        let keys: Vec<Value> = stored.iter().filter(|s| s.id == u.id).flat_map(|s| &s.keys).map(|k| json!({"access_key": k.access_key, "name": k.name, "created": iso8601(k.created), "expires": k.expires.map(iso8601), "policies": k.policies, "rate": k.rate, "limits": k.limits})).collect();
        json!({"id": u.id, "email": u.email, "access_key": u.creds.access_key, "policies": u.policies, "groups": groups, "keys": keys, "from": if u.stored { "admin" } else { "startup" }, "disabled": u.disabled, "rate": u.rate, "limits": u.limits})
    });
    json(list.collect())
}

/// Checks `stored` against the startup users and stores what it changed, one change at a time.
async fn store_checked(st: &State, stored: Iam, apply: impl Future<Output = Result<(), S3Error>>) -> Result<(), S3Error> {
    st.users().with_stored(stored).map_err(|e| bad(&e))?;
    apply.await?;
    st.reload_users()
}

/// Applies `change` to a user added through the admin API, and stores it.
async fn change_stored_user(st: &State, id: &str, change: impl FnOnce(&mut IamUser) -> Result<(), S3Error>) -> Result<IamUser, S3Error> {
    let _guard = CHANGES.lock().await;
    let mut stored = st.store.iam()?;
    let user = stored.users.iter_mut().find(|u| u.id == id).ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("No user {id} added through the admin API")))?;
    change(user)?;
    let user = user.clone();
    store_checked(st, stored, st.store.put_user(user.clone())).await?;
    Ok(user)
}

/// Rate limits: `{"rate": requests per second, "reads": .., "writes": .., "lists": ..,
/// "deletes": .., "read_bytes": bytes per second, "write_bytes": ..}`, each optional, null or
/// left out for none.
fn rate(body: &str) -> Result<(Option<u32>, crate::rate::Limits), S3Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Rate {
        #[serde(default)]
        rate: Option<u32>,
        #[serde(flatten)]
        limits: crate::rate::Limits,
    }
    let r: Rate = serde_json::from_str(body).map_err(|e| bad(&format!("Expected {{\"rate\", \"reads\", \"writes\", \"lists\", \"deletes\": requests per second, \"read_bytes\", \"write_bytes\": bytes per second; each optional or null}}: {e}")))?;
    let l = r.limits;
    if [r.rate, l.reads, l.writes, l.lists, l.deletes].contains(&Some(0)) || [l.read_bytes, l.write_bytes].contains(&Some(0)) {
        return Err(bad("A rate limit must be at least 1 a second"));
    }
    Ok((r.rate, l))
}

/// A secret key: 40 random hex digits.
fn new_secret() -> String {
    let hex = || uuid::Uuid::new_v4().simple().to_string();
    format!("{}{}", hex(), &hex()[..8])
}

/// Adds an access key, made here, to a user; its secret is shown only in this answer.
async fn add_key(st: &State, id: &str, body: &str) -> Result<Response<Body>, S3Error> {
    #[derive(Deserialize, Default)]
    struct KeyBody {
        #[serde(default)]
        name: String,
        /// Days until it stops working; none for never.
        days: Option<u32>,
        /// Some of the user's policies, the only ones that apply to the key; none for all.
        policies: Option<Vec<String>>,
    }
    let b: KeyBody = if body.trim().is_empty() { KeyBody::default() } else { serde_json::from_str(body).map_err(|e| bad(&format!("Expected {{\"name\", \"days\", \"policies\"}}: {e}")))? };
    if b.name.len() > 128 {
        return Err(bad("Key names are at most 128 characters"));
    }
    if b.days.is_some_and(|d| d == 0 || d > 3650) {
        return Err(bad("A key lasts 1 to 3650 days"));
    }
    if let Some(limit) = &b.policies {
        let users = st.users();
        let u = users.by_id(id).ok_or_else(|| S3Error::new(StatusCode::NOT_FOUND, "NoSuchEntity", format!("No user {id}")))?;
        let has: Vec<&String> = users.policy_names(u).collect();
        if limit.is_empty() {
            return Err(bad("A limited key needs at least one of its user's policies"));
        }
        if let Some(p) = limit.iter().find(|p| !has.contains(p)) {
            return Err(bad(&format!("A key can only be limited to its user's policies, own or from groups, and {id} has no {p}")));
        }
    }
    let created = unix_ms();
    let expires = b.days.map(|d| created + i64::from(d) * 86_400_000);
    let key = AccessKey { access_key: format!("OK{}", &uuid::Uuid::new_v4().simple().to_string()[..18]).to_uppercase(), secret_key: new_secret(), name: b.name, created, expires, policies: b.policies, rate: None, limits: Default::default() };
    let made = key.clone();
    change_stored_user(st, id, |u| {
        u.keys.push(made);
        Ok(())
    })
    .await?;
    json(json!({"access_key": key.access_key, "secret_key": key.secret_key, "name": key.name, "created": iso8601(key.created), "expires": key.expires.map(iso8601), "policies": key.policies}))
}

async fn put_group(st: &State, name: &str, body: &str) -> Result<Response<Body>, S3Error> {
    #[derive(Deserialize)]
    struct GroupBody {
        #[serde(default)]
        members: Vec<String>,
        #[serde(default)]
        policies: Vec<String>,
    }
    let b: GroupBody = serde_json::from_str(body).map_err(|e| bad(&format!("Expected {{\"members\", \"policies\"}}: {e}")))?;
    if name.is_empty() || name.len() > 128 || !name.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)) {
        return Err(bad("Group names are 1-128 letters, digits and . _ -"));
    }
    let _guard = CHANGES.lock().await;
    let users = st.users();
    if let Some(m) = b.members.iter().find(|m| users.by_id(m).is_none_or(auth::User::is_root)) {
        return Err(bad(&format!("{m} is not a user that can join a group")));
    }
    let group = IamGroup { name: name.to_owned(), members: b.members, policies: b.policies };
    let mut stored = st.store.iam()?;
    stored.groups.retain(|g| g.name != name);
    stored.groups.push(group.clone());
    store_checked(st, stored, st.store.put_group(group)).await?;
    Ok(Response::new(full("")))
}

#[derive(Deserialize)]
struct UserBody {
    access_key: Option<String>,
    secret_key: Option<String>,
    email: Option<String>,
    policies: Option<Vec<String>>,
    /// Only adds: refuses an id that exists.
    #[serde(default)]
    create: bool,
}

async fn delete_user_and_memberships(st: &State, id: &str) -> Result<(), S3Error> {
    st.store.delete_user(id).await?;
    for mut g in st.store.iam()?.groups {
        if g.members.iter().any(|m| m == id) {
            g.members.retain(|m| m != id);
            st.store.put_group(g).await?;
        }
    }
    Ok(())
}

/// Adds or changes a user. A change keeps the keys, email and policies it doesn't send.
async fn put_user(st: &State, id: &str, body: &str) -> Result<Response<Body>, S3Error> {
    let b: UserBody = serde_json::from_str(body).map_err(|e| bad(&format!("Expected {{\"access_key\", \"secret_key\", \"email\", \"policies\", \"create\"}}: {e}")))?;
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|c| c.is_ascii_alphanumeric() || b"._@-".contains(&c)) {
        return Err(bad("User ids are 1-64 letters, digits and . _ @ -"));
    }
    let _guard = CHANGES.lock().await;
    let users = st.users();
    let old = users.by_id(id);
    if b.create && old.is_some() {
        return Err(S3Error::new(StatusCode::CONFLICT, "Conflict", format!("User {id} exists")));
    }
    if old.is_some_and(|u| !u.stored) {
        return Err(S3Error::new(StatusCode::CONFLICT, "Conflict", format!("User {id} is defined at startup, not through the admin API")));
    }
    if b.access_key.as_ref().is_some_and(|k| !k.bytes().all(|c| c.is_ascii_graphic() && !b"/,=:".contains(&c))) {
        return Err(bad("Access keys take ASCII characters other than spaces and / , = :"));
    }
    let user = IamUser {
        id: id.to_owned(),
        access_key: b.access_key.or_else(|| old.map(|u| u.creds.access_key.clone())).ok_or_else(|| bad("A new user needs an access_key"))?,
        secret_key: b.secret_key.or_else(|| old.map(|u| u.creds.secret_key.clone())).ok_or_else(|| bad("A new user needs a secret_key"))?,
        email: b.email.or_else(|| old.and_then(|u| u.email.clone())),
        policies: b.policies.unwrap_or_else(|| old.map(|u| u.policies.clone()).unwrap_or_default()),
        keys: Vec::new(),
        disabled: old.is_some_and(|u| u.disabled),
        rate: old.and_then(|u| u.rate),
        limits: old.map(|u| u.limits).unwrap_or_default(),
    };
    if user.access_key.len() < 3 || user.secret_key.len() < 8 {
        return Err(bad("Access keys need at least 3 characters, secret keys at least 8"));
    }
    let mut stored = st.store.iam()?;
    let user = IamUser { keys: stored.users.iter().find(|u| u.id == id).map(|u| u.keys.clone()).unwrap_or_default(), ..user };
    stored.users.retain(|u| u.id != id);
    stored.users.push(user.clone());
    store_checked(st, stored, st.store.put_user(user)).await?;
    Ok(Response::new(full("")))
}

fn policies(st: &State) -> Result<Response<Body>, S3Error> {
    let users = st.users();
    let list = users.policies().iter().map(|(name, p)| {
        let doc: Value = serde_json::from_str(&p.raw).unwrap_or(Value::String(p.raw.clone()));
        json!({"name": name, "builtin": policy::BUILTIN.iter().any(|(n, _)| n == name), "policy": doc})
    });
    json(list.collect())
}

async fn put_policy(st: &State, name: &str, raw: &str) -> Result<Response<Body>, S3Error> {
    if name.is_empty() || name.len() > 128 || !name.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)) {
        return Err(bad("Policy names are 1-128 letters, digits and . _ -"));
    }
    if policy::BUILTIN.iter().any(|(n, _)| *n == name) {
        return Err(S3Error::new(StatusCode::CONFLICT, "Conflict", format!("{name} is a built-in policy")));
    }
    policy::parse_new_identity(raw)?;
    let _guard = CHANGES.lock().await;
    st.store.put_policy(name, raw).await?;
    st.reload_users()?;
    Ok(Response::new(full("")))
}

async fn delete_if_allowed(st: &State, apply: impl Future<Output = Result<(), S3Error>>, allowed: impl Fn(&auth::Users) -> bool, what: &str) -> Result<Response<Body>, S3Error> {
    let _guard = CHANGES.lock().await;
    if !allowed(&st.users()) {
        return Err(S3Error::new(StatusCode::CONFLICT, "Conflict", format!("The {what} can't be deleted through the admin API")));
    }
    apply.await?;
    st.reload_users()?;
    Ok(Response::new(full("")))
}

fn usage(st: &State) -> Result<Response<Body>, S3Error> {
    let usage: HashMap<_, _> = st.store.usage()?.into_iter().map(|(b, bytes, objects)| (b, (bytes, objects))).collect();
    let site = st.store.setting(store::SITE)?.is_some();
    let mut out = Vec::new();
    for (name, ..) in st.store.list_buckets()? {
        let (bytes, objects) = usage.get(&name).copied().unwrap_or_default();
        let b = st.store.bucket(&name)?;
        // Anonymous access an ACL or the bucket policy grants, unless blocking public access ignores it.
        let block = b.public_block.unwrap_or_default();
        let public = (crate::access::is_public(b.acl.as_ref()) && !block.ignore_public_acls) || (b.policy.as_ref().is_some_and(|p| p.is_public()) && !block.restrict_public_buckets);
        out.push(json!({
            "bucket": name, "bytes": bytes, "objects": objects, "quota": b.quota, "rate": b.rate, "limits": b.limits,
            "versioning": b.versioning, "object_lock": b.object_lock, "encrypted": b.encryption.is_some(),
            "replicated": site || b.replication.iter().any(|r| r.enabled), "lifecycle": b.lifecycle.len(), "events": b.notification.len(), "public": public,
        }));
    }
    json(Value::Array(out))
}

type Res<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// The longest CPU profile: the admin client gives up on a response silent for a minute.
const MAX_PROFILE_SECS: u64 = 30;

const USAGE: &str = "usage: objelith admin <command>
  health                                      whether the node can take writes; fails if not (no keys needed)
  users                                       list users (secrets are not shown)
  user-add <id> <access-key> <secret-key> [policy...]  secret-key - reads it from stdin
  user-policies <id> [policy...]              replace a user's policies; none gives it its own buckets
  user-rm <id>
  user-secret <id>                            give a user a new secret key; shows it once
  user-disable <id>                           turn a user off: its keys stop working, it keeps
                                              them, its policies and groups; user-enable undoes
  key-add <id> [name [days [policy,...]]]     add an access key to a user, working for days
                                              if given (- for ever), and limited to some of
                                              the user's policies if named; shows its secret
                                              once
  key-rm <id> <access-key>
  groups                                      list groups
  group-set <name> <id,id,...> [policy...]    add or replace a group: its members get its policies
  group-rm <name>
  policies                                    list IAM policies, built-in ones included
  policy-add <name> <file>                    add or replace an IAM policy from a JSON file
  policy-rm <name>
  usage                                       bytes, object versions and quota per bucket
  diagnostics [seconds]                       write a zip of what to send when reporting a
                                              problem: every node's system, settings (secrets
                                              hidden), recent messages and graph data, and the
                                              cluster's state; with seconds, a CPU profile too
  profile [seconds]                           sample this node's CPU for 10 seconds, or up to 30:
                                              prints the busiest functions and writes a flame
                                              graph to objelith-profile.svg
  site                                        site replication: its peer, and how far behind
  site-set <remote>                           mirror every bucket, user and policy to a remote,
                                              another objelith reached with its root keys
  site-off                                    stop mirroring
  site-resync                                 copy every object to the peer again
  set <NAME> <value>                          change a general setting, such as OBJELITH_REGION,
                                              on every node; config lists them
  unset <NAME>                                back to its default
  config-export                               the settings added through the admin API,
                                              secrets included, as JSON
  config-import <file>                        replace those settings with a config-export's
  encryption                                  which KMS is set, a test of it, and the data
                                              under each encryption and key
  tls                                         this server's TLS certificate: where it comes
                                              from, its names, issuer and dates
  tls-renew                                   order a new certificate from the ACME CA now
  kms-keys                                    the Vault Transit keys, with their versions
  kms-key-add <name>                          create a Vault Transit key, for SSE-KMS
  kms-key-rotate <name>                       give a key a new version that wraps from now
                                              on; 'rotate <bucket> to=kms:<name>' re-wraps
                                              existing objects with it
  inspect <bucket> <key> [version]            how a version is stored: its record, and where
                                              each shard is and whether it is intact (reads
                                              the whole body)
  quota <bucket> <bytes|none>
  inventory-run <bucket> <id>                 deliver a bucket's inventory report now
  expire <bucket> [name=value...]             start a batch job deleting what the filter picks:
                                              prefix=, versions=current|noncurrent|all,
                                              older-than-days=, newer-than-days=, before=<date>,
                                              after=<date>, tag.<key>=, min-size=, max-size=,
                                              delete-markers, dry-run
  rotate <bucket> to=sse-s3|kms:<key> [...]   start a batch job wrapping data keys with that key
  jobs | job <id>                             list batch jobs, or show one
  job-pause | job-resume | job-cancel | job-rm <id>
  duplicates [exact]                          estimate the bytes stored more than once: object
                                              versions with the same ETag and size, and the
                                              largest such groups (reads every version twice);
                                              exact also reads multipart uploads that share
                                              their size with another version, to find the
                                              same bytes uploaded in other parts
  rate bucket <bucket> <n|none> [limits]      requests per second the cluster serves a bucket,
  rate user <id> <n|none> [limits]            a user's own access key,
  rate key <id> <access-key> <n|none> [limits]
                                              or one of its extra keys; limits are reads=,
                                              writes=, lists=, deletes= a second and
                                              read-bytes=, write-bytes= bytes a second, and
                                              those not given are removed; more get 503
                                              SlowDown with a Retry-After
  pools                                       each pool's disks, free space and contents
  decommission <pool>                         move a pool's blobs to the others, so it can leave
  decommission-cancel <pool>
  queue                                       event records and replication jobs waiting, by
                                              target, and those set aside, with why
  queue-retry [target [number]]               put jobs set aside back in their queue: all,
                                              a target's, or one
  queue-drop [target [number]]                delete jobs set aside: all, a target's, or one
  trace                                       every request as a node answers it, as JSON lines,
                                              until interrupted
  watch [bucket]                              versions created and removed, in the cluster or
                                              one bucket, as JSON lines, until interrupted
  restart [node]                              restart the node, as on SIGTERM, from the binary
                                              now at its path (also after replacing it), or
                                              another node of the cluster, as in node2:9000
  speedtest [MiB]                             each disk's write and read speed, one disk at a
                                              time, 256 MiB each or the MiB given, up to 1024;
                                              for S3 throughput use warp
  logs                                        each node's last 1,000 messages, then new ones, as
                                              JSON lines, until interrupted
  config                                      the node's settings (secrets hidden), event
                                              targets, remote servers and tiers
  connection-add <kind> <id> field=value...   add or change a remote, tier or event target on
                                              every node, no restart; a change keeps fields
                                              left out, field= clears one: remote endpoint=
                                              access_key= secret_key=; tier arn=arn:objelith:
                                              s3::<remote>:<bucket>; webhook endpoint=
                                              [auth_token=]; kafka brokers= topic= [tls=on
                                              sasl_username= sasl_password= sasl_mechanism=];
                                              nats address= subject= [tls=on token= username=
                                              password= jetstream=on]
  connection-rm <kind> <id>                   remove one added with connection-add
The server is OBJELITH_ENDPOINT (default 127.0.0.1 at the port of OBJELITH_LISTEN, 9000 without
it, over https with OBJELITH_TLS_CERT set, or the first of OBJELITH_TLS_ACME_DOMAINS over https);
requests are signed with
OBJELITH_ACCESS_KEY and OBJELITH_SECRET_KEY, the root user's keys.";

fn local_endpoint() -> String {
    let port = std::env::var("OBJELITH_LISTEN").ok().and_then(|l| l.parse::<std::net::SocketAddr>().ok()).map_or(9000, |a| a.port());
    // An ACME certificate names the domains only.
    let acme = std::env::var("OBJELITH_TLS_ACME_DOMAINS").ok().and_then(|d| d.split(',').next().map(|d| d.trim().to_owned())).filter(|d| !d.is_empty());
    let scheme = if acme.is_some() || std::env::var_os("OBJELITH_TLS_CERT").is_some() { "https" } else { "http" };
    format!("{scheme}://{}:{port}", acme.as_deref().unwrap_or("127.0.0.1"))
}

pub async fn run(args: &[String]) -> Res<()> {
    let var = |n: &str| std::env::var(n).map_err(|_| format!("{n} must be set"));
    let endpoint = std::env::var("OBJELITH_ENDPOINT").unwrap_or_else(|_| local_endpoint());
    let region = std::env::var("OBJELITH_REGION").unwrap_or_else(|_| "us-east-1".into());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    // Unauthenticated, so it works without the keys, as in a container health check.
    if args == ["health"] {
        let server = Arc::new(Server::new(&endpoint, Credentials { access_key: String::new(), secret_key: String::new() }, &region)?);
        let res = Conn::new(&server).send(Method::GET, "_health", "", &[], HeaderMap::new(), import::empty()).await?;
        print!("{}", import::body_text(res).await?);
        return Ok(());
    }
    let server = Arc::new(Server::new(&endpoint, Credentials { access_key: var("OBJELITH_ACCESS_KEY")?, secret_key: var("OBJELITH_SECRET_KEY")? }, &region)?);
    if let ["trace"] | ["logs"] | ["watch", ..] = args.as_slice()
        && args.len() <= 2
    {
        let res = Conn::new(&server).send(Method::GET, PREFIX, &format!("v1/{}", args.join("/")), &[], HeaderMap::new(), import::empty()).await?;
        let mut body = res.into_body();
        let mut out = std::io::stdout();
        while let Some(frame) = http_body_util::BodyExt::frame(&mut body).await {
            if let Ok(data) = frame?.into_data() {
                std::io::Write::write_all(&mut out, &data)?;
                std::io::Write::flush(&mut out)?;
            }
        }
        return Ok(());
    }
    if let ["diagnostics", rest @ ..] = args.as_slice()
        && rest.len() <= 1
    {
        let path = rest.first().map_or_else(|| "v1/diagnostics".to_owned(), |s| format!("v1/diagnostics/{s}"));
        let res = Conn::new(&server).send(Method::GET, PREFIX, &path, &[], HeaderMap::new(), import::empty()).await?;
        let name = res.headers().get(header::CONTENT_DISPOSITION).and_then(|v| v.to_str().ok()?.split_once("filename=\"")?.1.strip_suffix('"').map(str::to_owned)).unwrap_or_else(|| "objelith-diagnostics.zip".into());
        let zip = http_body_util::BodyExt::collect(res.into_body()).await?.to_bytes();
        std::fs::write(&name, &zip)?;
        println!("{name}: {} KiB", zip.len().div_ceil(1024));
        return Ok(());
    }
    if let ["profile", rest @ ..] = args.as_slice()
        && rest.len() <= 1
    {
        let seconds = rest.first().unwrap_or(&"10");
        let res = Conn::new(&server).send(Method::POST, PREFIX, &format!("v1/profile/{seconds}"), &[], HeaderMap::new(), import::empty()).await?;
        let p: Value = serde_json::from_str(&import::body_text(res).await?)?;
        let Some(svg) = p["flamegraph"].as_str() else {
            println!("No thread used the CPU in those {seconds} seconds.");
            return Ok(());
        };
        let file = "objelith-profile.svg";
        std::fs::write(file, svg)?;
        let samples = p["samples"].as_f64().unwrap_or(0.0).max(1.0);
        println!("{} samples over {seconds} s; flame graph in {file}\n  self  total  function", p["samples"]);
        for f in p["top"].as_array().into_iter().flatten() {
            let pct = |k: &str| f[k].as_f64().unwrap_or(0.0) * 100.0 / samples;
            println!("{:5.1}% {:5.1}%  {}", pct("self"), pct("total"), f["function"].as_str().unwrap_or_default());
        }
        return Ok(());
    }
    let (method, path, body) = match args.as_slice() {
        ["users"] => (Method::GET, "users".to_owned(), None),
        ["user-add", id, ak, sk, policies @ ..] => {
            // `-` reads the secret from stdin, which other users of the machine cannot see as
            // they can a command line.
            let sk = match *sk {
                "-" => std::io::read_to_string(std::io::stdin())?.trim_end_matches(['\r', '\n']).to_owned(),
                sk => sk.to_owned(),
            };
            (Method::PUT, format!("users/{id}"), Some(json!({"access_key": ak, "secret_key": sk, "policies": policies})))
        }
        ["user-policies", id, policies @ ..] => (Method::PUT, format!("users/{id}"), Some(json!({"policies": policies}))),
        ["user-rm", id] => (Method::DELETE, format!("users/{id}"), None),
        ["key-add", id, rest @ ..] if rest.len() <= 3 => {
            let days = rest.get(1).filter(|d| **d != "-").map(|d| d.parse::<u32>().map_err(|_| format!("days must be a number or -, not {d}"))).transpose()?;
            let policies = rest.get(2).map(|p| p.split(',').collect::<Vec<_>>());
            (Method::POST, format!("users/{id}/keys"), Some(json!({"name": rest.first().unwrap_or(&""), "days": days, "policies": policies})))
        }
        [cmd @ ("user-disable" | "user-enable"), id] => (Method::POST, format!("users/{id}/{}", cmd.trim_start_matches("user-")), None),
        ["key-rm", id, key] => (Method::DELETE, format!("users/{id}/keys/{key}"), None),
        ["user-secret", id] => (Method::POST, format!("users/{id}/secret"), None),
        ["groups"] => (Method::GET, "groups".to_owned(), None),
        ["group-set", name, members, policies @ ..] => {
            let members: Vec<&str> = members.split(',').filter(|m| !m.is_empty()).collect();
            (Method::PUT, format!("groups/{name}"), Some(json!({"members": members, "policies": policies})))
        }
        ["group-rm", name] => (Method::DELETE, format!("groups/{name}"), None),
        ["policies"] => (Method::GET, "policies".to_owned(), None),
        ["policy-add", name, file] => {
            let doc: Value = serde_json::from_str(&std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?).map_err(|e| format!("{file}: {e}"))?;
            (Method::PUT, format!("policies/{name}"), Some(doc))
        }
        ["policy-rm", name] => (Method::DELETE, format!("policies/{name}"), None),
        ["usage"] => (Method::GET, "usage".to_owned(), None),
        ["encryption"] => (Method::GET, "encryption".to_owned(), None),
        ["tls"] => (Method::GET, "tls".to_owned(), None),
        ["tls-renew"] => (Method::POST, "tls/renew".to_owned(), None),
        ["kms-keys"] => (Method::GET, "kms/keys".to_owned(), None),
        ["kms-key-add", name] => (Method::POST, format!("kms/keys/{name}"), None),
        ["kms-key-rotate", name] => (Method::POST, format!("kms/keys/{name}/rotate"), None),
        ["site"] => (Method::GET, "site".to_owned(), None),
        ["site-set", remote] => (Method::PUT, "site".to_owned(), Some(json!({"remote": remote}))),
        ["site-off"] => (Method::DELETE, "site".to_owned(), None),
        ["site-resync"] => (Method::POST, "site/resync".to_owned(), None),
        ["set", name, value] => (Method::PUT, format!("settings/{name}"), Some(json!({"value": value}))),
        ["unset", name] => (Method::DELETE, format!("settings/{name}"), None),
        ["inspect", bucket, key, rest @ ..] if rest.len() <= 1 => (Method::GET, format!("inspect/{}/{bucket}/{key}", rest.first().unwrap_or(&"latest")), None),
        ["rate", kind, rest @ ..] => {
            let usage = "usage: rate bucket <bucket>, rate user <id> or rate key <id> <access-key>, then <n|none> [reads=n] [writes=n] [lists=n] [deletes=n] [read-bytes=n] [write-bytes=n]";
            let (path, args) = match (*kind, rest) {
                ("bucket", [bucket, args @ ..]) => (format!("buckets/{bucket}/rate"), args),
                ("user", [id, args @ ..]) => (format!("users/{id}/rate"), args),
                ("key", [id, key, args @ ..]) => (format!("users/{id}/keys/{key}/rate"), args),
                _ => return Err(usage.into()),
            };
            let [n, limits @ ..] = args else { return Err(usage.into()) };
            let number = |v: &str| v.parse::<u64>().map_err(|_| format!("a rate limit is a number a second, not {v}"));
            let mut body = json!({"rate": if *n == "none" { None } else { Some(number(n)?) }});
            for l in limits {
                let (name, v) = l.split_once('=').filter(|(k, _)| ["reads", "writes", "lists", "deletes", "read-bytes", "write-bytes"].contains(k)).ok_or(usage)?;
                body[name.replace('-', "_")] = json!(number(v)?);
            }
            (Method::PUT, path, Some(body))
        }
        ["duplicates"] => (Method::GET, "duplicates".to_owned(), None),
        ["duplicates", "exact"] => (Method::GET, "duplicates/exact".to_owned(), None),
        ["jobs"] => (Method::GET, "jobs".to_owned(), None),
        ["job", id] => (Method::GET, format!("jobs/{id}"), None),
        [cmd @ ("job-pause" | "job-resume" | "job-cancel"), id] => (Method::POST, format!("jobs/{id}/{}", &cmd[4..]), None),
        ["job-rm", id] => (Method::DELETE, format!("jobs/{id}"), None),
        [cmd @ ("expire" | "rotate"), bucket, rest @ ..] => {
            let mut job = json!({"action": cmd, "bucket": bucket});
            for arg in rest {
                let (name, value) = arg.split_once('=').unwrap_or((arg, "true"));
                let value = match name.strip_prefix("tag.") {
                    Some(tag) => {
                        job["tags"][tag] = json!(value);
                        continue;
                    }
                    None if name == "prefix" => json!(value),
                    None => serde_json::from_str::<Value>(value).ok().filter(|v| !v.is_string()).unwrap_or_else(|| json!(value)),
                };
                job[name.replace('-', "_")] = value;
            }
            (Method::POST, "jobs".to_owned(), Some(job))
        }
        ["inventory-run", bucket, id] => (Method::POST, format!("buckets/{bucket}/inventory/{id}/run"), None),
        ["quota", bucket, q] => {
            let quota = if *q == "none" { None } else { Some(q.parse::<u64>().map_err(|_| format!("quota must be bytes or none, not {q}"))?) };
            (Method::PUT, format!("buckets/{bucket}/quota"), Some(json!({"quota": quota})))
        }
        ["pools"] => (Method::GET, "pools".to_owned(), None),
        ["speedtest"] => (Method::POST, "speedtest".to_owned(), None),
        ["speedtest", mib] => (Method::POST, format!("speedtest/{mib}"), None),
        ["restart"] => (Method::POST, "restart".to_owned(), None),
        ["restart", node] => (Method::POST, format!("nodes/{node}/restart"), None),
        ["decommission", pool] => (Method::PUT, format!("pools/{pool}/decommission"), None),
        ["decommission-cancel", pool] => (Method::DELETE, format!("pools/{pool}/decommission"), None),
        ["queue"] => (Method::GET, "queue".to_owned(), None),
        ["config"] => (Method::GET, "config".to_owned(), None),
        ["config-export"] => (Method::GET, "settings".to_owned(), None),
        ["config-import", file] => {
            let doc: Value = serde_json::from_str(&std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?).map_err(|e| format!("{file}: {e}"))?;
            (Method::PUT, "settings".to_owned(), Some(doc))
        }
        ["connection-add", kind, id, fields @ ..] => {
            let fields = fields.iter().map(|f| f.split_once('=').ok_or_else(|| format!("expected field=value, not {f}"))).collect::<Result<BTreeMap<_, _>, _>>()?;
            (Method::PUT, format!("connections/{kind}/{id}"), Some(json!(fields)))
        }
        ["connection-rm", kind, id] => (Method::DELETE, format!("connections/{kind}/{id}"), None),
        [cmd @ ("queue-retry" | "queue-drop"), chosen @ ..] if chosen.len() <= 2 => {
            let number = chosen.get(1).map(|n| n.parse::<u64>().map_err(|_| format!("number must be a job's number, not {n}"))).transpose()?;
            (Method::POST, format!("queue/{}", cmd.trim_start_matches("queue-")), Some(json!({"target": chosen.first(), "number": number})))
        }
        _ => return Err(USAGE.into()),
    };
    let body = body.map_or_else(import::empty, |b| import::full(b.to_string()));
    let res = Conn::new(&server).send(method, PREFIX, &format!("v1/{path}"), &[], HeaderMap::new(), body).await?;
    let text = import::body_text(res).await?;
    match serde_json::from_str::<Value>(&text) {
        Ok(v) => println!("{}", serde_json::to_string_pretty(&v)?),
        Err(_) => println!("ok"),
    }
    Ok(())
}
