//! The admin API: users, IAM policies, bucket quotas, usage, pools, the cluster's disks, the
//! event and replication queue, the live request trace and the metrics, as JSON (metrics as Prometheus text) under `/_admin/v1/`, for the root user only.
//! `objelith admin ...` is its command-line client.

use std::{
    collections::HashMap,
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
    s3::{Body, S3Error, State, full, iso8601},
    store::{BucketChange, IamUser},
};

/// The first path segment of admin requests: never a bucket name, since buckets have no `_`.
pub const PREFIX: &str = "_admin";

/// Changes to users and policies are checked against all the others before they are stored, one
/// at a time, so a stored set never conflicts.
static CHANGES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn handle(st: &State, method: &Method, path: &str, mut payload: Payload, user: Option<&auth::User>) -> Result<Response<Body>, S3Error> {
    if !user.is_some_and(auth::User::is_root) {
        return Err(S3Error::access_denied());
    }
    let not_found = || S3Error::new(StatusCode::NOT_FOUND, "NotFound", "No such admin API");
    let parts: Vec<&str> = path.strip_prefix("v1/").ok_or_else(not_found)?.split('/').collect();
    match (method.clone(), parts.as_slice()) {
        (Method::GET, ["users"]) => users(st),
        (Method::PUT, ["users", id]) => put_user(st, id, &body(&mut payload).await?).await,
        (Method::DELETE, ["users", id]) => delete_if_allowed(st, async { st.store.delete_user(id).await }, |u| u.by_id(id).is_none_or(|u| u.stored), &format!("user {id}")).await,
        (Method::GET, ["policies"]) => policies(st),
        (Method::PUT, ["policies", name]) => put_policy(st, name, &body(&mut payload).await?).await,
        (Method::DELETE, ["policies", name]) => {
            let builtin = policy::BUILTIN.iter().any(|(n, _)| n == name);
            delete_if_allowed(st, async { st.store.delete_policy(name).await }, |_| !builtin, &format!("built-in policy {name}")).await
        }
        (Method::GET, ["usage"]) => usage(st),
        (Method::GET, ["pools"]) => pools(st).await,
        (Method::GET, ["cluster"]) => cluster(st).await,
        (Method::GET, ["trace"]) => Ok(Response::builder().header(header::CONTENT_TYPE, "application/x-ndjson").body(crate::audit::trace()).expect("a valid response")),
        (Method::GET, ["metrics"]) => {
            crate::s3::metrics_response(st, true).await
        }
        (Method::PUT | Method::DELETE, ["pools", tag, "decommission"]) => decommission(st, tag, *method == Method::PUT).await,
        (Method::GET, ["queue"]) => queue(st).await,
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
    String::from_utf8(payload.read_all(64 << 10).await?).map_err(|_| bad("The body must be UTF-8 JSON"))
}

fn bad(msg: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidRequest", msg)
}

fn json(v: Value) -> Result<Response<Body>, S3Error> {
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(v.to_string()))?)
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
            match tokio::task::spawn_blocking(move || disks.pool_holds_shards(tag)).await? {
                Ok(false) => "ready".to_owned(),
                Ok(true) => "shard files remain on its disks: writes that chose it before every node knew it was draining may still be landing".to_owned(),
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

/// This node's view of the set: whether it leads, which node does, the other nodes, and each
/// disk's state, free bytes and size, asked of all their nodes at once now.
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
    let mut peers: Vec<&Arc<Peer>> = Vec::new();
    let mut out = Vec::new();
    for ((d, e), ask) in disks.endpoints.iter().enumerate().zip(asks) {
        let space = match ask {
            Some(t) => Some(t.await.map_err(std::io::Error::other).and_then(|r| r)),
            None => None,
        };
        let node = match e {
            Endpoint::Local(_) => None,
            Endpoint::Remote { node, .. } => {
                if !peers.iter().any(|p| Arc::ptr_eq(p, node)) {
                    peers.push(node);
                }
                Some(node.base.clone())
            }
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
    let nodes: Vec<_> = peers.iter().map(|p| json!({"node": p.base, "reachable": p.reachable.load(Ordering::Relaxed), "leader": p.leads.load(Ordering::Relaxed)})).collect();
    // `null` when this node leads (see `leads`), or while no leader is known.
    let leader = peers.iter().find(|p| p.leads.load(Ordering::Relaxed)).map(|p| &p.base);
    json(json!({"leads": st.store.leads(), "leader": leader, "nodes": nodes, "disks": out}))
}

/// Starts or stops emptying a pool; one pool always takes new blobs.
async fn decommission(st: &State, tag: &str, on: bool) -> Result<Response<Body>, S3Error> {
    let pools = &st.store.disks.pools;
    let tag = u16::from_str_radix(tag, 16).ok().filter(|t| pools.iter().any(|p| p.tag == *t)).ok_or_else(|| bad(&format!("No pool {tag}; see GET pools")))?;
    st.store.drain(tag, on).await?;
    Ok(Response::new(full("")))
}

/// Event records and replication jobs waiting and set aside, by target, and the first 1000 set
/// aside, with why.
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
    json(json!({"waiting": waiting, "parked": parked, "jobs": jobs}))
}

fn users(st: &State) -> Result<Response<Body>, S3Error> {
    let users = st.users();
    // Secrets are never shown.
    json(users.all().iter().map(|u| json!({"id": u.id, "email": u.email, "access_key": u.creds.access_key, "policies": u.policies, "from": if u.stored { "admin" } else { "startup" }})).collect())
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
    let user = IamUser {
        id: id.to_owned(),
        access_key: b.access_key.or_else(|| old.map(|u| u.creds.access_key.clone())).ok_or_else(|| bad("A new user needs an access_key"))?,
        secret_key: b.secret_key.or_else(|| old.map(|u| u.creds.secret_key.clone())).ok_or_else(|| bad("A new user needs a secret_key"))?,
        email: b.email.or_else(|| old.and_then(|u| u.email.clone())),
        policies: b.policies.unwrap_or_else(|| old.map(|u| u.policies.clone()).unwrap_or_default()),
    };
    if user.access_key.len() < 3 || user.secret_key.len() < 8 {
        return Err(bad("Access keys need at least 3 characters, secret keys at least 8"));
    }
    let (mut stored, policies) = st.store.iam()?;
    stored.retain(|u| u.id != id);
    stored.push(user.clone());
    users.with_stored(stored, policies).map_err(|e| bad(&e))?;
    st.store.put_user(user).await?;
    st.reload_users()?;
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
    policy::parse_identity(raw)?;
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
    let mut out = Vec::new();
    for (name, ..) in st.store.list_buckets()? {
        let (bytes, objects) = usage.get(&name).copied().unwrap_or_default();
        out.push(json!({"bucket": name, "bytes": bytes, "objects": objects, "quota": st.store.bucket(&name)?.quota}));
    }
    json(Value::Array(out))
}

type Res<T> = Result<T, Box<dyn Error + Send + Sync>>;

const USAGE: &str = "usage: objelith admin <command>
  health                                      whether the node can take writes; fails if not (no keys needed)
  users                                       list users (secrets are not shown)
  user-add <id> <access-key> <secret-key> [policy...]  secret-key - reads it from stdin
  user-policies <id> [policy...]              replace a user's policies; none gives it its own buckets
  user-rm <id>
  policies                                    list IAM policies, built-in ones included
  policy-add <name> <file>                    add or replace an IAM policy from a JSON file
  policy-rm <name>
  usage                                       bytes, object versions and quota per bucket
  quota <bucket> <bytes|none>
  pools                                       each pool's disks, free space and contents
  decommission <pool>                         move a pool's blobs to the others, so it can leave
  decommission-cancel <pool>
  queue                                       event records and replication jobs waiting, by
                                              target, and those set aside, with why
  queue-retry [target [number]]               put jobs set aside back in their queue: all,
                                              a target's, or one
  queue-drop [target [number]]                delete jobs set aside: all, a target's, or one
  trace                                       every request as it is answered, as JSON lines,
                                              until interrupted
The server is OBJELITH_ENDPOINT (default 127.0.0.1 at the port of OBJELITH_LISTEN, 9000 without
it, over https with OBJELITH_TLS_CERT set); requests are signed with
OBJELITH_ACCESS_KEY and OBJELITH_SECRET_KEY, the root user's keys.";

fn local_endpoint() -> String {
    let port = std::env::var("OBJELITH_LISTEN").ok().and_then(|l| l.parse::<std::net::SocketAddr>().ok()).map_or(9000, |a| a.port());
    let scheme = if std::env::var_os("OBJELITH_TLS_CERT").is_some() { "https" } else { "http" };
    format!("{scheme}://127.0.0.1:{port}")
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
    if args == ["trace"] {
        let res = Conn::new(&server).send(Method::GET, PREFIX, "v1/trace", &[], HeaderMap::new(), import::empty()).await?;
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
        ["policies"] => (Method::GET, "policies".to_owned(), None),
        ["policy-add", name, file] => {
            let doc: Value = serde_json::from_str(&std::fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?).map_err(|e| format!("{file}: {e}"))?;
            (Method::PUT, format!("policies/{name}"), Some(doc))
        }
        ["policy-rm", name] => (Method::DELETE, format!("policies/{name}"), None),
        ["usage"] => (Method::GET, "usage".to_owned(), None),
        ["quota", bucket, q] => {
            let quota = if *q == "none" { None } else { Some(q.parse::<u64>().map_err(|_| format!("quota must be bytes or none, not {q}"))?) };
            (Method::PUT, format!("buckets/{bucket}/quota"), Some(json!({"quota": quota})))
        }
        ["pools"] => (Method::GET, "pools".to_owned(), None),
        ["decommission", pool] => (Method::PUT, format!("pools/{pool}/decommission"), None),
        ["decommission-cancel", pool] => (Method::DELETE, format!("pools/{pool}/decommission"), None),
        ["queue"] => (Method::GET, "queue".to_owned(), None),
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
