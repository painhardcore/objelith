#[macro_use]
mod log;
mod access;
mod acme;
mod admin;
mod audit;
mod auth;
mod bench;
mod checksum;
mod cluster;
mod codec;
mod compress;
mod consensus;
mod console;
mod cors;
mod diag;
mod dupes;
mod erasure;
#[cfg(test)]
mod fuzz;
#[cfg(any(test, fuzzing))]
pub mod fuzzing;
mod iceberg;
mod batch;
mod hex;
mod http;
mod import;
mod kafka;
mod kms;
mod inventory;
mod lifecycle;
mod logging;
mod md5;
mod metrics;
mod notify;
mod oidc;
mod orc;
mod parquet;
mod raft;
mod rate;
mod replicate;
mod s3;
mod segment;
mod select;
mod threads;
mod policy;
mod pool;
mod post;
mod profile;
mod settings;
mod sftp;
mod site;
mod sse;
mod store;
mod targets;
mod tier;
mod tls;
mod website;

use std::{error::Error, net::SocketAddr, sync::{Arc, LazyLock}};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
};

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} must be set"))
}

const USAGE: &str = "usage: objelith <disk>... | objelith import <source-url> <target-url> [bucket...] | objelith admin <command> | objelith bench <endpoint> [options]";

static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static RESTART: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub(crate) static STARTED_UNIX_MS: LazyLock<i64> = LazyLock::new(s3::unix_ms);
static CONNECTIONS: LazyLock<Connections> = LazyLock::new(|| Connections(tokio::sync::watch::channel(false).0));

/// The S3 connections open. Its channel says whether the server is stopping.
struct Connections(tokio::sync::watch::Sender<bool>);

/// Counts as open until dropped.
struct Connection(tokio::sync::watch::Receiver<bool>);

impl Connections {
    fn open(&self) -> Connection {
        Connection(self.0.subscribe())
    }

    /// Tells every connection to end, and waits up to `limit` for them; returns how many did not.
    async fn drain(&self, limit: std::time::Duration) -> usize {
        self.0.send_replace(true);
        match tokio::time::timeout(limit, self.0.closed()).await {
            Ok(()) => 0,
            Err(_) => self.0.receiver_count(),
        }
    }
}

impl Connection {
    fn draining(&self) -> bool {
        *self.0.borrow()
    }

    async fn drained(&mut self) {
        // Fails only without the sender, which is static.
        drop(self.0.wait_for(|d| *d).await);
    }
}

const DRAIN: std::time::Duration = std::time::Duration::from_secs(5);
static STOPPING: LazyLock<tokio::sync::watch::Sender<bool>> = LazyLock::new(|| tokio::sync::watch::channel(false).0);

/// Turns true once the server is stopping: tasks holding gathered records write them then.
pub fn stopping() -> tokio::sync::watch::Receiver<bool> {
    STOPPING.subscribe()
}

extern "C" fn on_stop(_: libc::c_int) {
    STOP.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Stops as on SIGTERM, then starts this node again with the same arguments and environment,
/// from the binary now at its path: replacing the binary first upgrades the node.
pub fn restart_soon() {
    const REPLY_GRACE: std::time::Duration = std::time::Duration::from_millis(200);
    tokio::spawn(async {
        tokio::time::sleep(REPLY_GRACE).await;
        RESTART.store(true, std::sync::atomic::Ordering::Relaxed);
        STOP.store(true, std::sync::atomic::Ordering::Relaxed);
    });
}

fn exec_self() -> std::io::Error {
    use std::os::unix::process::CommandExt;
    // Linux names a replaced binary "<path> (deleted)"; the new one is at <path>.
    let exe = match std::env::current_exe() {
        Ok(p) => std::path::PathBuf::from(p.to_string_lossy().trim_end_matches(" (deleted)")),
        Err(e) => return e,
    };
    std::process::Command::new(exe).args(std::env::args_os().skip(1)).exec()
}

/// On SIGTERM or SIGINT, from `catch_stop` on: takes no new S3 requests and gives those in flight
/// [`DRAIN`] to end; then tells the tasks `stopping`, gives them up to 5 s to write the audit
/// records and access logs they gathered, hands leadership over, and exits, or on `restart` starts
/// again. Files and sockets close on exec, which frees the disks' locks and the ports.
fn catch_stop(writers: Vec<tokio::task::JoinHandle<()>>, node: Arc<cluster::Node>) {
    for sig in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: the handler only stores to an atomic, which is async-signal-safe.
        unsafe { libc::signal(sig, on_stop as *const () as libc::sighandler_t) };
    }
    tokio::spawn(async move {
        while !STOP.load(std::sync::atomic::Ordering::Relaxed) {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        info!("stopping: finishing the requests in flight");
        let busy = CONNECTIONS.drain(DRAIN).await;
        if busy > 0 {
            warn!("stopping with {busy} connections still busy");
        }
        info!("stopping: writing the audit records and access logs gathered");
        STOPPING.send_replace(true);
        if tokio::time::timeout(std::time::Duration::from_secs(5), wait_all(writers)).await.is_err() {
            warn!("stopping without writing all gathered records: they took over 5 s");
        }
        // Last, as the requests and records above may still need a leader.
        consensus::hand_over(&node).await;
        if RESTART.load(std::sync::atomic::Ordering::Relaxed) {
            info!("restarting");
            warn!("cannot restart: {}", exec_self());
            std::process::exit(1);
        }
        std::process::exit(0);
    });
}

async fn wait_all(writers: Vec<tokio::task::JoinHandle<()>>) {
    for w in writers {
        drop(w.await);
    }
}

fn raise_open_files_limit() {
    let mut lim = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: getrlimit and setrlimit only read and write the struct passed in.
    let raised = unsafe {
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 && {
            lim.rlim_cur = lim.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &lim) == 0
        }
    };
    if !raised {
        warn!("cannot raise the open files limit: {}", std::io::Error::last_os_error());
    }
}

#[derive(Debug, PartialEq, Eq)]
struct EnvFile {
    target: String,
    key: String,
    value: String,
}

/// Resolves `OBJELITH_<NAME>_FILE` entries into [`EnvFile`] records.
/// Skips `OBJELITH_USERS_FILE` (a path the server reads itself) and empty `*_FILE` values.
/// Errors if both a non-empty `OBJELITH_<NAME>` and a non-empty `OBJELITH_<NAME>_FILE` are set.
fn resolve_env_files(vars: &[(std::ffi::OsString, std::ffi::OsString)]) -> Result<Vec<EnvFile>, Box<dyn Error>> {
    let mut existing = std::collections::HashMap::<&str, bool>::new();
    for (k, v) in vars {
        if let Some(ks) = k.to_str() {
            existing.insert(ks, !v.is_empty());
        }
    }
    let mut out = Vec::new();
    for (k, v) in vars {
        let Some(key) = k.to_str() else { continue };
        if key == "OBJELITH_USERS_FILE" || v.is_empty() {
            continue;
        }
        let Some(target) = key.strip_suffix("_FILE").filter(|k| k.starts_with("OBJELITH_")) else {
            continue;
        };
        if existing.get(target).copied().unwrap_or(false) {
            return Err(format!("{target} and {key} cannot both be set").into());
        }
        let path = std::path::Path::new(v);
        let value = std::fs::read_to_string(path).map_err(|e| format!("{key}: cannot read {}: {e}", path.display()))?;
        out.push(EnvFile { target: target.to_owned(), key: key.to_owned(), value: value.trim_end_matches(['\r', '\n']).to_owned() });
    }
    Ok(out)
}

/// Sets each `OBJELITH_<NAME>` given as `OBJELITH_<NAME>_FILE` from that file, so Docker and
/// Kubernetes secret mounts work directly for both the server and `objelith admin` / `import`
/// without requiring a wrapper script. `OBJELITH_USERS_FILE` is a path the server reads itself.
/// Must be called while the process is still single-threaded (before the Tokio runtime starts).
fn load_env_files() -> Result<(), Box<dyn Error>> {
    let vars: Vec<_> = std::env::vars_os().collect();
    for EnvFile { target, key, value } in resolve_env_files(&vars)? {
        // SAFETY: called in `main` before the Tokio runtime spawns any worker threads.
        unsafe {
            std::env::set_var(&target, &value);
            std::env::remove_var(&key);
        }
    }
    Ok(())
}

/// The `objelith` command; `src/main.rs` calls it. A library so that `cargo fuzz` can reach the
/// parsers.
pub fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("-h" | "--help") => {
            println!("{USAGE}");
            return Ok(());
        }
        Some("-V" | "--version") => {
            println!("objelith {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => {}
    }
    load_env_files()?;
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(args))
}

async fn run(args: Vec<String>) -> Result<(), Box<dyn Error>> {
    match args.get(1).map(String::as_str) {
        Some("import") => {
            if let Err(e) = import::run(&args[2..]).await {
                eprintln!("objelith import: {e}");
                std::process::exit(1);
            }
            return Ok(());
        }
        Some("admin") => {
            if let Err(e) = admin::run(&args[2..]).await {
                eprintln!("objelith admin: {e}");
                std::process::exit(1);
            }
            return Ok(());
        }
        Some("bench") => {
            if let Err(e) = bench::run(&args[2..]).await {
                eprintln!("objelith bench: {e}");
                std::process::exit(1);
            }
            return Ok(());
        }
        _ => {}
    }
    if args.len() < 2 {
        return Err(USAGE.into());
    }
    raise_open_files_limit();
    let parity = std::env::var("OBJELITH_PARITY").ok().map(|p| p.parse::<usize>()).transpose().map_err(|e| format!("OBJELITH_PARITY: {e}"))?;
    let listen: SocketAddr = std::env::var("OBJELITH_LISTEN").as_deref().unwrap_or("0.0.0.0:9000").parse().map_err(|e| format!("OBJELITH_LISTEN: {e}"))?;
    let root = auth::Credentials { access_key: env("OBJELITH_ACCESS_KEY")?, secret_key: env("OBJELITH_SECRET_KEY")? };
    // Without OBJELITH_NODE_SECRET the root secret also derives the key nodes sign with: an
    // empty or short one is a mistake.
    if root.access_key.is_empty() || root.secret_key.len() < 8 {
        return Err("OBJELITH_ACCESS_KEY must not be empty and OBJELITH_SECRET_KEY must have at least 8 characters".into());
    }
    let voters = std::env::var("OBJELITH_VOTERS").ok().map(|v| v.parse::<usize>()).transpose().map_err(|e| format!("OBJELITH_VOTERS: {e}"))?;
    let (node_secret, previous) = (std::env::var("OBJELITH_NODE_SECRET").ok(), std::env::var("OBJELITH_NODE_SECRET_PREVIOUS").ok());
    let (sign, previous) = cluster::node_secrets(&root.secret_key, node_secret.as_deref(), previous.as_deref())?;
    let pools = cluster::endpoints(&args[1..], listen, sign, voters)?;
    let node = Arc::new(cluster::Node::new(&pools, voters, previous)?);
    if let Some(p) = node.peers.iter().flatten().find(|p| p.base.starts_with("http://")) {
        warn!(
            "nodes talk over plain HTTP (to {}, for one): shards, Raft messages and the node key cross the network unencrypted. Run the cluster on a trusted network, or use https:// endpoints with OBJELITH_TLS_CERT and OBJELITH_TLS_KEY on every node",
            p.base
        );
    }
    let create = match std::env::var("OBJELITH_CREATE_POOLS").as_deref() {
        Err(_) | Ok("" | "on") => true,
        Ok("off") => false,
        Ok(v) => return Err(format!("OBJELITH_CREATE_POOLS: {v:?} is neither on nor off").into()),
    };
    let disks = Arc::new(erasure::Disks::open_set(pools, parity, create)?);
    oidc::init(&root.secret_key)?;
    let users = auth::Users::load(root, std::env::var("OBJELITH_USERS_FILE").ok().as_deref())?;
    let cache_mib: usize = std::env::var("OBJELITH_CACHE_MIB").as_deref().unwrap_or("64").parse().map_err(|e| format!("OBJELITH_CACHE_MIB: {e}"))?;
    let grace = std::env::var("OBJELITH_REMOVE_GRACE_SECS").map_or(Ok(store::REMOVE_GRACE), |v| v.parse()).map_err(|e| format!("OBJELITH_REMOVE_GRACE_SECS: {e}"))?;
    LazyLock::force(&STARTED_UNIX_MS);
    let keys = sse::Keys::from_env()?;
    // Checked alone first: the environment's settings must work without the stored ones.
    let env_only = settings::Connections::parse(settings::Vars::new())?;
    let cluster = (node.peers.len() > 1).then(|| node.clone());
    if cluster.is_some() {
        tokio::spawn(rate::tell(node.clone()));
        tokio::spawn(erasure::watch_nodes(disks.clone()));
    }
    let pools_whose_removal_changes_voters = node.pools_whose_removal_changes_voters(&disks, voters);
    let state = Arc::new(s3::State { store: store::Store::open_in(disks.clone(), cache_mib << 20, cluster, std::time::Duration::from_secs(grace))?, users: std::sync::RwLock::new((u64::MAX, Arc::new(users))), keys, connections: std::sync::RwLock::new((u64::MAX, Arc::new(env_only))), connections_gen: std::sync::atomic::AtomicU64::new(u64::MAX), pools_whose_removal_changes_voters });
    state.reload_users().map_err(|e| format!("users stored through the admin API: {}", e.message))?;
    tokio::spawn(lifecycle::run(state.clone()));
    tokio::spawn(replicate::note_upgrade(state.clone()));
    tokio::spawn(erasure::watch_free(disks.clone()));
    tokio::spawn(metrics::sample());
    tokio::spawn(pool::reap());
    tokio::spawn(notify::queue_reads(state.store.clone()));
    tokio::spawn(inventory::run(state.clone()));
    tokio::spawn(batch::run(state.clone()));
    tokio::spawn(state.store.clone().drain_loop());
    // The stored settings, before the writers below read theirs.
    state.connections();
    settings::supervise(state.clone());
    site::spawn(state.clone());
    let mut writers = audit::start(state.clone())?;
    writers.push(logging::start(state.clone())?);
    catch_stop(writers, node.clone());
    s3::limit_from_env()?;
    let acme = acme::init((0..disks.len()).find_map(|d| disks.local(d)))?;
    let tls = tls::acceptor(acme)?;
    tokio::spawn(acme::run());
    policy::SECURE_TRANSPORT.store(tls.is_some(), std::sync::atomic::Ordering::Relaxed);
    let listener = TcpListener::bind(listen).await.map_err(|e| format!("OBJELITH_LISTEN {listen}: {e}"))?;
    let scheme = if tls.is_some() { "https" } else { "http" };
    let pools: Vec<String> = disks.pools.iter().map(|p| format!("{} disks ({} data + {} parity shards)", p.len, p.data, p.parity)).collect();
    info!("serving {} on {scheme}://{listen}", pools.join(", "));
    // Empty turns the console off, as the Docker image sets an address by default.
    if let Ok(addr) = std::env::var("OBJELITH_CONSOLE_LISTEN")
        && !addr.is_empty()
    {
        let addr: SocketAddr = addr.parse().map_err(|e| format!("OBJELITH_CONSOLE_LISTEN: {e}"))?;
        let console = TcpListener::bind(addr).await.map_err(|e| format!("OBJELITH_CONSOLE_LISTEN {addr}: {e}"))?;
        info!("web console on {scheme}://{addr}/_console/");
        tokio::spawn(accept(console, tls.clone(), state.clone(), node.clone(), true));
    }
    if let Ok(addr) = std::env::var("OBJELITH_SFTP_LISTEN")
        && !addr.is_empty()
    {
        let addr: SocketAddr = addr.parse().map_err(|e| format!("OBJELITH_SFTP_LISTEN: {e}"))?;
        let path = std::env::var("OBJELITH_SFTP_HOST_KEY").map_err(|_| "OBJELITH_SFTP_LISTEN needs OBJELITH_SFTP_HOST_KEY: the server's OpenSSH private key file, as `ssh-keygen -t ed25519 -N '' -f FILE` writes")?;
        let key = russh::keys::load_secret_key(&path, None).map_err(|e| format!("OBJELITH_SFTP_HOST_KEY {path}: {e}"))?;
        let sftp = TcpListener::bind(addr).await.map_err(|e| format!("OBJELITH_SFTP_LISTEN {addr}: {e}"))?;
        info!("SFTP on {addr}");
        tokio::spawn(sftp::serve(sftp, key, state.clone()));
    }
    accept(listener, tls, state, node, false).await;
    Ok(())
}

async fn accept(listener: TcpListener, tls: Option<tokio_rustls::TlsAcceptor>, state: Arc<s3::State>, node: Arc<cluster::Node>, console: bool) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                // Typically EMFILE; keep serving existing connections.
                warn!("accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let (state, node, tls) = (state.clone(), node.clone(), tls.clone());
        tokio::spawn(async move {
            match tls {
                None => serve(stream, peer, state, node, console).await,
                Some(tls) => match tokio::time::timeout(std::time::Duration::from_secs(10), tls.accept(stream)).await {
                    // An ACME server checking a challenge certificate is done once it has seen it.
                    Ok(Ok(stream)) if stream.get_ref().1.alpn_protocol() == Some(acme::ALPN) => {}
                    Ok(Ok(stream)) => serve(stream, peer, state, node, console).await,
                    Ok(Err(e)) => warn!("TLS handshake with {peer}: {e}"),
                    Err(_) => warn!("TLS handshake with {peer}: no progress for 10 s"),
                },
            }
        });
    }
}

/// How long a connection stays open for what the client still sends after the last answer.
const LINGER: std::time::Duration = std::time::Duration::from_secs(30);

/// Serves one connection. The console's port serves the console's page, which keeps the user's
/// keys, and the S3 API it calls, on an origin of its own: whatever else it answers is
/// sandboxed, so an object's HTML that opens there runs in an origin of its own instead.
async fn serve(mut io: impl AsyncRead + AsyncWrite + Send + Unpin + 'static, peer: SocketAddr, state: Arc<s3::State>, node: Arc<cluster::Node>, console: bool) {
    let open = CONNECTIONS.open();
    let late = open.draining();
    // Requests in flight here may need the Raft messages other nodes send.
    let outlives_draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let node_seen = outlives_draining.clone();
    let svc = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
        let (state, node) = (state.clone(), node.clone());
        let for_node = !console && req.uri().path().starts_with("/_node/");
        if for_node {
            node_seen.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        async move {
            if late && !for_node {
                let e = s3::S3Error::new(hyper::StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "The server is stopping");
                return Ok(e.with_header("connection", "close").into_response(req.method() == hyper::Method::HEAD, req.uri().path(), "", false));
            }
            if console && req.uri().path().starts_with("/_console/oidc") {
                let users = state.users();
                if let Some(res) = oidc::console(req.uri().path(), req.uri().query().unwrap_or(""), req.headers(), &users).await {
                    return Ok(res);
                }
            }
            if console {
                // A browser opening the console's address, unsigned, gets the page rather than S3's answer.
                let entry = req.method() == hyper::Method::GET && req.uri() == "/" && !req.headers().contains_key(hyper::header::AUTHORIZATION);
                if let Some(res) = console::serve(if entry { "/_console" } else { req.uri().path() }, req.headers()) {
                    return Ok(res);
                }
            } else if for_node {
                // The nodes' own endpoint; `_node` is not a valid bucket name, so it shadows none.
                return Ok(cluster::handle(&node, &state, req).await);
            }
            // For aws:SourceIp in bucket policies.
            req.extensions_mut().insert(peer);
            let mut res = s3::handle(state, req).await?;
            if console {
                let h = res.headers_mut();
                h.insert(hyper::header::CONTENT_SECURITY_POLICY, hyper::header::HeaderValue::from_static("sandbox"));
                h.insert(hyper::header::X_CONTENT_TYPE_OPTIONS, hyper::header::HeaderValue::from_static("nosniff"));
            }
            Ok::<_, std::convert::Infallible>(res)
        }
    });
    let mut conn = Box::pin(http1::Builder::new().timer(TokioTimer::new()).serve_connection(TokioIo::new(&mut io), svc));
    let ended = async {
        let mut open = open;
        tokio::select! {
            r = conn.as_mut() => return r,
            () = open.drained() => {}
        }
        if late || outlives_draining.load(std::sync::atomic::Ordering::Relaxed) {
            drop(open);
        } else {
            conn.as_mut().graceful_shutdown();
        }
        conn.await
    }
    .await;
    match ended {
        // An upload refused early is still on its way. Closing with some of it unread resets the
        // connection, and the client may lose the answer: read on until it closes its side.
        Ok(()) => drop(tokio::time::timeout(LINGER, tokio::io::copy(&mut io, &mut tokio::io::sink())).await),
        // Clients leave, and connections that idle time out waiting for the next request.
        Err(e) if e.is_incomplete_message() || e.is_timeout() => {}
        Err(e) => warn!("connection from {peer}: {e}"),
    }
}

#[cfg(test)]
mod env_file_tests {
    use super::{EnvFile, resolve_env_files};
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    fn pair(k: &str, v: &str) -> (OsString, OsString) {
        (OsString::from(k), OsString::from(v))
    }

    #[test]
    fn loads_trims_skips_users_and_rejects_conflicts() {
        let dir = std::env::temp_dir().join(format!("objelith-env-file-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let secret_path = dir.join("secret");
        std::fs::write(&secret_path, "top-secret\r\n").unwrap();
        let sp = secret_path.to_str().unwrap();

        // Loads file, trims trailing CR/LF, ignores empty target, ignores empty *_FILE,
        // skips OBJELITH_USERS_FILE, and ignores non-UTF-8 unrelated variables.
        let vars = vec![
            pair("OBJELITH_SECRET_KEY", ""),
            pair("OBJELITH_SECRET_KEY_FILE", sp),
            pair("OBJELITH_NODE_SECRET_FILE", ""),
            pair("OBJELITH_USERS_FILE", "/nonexistent/users.json"),
            (OsString::from_vec(vec![0xff, 0xfe]), OsString::from("bad")),
        ];
        let resolved = resolve_env_files(&vars).unwrap();
        assert_eq!(resolved, vec![EnvFile { target: "OBJELITH_SECRET_KEY".to_owned(), key: "OBJELITH_SECRET_KEY_FILE".to_owned(), value: "top-secret".to_owned() }]);

        // Rejects setting both a non-empty plain variable and its _FILE counterpart.
        let conflict = vec![pair("OBJELITH_SECRET_KEY", "inline"), pair("OBJELITH_SECRET_KEY_FILE", sp)];
        let err = resolve_env_files(&conflict).unwrap_err().to_string();
        assert!(err.contains("cannot both be set"), "{err}");

        std::fs::remove_dir_all(&dir).ok();
    }
}
