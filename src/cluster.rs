//! Disks on other nodes: endpoints given as `http(s)://host:port/path` URLs, MinIO-style
//! `{1...4}` expansion, the client that reads and writes shards on another node's disks, and the
//! `/_node/v1/` handler that serves this node's disks to the others.
//!
//! Every node runs with the same endpoint list; a URL whose host is one of this machine's
//! addresses and whose port is the one this node listens on names a local disk. Nodes
//! authenticate to each other with a key derived from `OBJELITH_NODE_SECRET` (without it, from
//! the root secret key), and name the disk set in every request, so a node started with another
//! endpoint list is refused.

use std::{
    fmt, io,
    net::{SocketAddr, TcpListener, ToSocketAddrs},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Frame, Incoming},
    client::conn::http1::SendRequest,
    header,
};
use hyper_util::rt::TokioIo;
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use tokio::sync::mpsc;

use crate::{auth, s3::Body, tls};

pub enum Endpoint {
    Local(PathBuf),
    Remote { node: Arc<Peer>, path: String },
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Endpoint::Local(p) => write!(f, "{}", p.display()),
            Endpoint::Remote { node, path } => write!(f, "{}{path}", node.base),
        }
    }
}

/// Expands every `{a...b}` range in `arg`, in order, as MinIO does; `{01...16}` keeps the
/// zero padding.
pub fn expand(arg: &str) -> Result<Vec<String>, String> {
    let Some(open) = arg.find('{') else { return Ok(vec![arg.to_owned()]) };
    let close = arg[open..].find('}').map(|c| open + c).ok_or_else(|| format!("{arg}: unclosed {{"))?;
    let (a, b) = arg[open + 1..close].split_once("...").ok_or_else(|| format!("{arg}: ranges are written {{1...4}}"))?;
    let (lo, hi): (u64, u64) = (a.parse().map_err(|_| format!("{arg}: {a} is not a number"))?, b.parse().map_err(|_| format!("{arg}: {b} is not a number"))?);
    if lo > hi {
        return Err(format!("{arg}: empty range"));
    }
    let width = if a.starts_with('0') { a.len() } else { 0 };
    let mut out = Vec::new();
    for i in lo..=hi {
        for rest in expand(&arg[close + 1..])? {
            out.push(format!("{}{i:0width$}{rest}", &arg[..open]));
        }
    }
    Ok(out)
}

/// The secret nodes sign with, and another whose key they also accept, if any.
///
/// The first is `node`, `OBJELITH_NODE_SECRET`, when set (empty is unset), so the root secret
/// opens nothing of the node API and can change on its own; without it the root secret, as
/// before that setting existed. The second is `previous`, `OBJELITH_NODE_SECRET_PREVIOUS`, for
/// rolling from one node secret to another: it may be the root secret, to turn a node secret on.
pub fn node_secrets<'a>(root: &'a str, node: Option<&'a str>, previous: Option<&'a str>) -> Result<(&'a str, Option<&'a str>), String> {
    let sign = match node.filter(|s| !s.is_empty()) {
        None => root,
        Some(s) if s.len() < 16 => return Err("OBJELITH_NODE_SECRET must have at least 16 characters".into()),
        Some(s) if s == root => return Err("OBJELITH_NODE_SECRET must differ from OBJELITH_SECRET_KEY, or the root secret opens the node API".into()),
        Some(s) => s,
    };
    let previous = match previous.filter(|s| !s.is_empty()) {
        None => None,
        Some(p) if p == sign => return Err("OBJELITH_NODE_SECRET_PREVIOUS must differ from the node secret, or from OBJELITH_SECRET_KEY without one".into()),
        Some(p) if p.len() < 16 && p != root => return Err("OBJELITH_NODE_SECRET_PREVIOUS must have at least 16 characters, or be OBJELITH_SECRET_KEY".into()),
        Some(p) => Some(p),
    };
    Ok((sign, previous))
}

fn node_key(secret: &str, set: &str) -> String {
    crate::hex::encode(auth::hmac(secret.as_bytes(), format!("objelith node {set}").as_bytes()))
}

fn authorized(headers: &HeaderMap, keys: &[String]) -> bool {
    let sent = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()?.strip_prefix("Node "));
    sent.is_some_and(|sent| keys.iter().any(|k| !k.is_empty() && auth::constant_time_eq(sent.as_bytes(), k.as_bytes())))
}

/// A pool's disks, and the id every node derives for it when the set has remote disks.
pub type PoolSpec = (Vec<Endpoint>, Option<String>);

/// The endpoints of `args`, expanded, in pools: as in MinIO, each argument is a pool when they
/// use `{a...b}` ranges (or list several endpoints, separated by spaces), else all are one. An endpoint is a local path, or a URL that is local
/// when its host is this machine's and its port is `listen`'s. `secret` (see [`node_secrets`])
/// derives the key nodes sign with; `voters`, if given, is part of the set's identity. A pool's id depends on its own
/// endpoints alone, so it stays when other pools come or go.
pub fn endpoints(args: &[String], listen: SocketAddr, secret: &str, voters: Option<usize>) -> Result<Vec<PoolSpec>, String> {
    let mut groups = Vec::new();
    for arg in args {
        let mut g = Vec::new();
        for e in arg.split_whitespace() {
            g.extend(expand(e)?);
        }
        groups.push(g);
    }
    if !args.iter().any(|a| a.contains('{') || a.trim().contains(char::is_whitespace)) {
        groups = vec![groups.concat()];
    }
    // Every node derives the same ids and key from the same endpoint list, voters and secret.
    let id = |disks: &[String], with_voters: bool| {
        let mut id = disks.join("\n");
        if let Some(v) = voters.filter(|_| with_voters) {
            id.push_str(&format!("\nvoters {v}"));
        }
        crate::hex::encode(&auth::hmac(b"objelith disk set", id.as_bytes())[..16])
    };
    let all = groups.concat();
    let set = id(&all, true);
    let pool_ids: Vec<String> = groups.iter().map(|g| id(g, false)).collect();
    let key = node_key(secret, &set);
    let mut nodes: Vec<Arc<Peer>> = Vec::new();
    let mut unknown = std::collections::BTreeMap::new();
    let mut out = Vec::new();
    for e in all {
        let (tls, rest) = match (e.strip_prefix("https://"), e.strip_prefix("http://")) {
            (Some(r), _) => (true, r),
            (_, Some(r)) => (false, r),
            _ => {
                out.push(Endpoint::Local(PathBuf::from(e)));
                continue;
            }
        };
        let slash = rest.find('/').ok_or_else(|| format!("{e}: a disk URL needs a path"))?;
        let (authority, path) = (&rest[..slash], &rest[slash..]);
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) => (h, p.parse::<u16>().map_err(|_| format!("{e}: bad port"))?),
            None => (authority, if tls { 443 } else { 80 }),
        };
        if port == listen.port() {
            // A name that does not resolve is another node's, which may be down and out of DNS.
            let local = is_local(host).unwrap_or_else(|e| {
                unknown.insert(host.to_owned(), e.to_string());
                false
            });
            if local {
                out.push(Endpoint::Local(PathBuf::from(path)));
                continue;
            }
        }
        let base = format!("{}://{authority}", if tls { "https" } else { "http" });
        let node = match nodes.iter().find(|n| n.base == base) {
            Some(n) => n.clone(),
            None => {
                let n = Arc::new(Peer::new(base, host.to_owned(), port, tls, key.clone(), set.clone())?);
                nodes.push(n.clone());
                n
            }
        };
        out.push(Endpoint::Remote { node, path: path.to_owned() });
    }
    if !nodes.is_empty() && !out.iter().any(|e| matches!(e, Endpoint::Local(_))) {
        let unknown: String = unknown.iter().map(|(host, e)| format!("; {host}: {e}")).collect();
        return Err(format!("no endpoint is on this node (port {}); check the URLs and OBJELITH_LISTEN{unknown}", listen.port()));
    }
    for (host, e) in unknown {
        warn!("cannot resolve {host}, taking it for another node: {e}");
    }
    let remote = !nodes.is_empty();
    let mut out = out.into_iter();
    Ok(groups.iter().zip(pool_ids).map(|(g, id)| (out.by_ref().take(g.len()).collect(), remote.then_some(id))).collect())
}

pub struct Node {
    pub local: Vec<PathBuf>,
    keys: Vec<String>,
    /// The set id every node derives from the same endpoint list; `None` with no remote disks.
    pub set: Option<String>,
    /// Every node, in the order the endpoint list first names them: `None` for this one.
    pub peers: Vec<Option<Arc<Peer>>>,
    /// This node's place in `peers`.
    pub id: usize,
    /// The nodes that vote in Raft: the first this many of `peers`; by default, those of the
    /// first pool.
    pub voters: usize,
    pub raft: std::sync::OnceLock<std::sync::mpsc::Sender<crate::consensus::Input>>,
    /// Where the Raft driver keeps its state.
    pub raft_dir: std::sync::OnceLock<PathBuf>,
}

impl Node {
    pub fn new(pools: &[PoolSpec], voters: Option<usize>, previous: Option<&str>) -> Result<Node, String> {
        let endpoints = || pools.iter().flat_map(|p| &p.0);
        let local = endpoints().filter_map(|e| if let Endpoint::Local(p) = e { Some(p.clone()) } else { None }).collect();
        let remote = endpoints().find_map(|e| if let Endpoint::Remote { node, .. } = e { Some(node) } else { None });
        let mut peers: Vec<Option<Arc<Peer>>> = Vec::new();
        let mut id = None;
        let mut first_pool = 0;
        for (i, e) in endpoints().enumerate() {
            if i == pools[0].0.len() {
                first_pool = peers.len();
            }
            match e {
                Endpoint::Local(_) if id.is_none() => {
                    id = Some(peers.len());
                    peers.push(None);
                }
                Endpoint::Local(_) => {}
                Endpoint::Remote { node, .. } => {
                    if !peers.iter().flatten().any(|p| Arc::ptr_eq(p, node)) {
                        peers.push(Some(node.clone()));
                    }
                }
            }
        }
        if first_pool == 0 {
            first_pool = peers.len();
        }
        let set = remote.map(|n| n.set.clone());
        let voters = voters.unwrap_or(first_pool);
        if !(1..=peers.len()).contains(&voters) {
            return Err(format!("OBJELITH_VOTERS={voters}: there are {} nodes", peers.len()));
        }
        let keys = remote.map(|n| [Some(n.key.clone()), previous.map(|p| node_key(p, &n.set))].into_iter().flatten().collect()).unwrap_or_default();
        Ok(Node { local, keys, set, peers, id: id.unwrap_or(0), voters, raft: Default::default(), raft_dir: Default::default() })
    }
}

impl Node {
    /// `voters_setting` is OBJELITH_VOTERS.
    pub fn pools_whose_removal_changes_voters(&self, disks: &crate::erasure::Disks, voters_setting: Option<usize>) -> Vec<u16> {
        let node_of = |e: &Endpoint| match e {
            Endpoint::Local(_) => self.id,
            Endpoint::Remote { node, .. } => self.peers.iter().position(|p| p.as_ref().is_some_and(|p| Arc::ptr_eq(p, node))).expect("every remote disk's node is a peer"),
        };
        let pools: Vec<_> = disks.pools.iter().map(|p| (p.tag, p.disks().map(|d| node_of(&disks.endpoints[d])).collect())).collect();
        removals_changing_voters(&pools, voters_setting)
    }
}

/// `pools`: each pool's tag and the node of each of its disks, in endpoint order. Nodes vote in
/// the order the endpoints first name them; without `voters_setting`, those of the first pool.
fn removals_changing_voters(pools: &[(u16, Vec<usize>)], voters_setting: Option<usize>) -> Vec<u16> {
    let voters_without = |removed: Option<u16>| {
        let (mut order, mut first_pool) = (Vec::new(), None);
        for (_, nodes) in pools.iter().filter(|(tag, _)| Some(*tag) != removed) {
            for &n in nodes {
                if !order.contains(&n) {
                    order.push(n);
                }
            }
            first_pool.get_or_insert(order.len());
        }
        order.truncate(voters_setting.or(first_pool).unwrap_or(0));
        order
    };
    let voters = voters_without(None);
    pools.iter().map(|(tag, _)| *tag).filter(|&tag| voters_without(Some(tag)) != voters).collect()
}

/// Whether `host` resolves to an address of this machine: binding to it succeeds only then.
fn is_local(host: &str) -> io::Result<bool> {
    let addrs = (host, 0).to_socket_addrs()?;
    Ok(addrs.into_iter().any(|a| TcpListener::bind(a).is_ok()))
}


/// How long a connection to a node may make no progress, reading or writing, before it fails:
/// a node that hangs fails the requests to it, which then go to other disks, rather than
/// stalling them. Long enough for a node's fsync of a large shard.
// Fixed limits; make them settings if slow disks or links need more.
const STALL: Duration = Duration::from_secs(60);
/// How long a request waits before the node is pinged, how often then, and how long a ping
/// may take: a node that stops answering fails its requests in seconds, while one that answers
/// is slow, not hung, and its requests go on up to the stall limit.
const PING_AFTER: Duration = Duration::from_secs(5);
const PING_LIMIT: Duration = Duration::from_secs(5);
/// How long connecting to a node may take: milliseconds on a working network, while a hung
/// node's full accept queue drops the connection silently.
const CONNECT: Duration = Duration::from_secs(3);
/// How long a shard read or length may take in all: a block's shard, never large, so a node
/// slower than this is better read around, from parity.
const SMALL: Duration = Duration::from_secs(10);

async fn within<T>(base: &str, limit: Duration, f: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    tokio::time::timeout(limit, f).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("{base}: no answer in {limit:?}")))?
}

/// A connection that fails once a read or write has waited `limit` with no progress in either
/// direction. Bytes moved either way restart the clock, so a slow upload that moves keeps
/// going; a flush does not, since hyper flushes on every wakeup, the timer's own included.
pub(crate) struct Stall<T> {
    io: T,
    limit: Duration,
    timer: Pin<Box<tokio::time::Sleep>>,
    /// The clock runs from here. hyper waits for a response on the read it polled before
    /// sending the request, so the deadline must follow the last bytes, not the last poll.
    moved_at: tokio::time::Instant,
}

impl<T> Stall<T> {
    pub(crate) fn new(io: T, limit: Duration) -> Self {
        let now = tokio::time::Instant::now();
        Stall { io, limit, timer: Box::pin(tokio::time::sleep_until(now + limit)), moved_at: now }
    }

    fn watch<R>(&mut self, cx: &mut Context<'_>, poll: Poll<io::Result<R>>, moved: bool) -> Poll<io::Result<R>> {
        if poll.is_ready() {
            if moved {
                self.moved_at = tokio::time::Instant::now();
            }
            return poll;
        }
        let deadline = self.moved_at + self.limit;
        if self.timer.deadline() != deadline {
            self.timer.as_mut().reset(deadline);
        }
        match self.timer.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, format!("no progress in {:?}", self.limit)))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Stall<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
        let poll = Pin::new(&mut self.io).poll_read(cx, buf);
        self.watch(cx, poll, true)
    }
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Stall<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.io).poll_write(cx, data);
        let moved = matches!(poll, Poll::Ready(Ok(n)) if n > 0);
        self.watch(cx, poll, moved)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let poll = Pin::new(&mut self.io).poll_flush(cx);
        self.watch(cx, poll, false)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

pub struct Peer {
    pub base: String,
    host: String,
    port: u16,
    tls: bool,
    key: String,
    set: String,
    host_hdr: hyper::header::HeaderValue,
    auth_hdr: hyper::header::HeaderValue,
    set_hdr: hyper::header::HeaderValue,
    /// Idle connections.
    pool: Mutex<Vec<SendRequest<Body>>>,
    /// Whether the last Raft message to the node got through.
    pub reachable: std::sync::atomic::AtomicBool,
    /// Whether this node's Raft driver sees the node as the leader.
    pub leads: std::sync::atomic::AtomicBool,
}

impl Peer {
    pub(crate) fn new(base: String, host: String, port: u16, tls: bool, key: String, set: String) -> Result<Peer, String> {
        let host_port = base.split("://").nth(1).unwrap_or_default();
        let host_hdr = host_port.parse().map_err(|e| format!("bad host header {host_port}: {e}"))?;
        let auth_hdr = format!("Node {key}").parse().map_err(|e| format!("bad auth header: {e}"))?;
        let set_hdr = set.parse().map_err(|e| format!("bad set header: {e}"))?;
        Ok(Peer { base, host, port, tls, key, set, host_hdr, auth_hdr, set_hdr, pool: Mutex::new(Vec::new()), reachable: true.into(), leads: false.into() })
    }
}

pub enum Chunk {
    Data(Bytes),
    /// The body is whole. A channel closed without this fails the request, so no partial shard or
    /// object is kept.
    End,
}

/// A request body fed by a channel.
pub(crate) struct ChannelBody(pub(crate) mpsc::Receiver<Chunk>);

impl hyper::body::Body for ChannelBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        self.0.poll_recv(cx).map(|c| match c {
            Some(Chunk::End) => None,
            Some(Chunk::Data(b)) => Some(Ok(Frame::data(b))),
            None => Some(Err(io::Error::other("the upload was abandoned"))),
        })
    }
}

fn not_found(res: &Response<Incoming>) -> bool {
    res.status() == StatusCode::NOT_FOUND
}

impl Peer {
    async fn send(&self, method: Method, path: &str, id: u128, extra: &str, headers: HeaderMap, body: Body) -> io::Result<Response<Incoming>> {
        let read = matches!(method, Method::GET | Method::HEAD);
        let uri = format!("/_node/v1/shard?disk={}&id={id:032x}{extra}", utf8_percent_encode(path, NON_ALPHANUMERIC));
        let res = self.request(method, &uri, headers, body).await?;
        if !res.status().is_success() && !(read && not_found(&res)) {
            return Err(status_error(&self.base, res).await);
        }
        Ok(res)
    }

    pub async fn request(&self, method: Method, uri: &str, headers: HeaderMap, body: Body) -> io::Result<Response<Incoming>> {
        tokio::select! {
            res = self.request_unwatched(method, uri, headers, body) => res,
            e = self.hung() => Err(e),
        }
    }

    /// Resolves once the node fails a ping, sent every [`PING_AFTER`].
    async fn hung(&self) -> io::Error {
        loop {
            tokio::time::sleep(PING_AFTER).await;
            let ping = self.request_unwatched(Method::GET, "/_health/live", HeaderMap::new(), empty());
            match tokio::time::timeout(PING_LIMIT, ping).await {
                Ok(Ok(res)) if res.status().is_success() => {}
                Ok(Ok(res)) => return io::Error::other(format!("{}: a ping answered {}", self.base, res.status())),
                Ok(Err(e)) => return io::Error::other(format!("{}: a ping failed: {e}", self.base)),
                Err(_) => return io::Error::new(io::ErrorKind::TimedOut, format!("{}: no answer to a ping in {PING_LIMIT:?}", self.base)),
            }
        }
    }

    async fn request_unwatched(&self, method: Method, uri: &str, headers: HeaderMap, body: Body) -> io::Result<Response<Incoming>> {
        let mut req = Request::builder().method(method).uri(uri).body(body).map_err(io::Error::other)?;
        *req.headers_mut() = headers;
        let h = req.headers_mut();
        h.insert(header::HOST, self.host_hdr.clone());
        h.insert(header::AUTHORIZATION, self.auth_hdr.clone());
        h.insert("x-objelith-set", self.set_hdr.clone());
        // An idle connection the node has closed fails before the request goes out; the request
        // comes back and goes on a new connection.
        // One whose last answer is still arriving, such as a trace, would hold the request up.
        let mut idle = {
            let mut pool = self.pool.lock().expect("pool lock");
            pool.retain(|s| !s.is_closed());
            pool.iter().rposition(|s| s.is_ready()).map(|i| pool.swap_remove(i))
        };
        let (res, sender) = loop {
            let reused = idle.is_some();
            let mut sender = match idle.take() {
                Some(s) => s,
                None => self.connect().await?,
            };
            match sender.try_send_request(req).await {
                Ok(res) => break (res, sender),
                Err(mut e) => match e.take_message() {
                    Some(r) if reused => req = r,
                    _ => return Err(io::Error::other(format!("{}: {}", self.base, e.into_error()))),
                },
            }
        };
        self.pool.lock().expect("pool lock").push(sender);
        Ok(res)
    }

    pub async fn post_stream(&self, uri: &str, rx: mpsc::Receiver<Chunk>) -> io::Result<()> {
        let res = self.request(Method::POST, uri, HeaderMap::new(), Body::boxed(ChannelBody(rx).boxed_unsync())).await?;
        if !res.status().is_success() {
            return Err(status_error(&self.base, res).await);
        }
        Ok(())
    }

    pub async fn post(&self, uri: &str, headers: HeaderMap, body: Vec<u8>) -> io::Result<Response<Incoming>> {
        let res = self.request(Method::POST, uri, headers, crate::s3::full(body)).await?;
        if !res.status().is_success() {
            return Err(status_error(&self.base, res).await);
        }
        Ok(res)
    }

    async fn connect(&self) -> io::Result<SendRequest<Body>> {
        let io = within(&self.base, CONNECT, tls::connect(&self.host, self.port, self.tls)).await?;
        let (s, conn) = hyper::client::conn::http1::handshake(TokioIo::new(Stall::new(io, STALL))).await.map_err(io::Error::other)?;
        tokio::spawn(async move { drop(conn.await) });
        Ok(s)
    }

    /// Writes a whole shard file from the chunks `rx` delivers, replacing any old one, durably.
    pub async fn put(&self, path: &str, id: u128, rx: mpsc::Receiver<Chunk>) -> io::Result<()> {
        self.send(Method::PUT, path, id, "", HeaderMap::new(), Body::boxed(ChannelBody(rx).boxed_unsync())).await.map(drop)
    }

    pub async fn read(&self, path: &str, id: u128, at: u64, n: usize) -> io::Result<Option<Bytes>> {
        within(&self.base, SMALL, self.read_unlimited(path, id, at, n)).await
    }

    async fn read_unlimited(&self, path: &str, id: u128, at: u64, n: usize) -> io::Result<Option<Bytes>> {
        let mut h = HeaderMap::new();
        h.insert(header::RANGE, format!("bytes={at}-{}", at + n as u64 - 1).parse().map_err(io::Error::other)?);
        let res = self.send(Method::GET, path, id, "", h, empty()).await?;
        if not_found(&res) {
            return Ok(None);
        }
        let mut buf = Vec::with_capacity(n);
        let mut body = res.into_body();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(io::Error::other)?;
            if let Ok(data) = frame.into_data() {
                if buf.len() + data.len() > n {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{}: oversized shard read", self.base)));
                }
                buf.extend_from_slice(&data);
            }
        }
        if buf.len() != n {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, format!("{}: short shard read", self.base)));
        }
        Ok(Some(Bytes::from(buf)))
    }

    pub async fn len(&self, path: &str, id: u128) -> io::Result<Option<u64>> {
        let res = within(&self.base, SMALL, self.send(Method::HEAD, path, id, "", HeaderMap::new(), empty())).await?;
        if not_found(&res) {
            return Ok(None);
        }
        let len = res.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok());
        len.map(Some).ok_or_else(|| io::Error::other(format!("{}: no shard length", self.base)))
    }

    async fn get(&self, uri: &str) -> io::Result<Bytes> {
        let res = self.request(Method::GET, uri, HeaderMap::new(), empty()).await?;
        if !res.status().is_success() {
            return Err(status_error(&self.base, res).await);
        }
        Ok(res.into_body().collect().await.map_err(io::Error::other)?.to_bytes())
    }

    /// The node's part of a diagnostics bundle, as JSON.
    pub async fn diag(&self) -> io::Result<Bytes> {
        self.get("/_node/v1/diag").await
    }

    pub fn host_port(&self) -> &str {
        self.base.split("://").nth(1).unwrap_or_default()
    }

    pub async fn status(&self) -> io::Result<NodeStatus> {
        serde_json::from_slice(&self.get("/_node/v1/status").await?).map_err(io::Error::other)
    }

    pub async fn samples(&self) -> io::Result<Vec<crate::metrics::Point>> {
        serde_json::from_slice(&self.get("/_node/v1/samples").await?).map_err(io::Error::other)
    }

    pub async fn queue_errors(&self) -> io::Result<std::collections::BTreeMap<String, String>> {
        serde_json::from_slice(&self.get("/_node/v1/queue-errors").await?).map_err(io::Error::other)
    }

    pub async fn metrics(&self) -> io::Result<Bytes> {
        self.get("/_node/v1/metrics").await
    }

    pub async fn profile_json(&self, seconds: &str) -> io::Result<Bytes> {
        let res = self.post(&format!("/_node/v1/profile/{}", utf8_percent_encode(seconds, NON_ALPHANUMERIC)), HeaderMap::new(), Vec::new()).await?;
        Ok(res.into_body().collect().await.map_err(io::Error::other)?.to_bytes())
    }

    pub async fn restart(&self) -> io::Result<()> {
        self.post("/_node/v1/restart", HeaderMap::new(), Vec::new()).await.map(drop)
    }

    /// Bytes free on disk `path`, and its size; a node of an older version tells only the first.
    pub async fn free(&self, path: &str) -> io::Result<(u64, Option<u64>)> {
        let body = self.get(&format!("/_node/v1/df?disk={}&total=1", utf8_percent_encode(path, NON_ALPHANUMERIC))).await?;
        let parse = |b: &str| {
            let mut n = b.split(' ').map(str::parse::<u64>);
            let free = n.next()?.ok()?;
            let total = n.next().transpose().ok()?;
            n.next().is_none().then_some((free, total))
        };
        std::str::from_utf8(&body).ok().and_then(parse).ok_or_else(|| io::Error::other(format!("{}: bad free space answer", self.base)))
    }

    /// How fast disk `path` writes and reads, in bytes a second: see [`crate::erasure::speed`].
    pub async fn speed(&self, path: &str, bytes: u64) -> io::Result<(f64, f64)> {
        let body = self.get(&format!("/_node/v1/speed?disk={}&bytes={bytes}", utf8_percent_encode(path, NON_ALPHANUMERIC))).await?;
        let parse = |b: &str| b.split_once(' ').and_then(|(w, r)| Some((w.parse().ok()?, r.parse().ok()?)));
        std::str::from_utf8(&body).ok().and_then(parse).ok_or_else(|| io::Error::other(format!("{}: bad disk speed answer", self.base)))
    }

    /// Whether disk `path` holds any shard file, finished or still being written.
    pub async fn holds_shards(&self, path: &str) -> io::Result<bool> {
        let body = self.get(&format!("/_node/v1/holds?disk={}", utf8_percent_encode(path, NON_ALPHANUMERIC))).await?;
        Ok(body.as_ref() != b"0")
    }

    /// Whether the node keeps its Raft state on disk `path`.
    pub async fn keeps_raft(&self, path: &str) -> io::Result<bool> {
        let body = self.get(&format!("/_node/v1/keeps-raft?disk={}", utf8_percent_encode(path, NON_ALPHANUMERIC))).await?;
        Ok(body.as_ref() != b"0")
    }

    /// Shard files on disk `path` last written over `age` ago: (id, bytes). The node removes its
    /// temporary files that old.
    pub async fn old_shards(&self, path: &str, age: Duration) -> io::Result<Vec<(u128, u64)>> {
        let body = self.get(&format!("/_node/v1/shards?disk={}&older={}", utf8_percent_encode(path, NON_ALPHANUMERIC), age.as_secs())).await?;
        let bad = || io::Error::other(format!("{}: bad shard list", self.base));
        let parse = |l: &str| {
            let (id, len) = l.split_once(' ')?;
            Some((u128::from_str_radix(id, 16).ok()?, len.parse().ok()?))
        };
        std::str::from_utf8(&body).map_err(|_| bad())?.lines().map(|l| parse(l).ok_or_else(bad)).collect()
    }

    /// Which of blobs `ids` a read on the node streams.
    pub async fn reading(&self, ids: &[u128]) -> io::Result<Vec<u128>> {
        let res = self.post("/_node/v1/reading", HeaderMap::new(), hex_lines(ids).into_bytes()).await?;
        let body = res.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
        parse_hex_lines(&body).ok_or_else(|| io::Error::other(format!("{}: bad list of blobs being read", self.base)))
    }

    pub async fn small(&self, bucket: &str, key: &str, seq: u64) -> io::Result<Vec<u8>> {
        let enc = |s| utf8_percent_encode(s, NON_ALPHANUMERIC);
        self.get(&format!("/_node/v1/small?bucket={}&key={}&seq={seq}", enc(bucket), enc(key))).await.map(|b| b.to_vec())
    }

    pub async fn remove(&self, path: &str, id: u128) -> io::Result<()> {
        self.send(Method::DELETE, path, id, "", HeaderMap::new(), empty()).await.map(drop)
    }

    /// Copies shard `from` to `to` durably. False if there was no `from` to copy.
    pub async fn copy(&self, path: &str, from: u128, to: u128) -> io::Result<bool> {
        let res = self.send(Method::POST, path, to, &format!("&copy-from={from:032x}"), HeaderMap::new(), empty()).await?;
        Ok(res.status() != StatusCode::NO_CONTENT)
    }
}

#[derive(Debug)]
pub struct DiskError(String);

impl std::fmt::Display for DiskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DiskError {}

/// An error for an unwanted answer, with its status and body. A 404 is NotFound, as for a local
/// file: a missing shard, or a shard write's temporary file the node's orphan sweep removed. A
/// node answers a disk it doesn't have, or one it can't write, with a 500.
async fn status_error(base: &str, res: Response<Incoming>) -> io::Error {
    let status = res.status();
    let body = res.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();
    let message = format!("{base}: {status} {}", String::from_utf8_lossy(&body).trim());
    match status {
        StatusCode::INTERNAL_SERVER_ERROR => io::Error::other(DiskError(message)),
        StatusCode::SERVICE_UNAVAILABLE => io::Error::new(io::ErrorKind::ResourceBusy, message),
        StatusCode::INSUFFICIENT_STORAGE => io::Error::new(io::ErrorKind::StorageFull, message),
        StatusCode::NOT_FOUND => io::Error::new(io::ErrorKind::NotFound, message),
        _ => io::Error::other(message),
    }
}

fn empty() -> Body {
    crate::s3::empty()
}

pub fn reply(status: StatusCode, body: impl Into<Bytes>) -> Response<Body> {
    let mut res = Response::new(crate::s3::full(body));
    *res.status_mut() = status;
    res
}

/// Serves this node to the other nodes of the set: its disks, through `GET`/`HEAD`/`PUT`/
/// `DELETE` `/_node/v1/shard?disk=<path>&id=<hex>` and `POST` with `&copy-from=<hex>` to copy,
/// `POST /_node/v1/reading` with blob ids, a hex one a line, for those its reads stream,
/// `GET /_node/v1/df?disk=<path>` for its free bytes (`&total=1`: then a space and its size),
/// `GET /_node/v1/speed?disk=<path>&bytes=<n>` for its write and read speeds over a file of `n` bytes, `GET /_node/v1/shards?disk=<path>&older=<s>`
/// for its shard files last written over `s` seconds ago, one `<id> <bytes>` line each (it
/// removes its temporary files that old), `GET /_node/v1/logs` for its messages (see [`crate::log`]),
/// `GET /_node/v1/diag` for its part of a diagnostics bundle (see [`crate::diag`]), `POST /_node/v1/rate`
/// for what another node charged rate limits (see [`crate::rate`]), `GET /_node/v1/status` for its
/// [`NodeStatus`], `POST /_node/v1/restart` to restart it, `GET /_node/v1/trace`, `/_node/v1/metrics`
/// and `/_node/v1/samples` for its live requests, metrics and graph data, `/_node/v1/queue-errors`
/// for why its deliveries wait, `GET
/// /_node/v1/small?bucket=<name>&key=<key>&seq=<n>` for a small version's stored body, `POST
/// /_node/v1/profile/<seconds>` for a CPU profile, and its Raft driver, through
/// `/_node/v1/raft` and `/_node/v1/propose`.
pub async fn handle(node: &Node, st: &crate::s3::State, req: Request<Incoming>) -> Response<Body> {
    let Some(set) = node.set.as_ref().filter(|_| authorized(req.headers(), &node.keys)) else {
        return reply(StatusCode::FORBIDDEN, "not a node of this set: the node key differs; every node needs the same OBJELITH_NODE_SECRET (or, without it, OBJELITH_SECRET_KEY)");
    };
    if req.headers().get("x-objelith-set").is_none_or(|s| s.as_bytes() != set.as_bytes()) {
        return reply(StatusCode::CONFLICT, "this node runs with another endpoint list or OBJELITH_VOTERS");
    }
    let res = match req.uri().path() {
        "/_node/v1/raft" | "/_node/v1/propose" | "/_node/v1/read-index" | "/_node/v1/snapshot" => crate::consensus::handle(node, req).await,
        "/_node/v1/reading" => reading(req).await,
        "/_node/v1/rate" => charged(req).await,
        "/_node/v1/logs" => {
            let after = req.uri().query().and_then(|q| q.strip_prefix("after="));
            Ok(Response::new(heartbeats(crate::log::here(after), STALL / 3)))
        },
        "/_node/v1/status" => Ok(json(&status())),
        "/_node/v1/restart" if req.method() == Method::POST => {
            info!("restarting, as another node was asked to do");
            crate::restart_soon();
            Ok(reply(StatusCode::OK, ""))
        }
        "/_node/v1/trace" => Ok(Response::new(heartbeats(crate::audit::trace_here(), STALL / 3))),
        "/_node/v1/small" => small(&req, &st.store).await,
        "/_node/v1/samples" => Ok(json(&crate::metrics::history())),
        "/_node/v1/queue-errors" => Ok(json(&crate::notify::errors(&st.store))),
        "/_node/v1/metrics" => crate::s3::metrics_response(st, true).await.or_else(refused),
        p if p.starts_with("/_node/v1/profile/") && req.method() == Method::POST => crate::admin::profile(&p["/_node/v1/profile/".len()..]).await.map(|p| json(&p)).or_else(refused),
        "/_node/v1/diag" => Ok(reply(StatusCode::OK, crate::diag::node(&node.local).to_string())),
        _ => serve(req, &st.store.disks).await,
    };
    match res {
        Ok(res) => res,
        Err(e) if e.kind() == io::ErrorKind::NotFound => reply(StatusCode::NOT_FOUND, ""),
        Err(e) if crate::erasure::is_full(&e) => reply(StatusCode::INSUFFICIENT_STORAGE, e.to_string()),
        Err(e) => reply(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

fn json(v: &impl serde::Serialize) -> Response<Body> {
    reply(StatusCode::OK, serde_json::to_vec(v).expect("JSON values serialize"))
}

fn refused(e: crate::s3::S3Error) -> io::Result<Response<Body>> {
    Ok(reply(e.status, e.message))
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct NodeStatus {
    version: String,
    started: String,
    applied: u64,
    #[serde(default)]
    pub past_1_0_2: bool,
}

pub fn status() -> NodeStatus {
    NodeStatus {
        version: env!("CARGO_PKG_VERSION").to_owned(),
        started: crate::s3::iso8601(*crate::STARTED_UNIX_MS),
        applied: crate::consensus::LAST_APPLIED_INDEX.load(std::sync::atomic::Ordering::Relaxed),
        past_1_0_2: true,
    }
}

/// `body`, a stream of lines, with a blank one each time it is quiet for `every`: the node reading
/// it takes [`STALL`] of silence for a hang.
fn heartbeats(mut body: Body, every: Duration) -> Body {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            let line = tokio::select! {
                frame = body.frame() => match frame.and_then(|f| f.ok()?.into_data().ok()) {
                    Some(line) => line,
                    None => return,
                },
                () = tokio::time::sleep(every) => Bytes::from_static(b"\n"),
                () = tx.closed() => return,
            };
            if tx.send(line).await.is_err() {
                return;
            }
        }
    });
    crate::audit::lines(rx)
}

async fn reading(req: Request<Incoming>) -> io::Result<Response<Body>> {
    let body = req.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
    let ids = parse_hex_lines(&body).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "bad blob ids"))?;
    Ok(reply(StatusCode::OK, hex_lines(&crate::erasure::read_here(&ids))))
}

async fn charged(req: Request<Incoming>) -> io::Result<Response<Body>> {
    let body = req.into_body().collect().await.map_err(io::Error::other)?.to_bytes();
    crate::rate::charged_elsewhere(crate::codec::decode(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?);
    Ok(reply(StatusCode::OK, ""))
}

fn hex_lines(ids: &[u128]) -> String {
    ids.iter().map(|id| format!("{id:032x}\n")).collect()
}

fn parse_hex_lines(body: &[u8]) -> Option<Vec<u128>> {
    std::str::from_utf8(body).ok()?.lines().map(|l| u128::from_str_radix(l, 16).ok()).collect()
}

fn query(req: &Request<Incoming>) -> Vec<(String, String)> {
    let pairs = req.uri().query().unwrap_or_default().split('&').filter_map(|p| p.split_once('='));
    pairs.map(|(k, v)| (k.to_owned(), percent_decode_str(v).decode_utf8_lossy().into_owned())).collect()
}

async fn small(req: &Request<Incoming>, store: &crate::store::Store) -> io::Result<Response<Body>> {
    let [bucket, key, seq] = ["bucket", "key", "seq"].map(|k| query(req).into_iter().find(|(n, _)| n == k).map_or(String::new(), |(_, v)| v));
    let (seq, store) = (seq.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "bad sequence number"))?, store.clone());
    let body = tokio::task::spawn_blocking(move || store.small_body(&bucket, &key, seq)).await.map_err(io::Error::other)?.map_err(|e| io::Error::other(e.message))?;
    body.map(|b| reply(StatusCode::OK, b)).ok_or_else(|| io::ErrorKind::NotFound.into())
}

async fn serve(req: Request<Incoming>, disks: &crate::erasure::Disks) -> io::Result<Response<Body>> {
    let q = query(&req);
    let get = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let bad = |m: &str| io::Error::new(io::ErrorKind::InvalidInput, m.to_owned());
    let wanted = |d: &usize| disks.local(*d).is_some_and(|p| Some(p.to_string_lossy().as_ref()) == get("disk"));
    let d = (0..disks.len()).find(wanted).ok_or_else(|| io::Error::other("no such disk"))?;
    let disk = disks.local(d).expect("found among the local disks").to_owned();
    let online = || if disks.is_online(d) { Ok(()) } else { Err(io::Error::other("the disk is offline")) };
    if req.uri().path() == "/_node/v1/df" {
        online()?;
        let dir = disk.clone();
        let (free, total) = tokio::task::spawn_blocking(move || crate::erasure::free_bytes(&dir)).await.map_err(io::Error::other)??;
        // Nodes of older versions ask without `total` and expect one number.
        return Ok(reply(StatusCode::OK, if get("total").is_some() { format!("{free} {total}") } else { free.to_string() }));
    }
    if req.uri().path() == "/_node/v1/speed" {
        let dir = disk.clone();
        let bytes = get("bytes").and_then(|b| b.parse().ok()).unwrap_or(crate::erasure::SPEED_TEST_BYTES);
        let (write, read) = tokio::task::spawn_blocking(move || crate::erasure::speed(&dir, bytes)).await.map_err(io::Error::other)??;
        return Ok(reply(StatusCode::OK, format!("{write} {read}")));
    }
    if req.uri().path() == "/_node/v1/holds" {
        let dir = disk.clone();
        let holds = tokio::task::spawn_blocking(move || crate::erasure::holds_shards(&dir)).await.map_err(io::Error::other)??;
        return Ok(reply(StatusCode::OK, if holds { "1" } else { "0" }.to_owned()));
    }
    if req.uri().path() == "/_node/v1/keeps-raft" {
        return Ok(reply(StatusCode::OK, if disk.join("raft").exists() { "1" } else { "0" }.to_owned()));
    }
    if req.uri().path() == "/_node/v1/shards" {
        let age = Duration::from_secs(get("older").and_then(|s| s.parse().ok()).ok_or_else(|| bad("bad age"))?);
        let dir = disk.clone();
        let shards = tokio::task::spawn_blocking(move || crate::erasure::old_shards(&dir, age)).await.map_err(io::Error::other)??;
        return Ok(reply(StatusCode::OK, shards.iter().map(|(id, len)| format!("{id:032x} {len}\n")).collect::<String>()));
    }
    let id = u128::from_str_radix(get("id").unwrap_or_default(), 16).map_err(|_| bad("bad shard id"))?;
    let path = crate::erasure::shard_path(&disk, id);
    match *req.method() {
        Method::GET => {
            let range = req.headers().get(header::RANGE).and_then(|v| v.to_str().ok()?.strip_prefix("bytes=")?.split_once('-').map(|(a, b)| (a.parse::<u64>().ok(), b.parse::<u64>().ok())));
            let Some((Some(a), Some(b))) = range else { return Err(bad("reads need a byte range")) };
            let n = (b + 1).checked_sub(a).ok_or_else(|| bad("empty range"))? as usize;
            let buf = tokio::task::spawn_blocking(move || {
                use std::os::unix::fs::FileExt;
                let mut buf = crate::erasure::read_buf(n);
                std::fs::File::open(&path)?.read_exact_at(buf.as_mut(), a)?;
                Ok::<_, io::Error>(Bytes::from_owner(buf))
            })
            .await
            .map_err(io::Error::other)??;
            Ok(reply(StatusCode::PARTIAL_CONTENT, buf))
        }
        Method::HEAD => {
            let len = tokio::fs::metadata(&path).await?.len();
            let mut res = reply(StatusCode::OK, "");
            res.headers_mut().insert(header::CONTENT_LENGTH, len.into());
            Ok(res)
        }
        Method::PUT => {
            online()?;
            let tmp = path.with_extension(format!("put-{:016x}", uuid::Uuid::new_v4().as_u128() as u64));
            let (t, dir) = (tmp.clone(), disk.clone());
            let file = tokio::task::spawn_blocking(move || crate::erasure::room_on(&dir).and_then(|()| std::fs::File::create(&t))).await.map_err(io::Error::other)?;
            let file = file.map_err(|e| {
                // A shard directory gone (as on a disk that is unmounted) fails the disk, unlike a 404.
                let kind = if e.kind() == io::ErrorKind::NotFound { io::ErrorKind::Other } else { e.kind() };
                let e = io::Error::new(kind, format!("cannot create {}: {e}", tmp.display()));
                disks.write_failed(d, &e);
                e
            })?;
            let mut body = req.into_body();
            let (t, p) = (tmp.clone(), path.clone());
            let res: io::Result<()> = async move {
                // Frames are small: writing each in a blocking task of its own costs more CPU than
                // the write. So a task writes 1 MiB of them, and the last one makes the shard
                // durable under its name.
                const CHUNK: usize = 1 << 20;
                let (mut file, mut buf, mut len) = (crate::erasure::Direct::new(file), Vec::<Bytes>::new(), 0);
                loop {
                    let frame = body.frame().await.transpose().map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e))?;
                    let end = frame.is_none();
                    if let Some(data) = frame.and_then(|f| f.into_data().ok()) {
                        len += data.len();
                        buf.push(data);
                    }
                    if len < CHUNK && !end {
                        continue;
                    }
                    let (t, p, dir) = (t.clone(), p.clone(), disk.clone());
                    (file, buf) = tokio::task::spawn_blocking(move || {
                        crate::erasure::room_on(&dir)?;
                        let mut file = file;
                        for b in &buf {
                            file.write(b)?;
                        }
                        if end {
                            file.finish()?;
                            std::fs::rename(&t, &p)?;
                            std::fs::File::open(p.parent().expect("shard paths have a parent"))?.sync_all()?;
                        }
                        buf.clear();
                        Ok::<_, io::Error>((file, buf))
                    })
                    .await
                    .map_err(io::Error::other)??;
                    len = 0;
                    if end {
                        return Ok(());
                    }
                }
            }
            .await;
            if let Err(e) = &res {
                let _ = tokio::fs::remove_file(&tmp).await; // the error at hand is the one to report
                // Not found: the orphan sweep removed the file of a write idle for over an hour.
                if !matches!(e.kind(), io::ErrorKind::ConnectionAborted | io::ErrorKind::NotFound) {
                    disks.write_failed(d, e);
                }
            }
            res.map(|()| reply(StatusCode::OK, ""))
        }
        Method::DELETE => match tokio::fs::remove_file(&path).await {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(reply(StatusCode::NO_CONTENT, "")),
        },
        Method::POST => {
            let from = u128::from_str_radix(get("copy-from").unwrap_or_default(), 16).map_err(|_| bad("bad copy-from id"))?;
            let copy = async {
                crate::erasure::room_on(&disk)?;
                match tokio::fs::copy(crate::erasure::shard_path(&disk, from), &path).await {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(StatusCode::NO_CONTENT),
                    res => res?,
                };
                tokio::fs::File::open(&path).await?.sync_data().await?;
                sync_dir(&path).await?;
                Ok(StatusCode::OK)
            };
            copy.await.inspect_err(|e| disks.write_failed(d, e)).map(|status| reply(status, ""))
        }
        _ => Err(bad("unsupported method")),
    }
}

async fn sync_dir(path: &std::path::Path) -> io::Result<()> {
    tokio::fs::File::open(path.parent().expect("shard paths have a parent")).await?.sync_all().await
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_node_starts_while_the_name_of_another_does_not_resolve() {
        let listen = "127.0.0.1:9001".parse().unwrap();
        let pools = endpoints(&["http://127.0.0.1:9001/a".into(), "http://gone.invalid:9001/b".into()], listen, "s", None).unwrap();
        assert!(matches!(&pools[0].0[..], [Endpoint::Local(_), Endpoint::Remote { .. }]));
        let e = endpoints(&["http://gone.invalid:9001/b".into()], listen, "s", None).err().unwrap();
        assert!(e.contains("gone.invalid"), "{e}");
    }

    #[tokio::test]
    async fn quiet_streams_get_blank_lines_between_their_own() {
        let (tx, rx) = mpsc::channel(1);
        let mut body = heartbeats(crate::audit::lines(rx), Duration::from_millis(20));
        let mut next = async || body.frame().await.map(|f| f.unwrap().into_data().unwrap());
        assert_eq!(next().await.unwrap(), "\n");
        tx.send(Bytes::from_static(b"line\n")).await.unwrap();
        while next().await.unwrap() != "line\n" {}
        assert_eq!(next().await.unwrap(), "\n");
        drop(tx);
        while next().await.is_some() {}
    }

    #[tokio::test]
    async fn a_connection_without_progress_fails_and_one_with_progress_lives() {
        use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
        let limit = super::Duration::from_millis(200);
        let (near, mut far) = tokio::io::duplex(64);
        let mut conn = super::Stall::new(near, limit);
        let feed = tokio::spawn(async move {
            for _ in 0..5 {
                tokio::time::sleep(limit / 2).await;
                far.write_all(b"x").await.unwrap();
            }
            far
        });
        let mut got = [0; 5];
        conn.read_exact(&mut got).await.expect("a connection that moves lives");
        let _far = feed.await.unwrap();
        let err = conn.read(&mut got).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);

        // As hyper waits for a response: a flush, then a read, on every wakeup.
        let (near, _far) = tokio::io::duplex(64);
        let mut conn = super::Stall::new(near, limit);
        let mut buf = [0; 1];
        let waited = std::future::poll_fn(|cx| {
            let _ = std::pin::Pin::new(&mut conn).poll_flush(cx);
            std::pin::Pin::new(&mut conn).poll_read(cx, &mut tokio::io::ReadBuf::new(&mut buf))
        });
        let err = tokio::time::timeout(limit * 5, waited).await.expect("flushes kept a dead connection alive").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn a_request_to_a_silent_node_fails_one_limit_after_its_last_bytes() {
        let limit = Duration::from_millis(200);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accepts and then neither reads nor answers, as a frozen node's kernel does.
        let _silent = tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                held.push(listener.accept().await.unwrap());
            }
        });
        let io = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(Stall::new(io, limit))).await.unwrap();
        tokio::spawn(conn);
        let req = Request::builder().method(Method::PUT).uri("/x").header(header::HOST, "x").body(crate::s3::full(Bytes::from_static(b"shard"))).unwrap();
        let sent = std::time::Instant::now();
        assert!(sender.send_request(req).await.is_err());
        let took = sent.elapsed();
        assert!(took >= limit && took < limit * 3 / 2, "failed after {took:?}, want one limit of {limit:?}");
    }

    use super::*;

    #[tokio::test]
    async fn a_slow_node_that_answers_pings_keeps_its_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Answers pings at once and anything else after the first ping.
        tokio::spawn(async move {
            loop {
                let (mut c, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let (mut head, mut buf) = (Vec::new(), [0; 1024]);
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        let n = c.read(&mut buf).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        head.extend_from_slice(&buf[..n]);
                    }
                    if !head.starts_with(b"GET /_health/live ") {
                        tokio::time::sleep(PING_AFTER + Duration::from_secs(1)).await;
                    }
                    c.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
                });
            }
        });
        let peer = Peer::new(format!("http://127.0.0.1:{port}"), "127.0.0.1".into(), port, false, "k".into(), "s".into()).unwrap();
        let sent = std::time::Instant::now();
        let res = peer.request(Method::POST, "/slow", HeaderMap::new(), empty()).await.expect("a slow node that answers pings is waited for");
        assert!(res.status().is_success() && sent.elapsed() > PING_AFTER);
    }

    #[test]
    fn node_keys_come_from_the_node_secret_alone() {
        const NS: &str = "node-secret-0123456789";
        let secret = |root, node| node_secrets(root, node, None).map(|s| s.0);
        assert_eq!(secret("rootsecret", None), Ok("rootsecret"));
        assert_eq!(secret("rootsecret", Some("")), Ok("rootsecret"), "empty is unset");
        assert!(secret("rootsecret", Some("fifteen-chars..")).is_err(), "too short");
        assert!(secret(NS, Some(NS)).is_err(), "the root secret again");
        assert_eq!(secret("rootsecret", Some(NS)), Ok(NS));

        let key = |root, node| node_key(secret(root, node).unwrap(), "set");
        assert_eq!(key("rootsecret-a", Some(NS)), key("rootsecret-b", Some(NS)), "a new root secret changed the node key");
        assert_ne!(key("rootsecret-a", None), key("rootsecret-b", None));
        assert_ne!(key("rootsecret-a", Some(NS)), key("rootsecret-a", None));
        assert_ne!(node_key(NS, "set1"), node_key(NS, "set2"));

        let h = |v: &str| HeaderMap::from_iter([(header::AUTHORIZATION, v.parse().unwrap())]);
        let k = vec![key("rootsecret", Some(NS))];
        assert!(authorized(&h(&format!("Node {}", k[0])), &k));
        assert!(!authorized(&h(&format!("Node {}", key("rootsecret", None))), &k), "the key the root secret derives");
        assert!(!authorized(&h("Node rootsecret"), &k), "the root secret itself");
        assert!(!authorized(&h(&format!("Node {NS}")), &k), "the node secret itself");
        assert!(!authorized(&h("AWS4-HMAC-SHA256 Credential=rk/20130524/us-east-1/s3/aws4_request,SignedHeaders=host,Signature=00"), &k), "an S3 signature");
        assert!(!authorized(&HeaderMap::new(), &k));
        assert!(!authorized(&h("Node "), &[]), "a node outside any set");
        assert!(!authorized(&h("Node "), &[String::new()]), "an empty key");
    }

    /// The keys a node signs with and accepts, for its (root secret, node secret, previous).
    type Config<'a> = (&'a str, Option<&'a str>, Option<&'a str>);
    fn node_config((root, node, previous): Config) -> (String, Vec<String>) {
        let (sign, previous) = node_secrets(root, node, previous).unwrap();
        let sign = node_key(sign, "set");
        let accept = [Some(sign.clone()), previous.map(|p| node_key(p, "set"))].into_iter().flatten().collect();
        (sign, accept)
    }

    /// Whether, in a 3-node cluster that starts with `start` and is restarted one node at a time
    /// into each of `rounds` in turn, every node accepts what every other signs with after each
    /// restart.
    fn rolls_talking(start: Config, rounds: &[Config]) -> bool {
        let mut nodes = [start; 3];
        for &round in rounds {
            for n in 0..nodes.len() {
                nodes[n] = round;
                let configs: Vec<_> = nodes.iter().map(|&c| node_config(c)).collect();
                let h = |sign: &str| HeaderMap::from_iter([(header::AUTHORIZATION, format!("Node {sign}").parse().unwrap())]);
                if !configs.iter().all(|(sign, _)| configs.iter().all(|(_, accept)| authorized(&h(sign), accept))) {
                    return false;
                }
            }
        }
        true
    }

    #[test]
    fn node_secrets_roll_with_a_previous_one() {
        const OLD: &str = "old-node-secret-0123";
        const NEW: &str = "new-node-secret-4567";
        const ROOT: &str = "rootsecret";
        let previous = |node, previous| node_secrets(ROOT, node, previous).map(|s| s.1);
        assert_eq!(previous(Some(NEW), Some(OLD)), Ok(Some(OLD)));
        assert_eq!(previous(Some(NEW), Some("")), Ok(None), "empty is unset");
        assert!(previous(Some(NEW), Some(NEW)).is_err(), "the node secret again");
        assert!(previous(None, Some(ROOT)).is_err(), "the root secret, which signs already");
        assert!(previous(Some(NEW), Some("short-previous")).is_err(), "too short");
        assert_eq!(previous(Some(NEW), Some(ROOT)), Ok(Some(ROOT)), "the root secret may be previous, though short");

        let (sign, accept) = node_config((ROOT, Some(NEW), Some(OLD)));
        assert_eq!(sign, node_key(NEW, "set"), "signs with the node secret");
        assert_eq!(accept, [node_key(NEW, "set"), node_key(OLD, "set")]);

        // Accept the new secret first, then sign with it, then drop the old one: every node talks
        // to every other at every restart.
        assert!(rolls_talking((ROOT, Some(OLD), None), &[(ROOT, Some(OLD), Some(NEW)), (ROOT, Some(NEW), Some(OLD)), (ROOT, Some(NEW), None)]));
        // Turning a node secret on: the root secret is the old one.
        assert!(rolls_talking((ROOT, None, None), &[(ROOT, None, Some(NEW)), (ROOT, Some(NEW), Some(ROOT)), (ROOT, Some(NEW), None)]));
        // Signing with the new secret first cuts the first node restarted off from the others.
        assert!(!rolls_talking((ROOT, Some(OLD), None), &[(ROOT, Some(NEW), Some(OLD)), (ROOT, Some(NEW), None)]));
    }

    #[test]
    fn expands_ranges() {
        assert_eq!(expand("/d").unwrap(), ["/d"]);
        assert_eq!(expand("http://n{1...2}:9000/d{01...02}").unwrap(), ["http://n1:9000/d01", "http://n1:9000/d02", "http://n2:9000/d01", "http://n2:9000/d02"]);
        assert!(expand("/d{2...1}").is_err() && expand("/d{1..2}").is_err() && expand("/d{1...2").is_err());
    }

    #[test]
    fn pool_removals_must_keep_the_voters() {
        // Nodes 0-2 vote, with all their disks in pool 1; node 3 joined with pool 2.
        let pools = [(1, vec![0, 1, 2, 0, 1, 2]), (2, vec![3, 3, 3, 3])];
        assert_eq!(removals_changing_voters(&pools, None), [1]);
        // Pool 2 names node 1 first: without pool 1, nodes 1 and 0 swap places.
        let pools = [(1, vec![0, 1, 0, 1]), (2, vec![1, 0, 1, 0]), (3, vec![2, 2, 2, 2])];
        assert_eq!(removals_changing_voters(&pools, Some(2)), [1]);
        // The voters have disks in both pools: either can go.
        let pools = [(1, vec![0, 1, 0, 1]), (2, vec![0, 1, 0, 1])];
        assert!(removals_changing_voters(&pools, None).is_empty());
        // The first pool goes and the second, now first, has another node: it would vote too.
        let pools = [(1, vec![0, 1, 0, 1]), (2, vec![0, 1, 2, 2])];
        assert_eq!(removals_changing_voters(&pools, None), [1]);
        assert!(removals_changing_voters(&pools, Some(2)).is_empty());
    }

    #[tokio::test]
    async fn peer_read_rejects_short_and_oversized_bodies() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for (body, want, expect_err) in [
            (b"abc".as_slice(), 4usize, Some(io::ErrorKind::UnexpectedEof)),
            (b"abcdefg".as_slice(), 4usize, Some(io::ErrorKind::InvalidData)),
            (b"abcd".as_slice(), 4usize, None),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let payload = body.to_vec();
            tokio::spawn(async move {
                let (mut c, _) = listener.accept().await.unwrap();
                let (mut head, mut buf) = (Vec::new(), [0; 1024]);
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = c.read(&mut buf).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    head.extend_from_slice(&buf[..n]);
                }
                let resp = format!("HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", payload.len());
                c.write_all(resp.as_bytes()).await.unwrap();
                let mid = payload.len() / 2;
                c.write_all(&payload[..mid]).await.unwrap();
                c.write_all(&payload[mid..]).await.unwrap();
            });
            let peer = Peer::new(format!("http://127.0.0.1:{port}"), "127.0.0.1".into(), port, false, "k".into(), "s".into()).unwrap();
            let res = peer.read("/d", 1, 0, want).await;
            match expect_err {
                Some(kind) => assert_eq!(res.unwrap_err().kind(), kind, "body len {} vs want {want}", body.len()),
                None => assert_eq!(res.unwrap().unwrap().as_ref(), body),
            }
        }
    }
}
