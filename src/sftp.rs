//! SFTP, for clients that speak SSH rather than S3. A user logs in with an access key as the user
//! name and its secret key as the password. The root lists the buckets, a bucket is a directory,
//! and `/` in keys separates directories. Each operation is an S3 request, signed with the
//! user's keys and served in-process as one from the network would be, so policies, ACLs,
//! quotas, rate limits, events and logs apply to SFTP as they do to S3 clients.
//!
//! Files are written in one pass, from the start, and read in any order. Renames, links and
//! changes of permissions or times are not supported; the last two are accepted and ignored,
//! as clients set them after an upload.
//!
//! `OBJELITH_SFTP_LISTEN` (such as `0.0.0.0:8022`) turns it on; `OBJELITH_SFTP_HOST_KEY` names
//! the server's OpenSSH private key file, as `ssh-keygen -t ed25519 -N '' -f FILE` writes.

use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::{Buf, Bytes};
use http_body_util::{BodyExt, Empty, combinators::BoxBody};
use hyper::{HeaderMap, Method, Response, body::Frame, header};
use russh::{
    Channel, ChannelId, MethodKind,
    server::{Auth, ChannelOpenHandle, Msg, Session},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
};

use crate::{
    auth::{self, Credentials},
    import,
    s3::{self, Body, State, parse_iso8601_ms, xml_tags, xml_unescape},
};

type In = BoxBody<Bytes, hyper::Error>;

pub async fn serve(listener: TcpListener, host_key: russh::keys::PrivateKey, st: Arc<State>) {
    let config = Arc::new(russh::server::Config {
        methods: (&[MethodKind::Password][..]).into(),
        keys: vec![host_key],
        auth_rejection_time: Duration::from_secs(1),
        auth_rejection_time_initial: Some(Duration::ZERO),
        inactivity_timeout: Some(Duration::from_secs(600)),
        ..Default::default()
    });
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                warn!("SFTP accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let ssh = Ssh { st: st.clone(), peer, creds: None, channels: HashMap::new() };
        let config = config.clone();
        tokio::spawn(async move {
            let ended = match russh::server::run_stream(config, stream, ssh).await {
                Ok(session) => session.await,
                Err(e) => Err(e),
            };
            match ended {
                // A client that hung up, as one does after a refused login.
                Ok(()) | Err(russh::Error::Disconnect) => {}
                Err(russh::Error::IO(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
                Err(e) => warn!("SFTP connection from {peer}: {e}"),
            }
        });
    }
}

struct Ssh {
    st: Arc<State>,
    peer: SocketAddr,
    creds: Option<Credentials>,
    channels: HashMap<ChannelId, Channel<Msg>>,
}

impl russh::server::Handler for Ssh {
    type Error = russh::Error;

    async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
        let users = self.st.users();
        Ok(match users.get(user) {
            Some(u) if auth::constant_time_eq(u.creds.secret_key.as_bytes(), password.as_bytes()) => {
                self.creds = Some(u.creds.clone());
                Auth::Accept
            }
            _ => Auth::reject(),
        })
    }

    async fn channel_open_session(&mut self, channel: Channel<Msg>, reply: ChannelOpenHandle, _: &mut Session) -> Result<(), Self::Error> {
        self.channels.insert(channel.id(), channel);
        reply.accept().await;
        Ok(())
    }

    async fn channel_eof(&mut self, channel: ChannelId, session: &mut Session) -> Result<(), Self::Error> {
        session.close(channel)
    }

    async fn subsystem_request(&mut self, id: ChannelId, name: &str, session: &mut Session) -> Result<(), Self::Error> {
        match (name, self.channels.remove(&id), &self.creds) {
            ("sftp", Some(channel), Some(creds)) => {
                session.channel_success(id)?;
                tokio::spawn(run(channel.into_stream(), Sftp::new(self.st.clone(), self.peer, creds.clone())));
                Ok(())
            }
            _ => session.channel_failure(id),
        }
    }
}

// Version 3 of the protocol, draft-ietf-secsh-filexfer-02, which OpenSSH and most clients speak.

/// What clients ask for, and a server answers with.
mod kind {
    pub const INIT: u8 = 1;
    pub const VERSION: u8 = 2;
    pub const OPEN: u8 = 3;
    pub const CLOSE: u8 = 4;
    pub const READ: u8 = 5;
    pub const WRITE: u8 = 6;
    pub const LSTAT: u8 = 7;
    pub const FSTAT: u8 = 8;
    pub const SETSTAT: u8 = 9;
    pub const FSETSTAT: u8 = 10;
    pub const OPENDIR: u8 = 11;
    pub const READDIR: u8 = 12;
    pub const REMOVE: u8 = 13;
    pub const MKDIR: u8 = 14;
    pub const RMDIR: u8 = 15;
    pub const REALPATH: u8 = 16;
    pub const STAT: u8 = 17;
    pub const STATUS: u8 = 101;
    pub const HANDLE: u8 = 102;
    pub const DATA: u8 = 103;
    pub const NAME: u8 = 104;
    pub const ATTRS: u8 = 105;
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StatusCode {
    Ok = 0,
    Eof = 1,
    NoSuchFile = 2,
    PermissionDenied = 3,
    Failure = 4,
    BadMessage = 5,
    OpUnsupported = 8,
}

// How a file is opened.
const READ: u32 = 1;
const WRITE: u32 = 2;
const APPEND: u32 = 4;
const EXCLUDE: u32 = 0x20;

/// The longest packet taken from a client, as OpenSSH's server has it, and the most data a READ
/// or READDIR is answered with, which fits such a packet.
const MAX_PACKET: usize = 256 << 10;
const MAX_READ: usize = MAX_PACKET - 1024;

#[derive(Debug)]
struct Refused {
    code: StatusCode,
    message: String,
}

fn fail(code: StatusCode, message: impl Into<String>) -> Refused {
    Refused { code, message: message.into() }
}

fn eof() -> Refused {
    fail(StatusCode::Eof, "end of file")
}

/// An answer to request `id`, to add fields to: `run` sets its length.
fn answer(kind: u8, id: u32) -> Vec<u8> {
    let mut out = vec![0, 0, 0, 0, kind];
    out.extend_from_slice(&id.to_be_bytes());
    out
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn status(id: u32, code: StatusCode, message: &str) -> Vec<u8> {
    let mut out = answer(kind::STATUS, id);
    out.extend_from_slice(&(code as u32).to_be_bytes());
    put_str(&mut out, message);
    put_str(&mut out, "en-US");
    out
}

fn ok(id: u32) -> Vec<u8> {
    status(id, StatusCode::Ok, "Ok")
}

/// A request's fields, read in order.
struct Fields(Bytes);

impl Fields {
    fn u32(&mut self) -> Result<u32, Refused> {
        self.0.try_get_u32().map_err(|_| cut())
    }

    fn u64(&mut self) -> Result<u64, Refused> {
        self.0.try_get_u64().map_err(|_| cut())
    }

    fn bytes(&mut self) -> Result<Bytes, Refused> {
        let n = self.u32()? as usize;
        if n > self.0.len() {
            return Err(cut());
        }
        Ok(self.0.split_to(n))
    }

    /// A path or a handle.
    fn str(&mut self) -> Result<String, Refused> {
        String::from_utf8(self.bytes()?.into()).map_err(|_| fail(StatusCode::Failure, "names are UTF-8"))
    }
}

fn cut() -> Refused {
    fail(StatusCode::BadMessage, "the request is cut short")
}

/// Answers the requests of one session, in order, until the client closes it.
async fn run(mut io: impl AsyncRead + AsyncWrite + Unpin, mut sftp: Sftp) {
    loop {
        // An error is the client going away.
        let Ok(len) = io.read_u32().await else { return };
        let len = len as usize;
        if !(5..=MAX_PACKET).contains(&len) {
            warn!("SFTP: a packet of {len} bytes from {}", sftp.client.peer);
            return;
        }
        let mut packet = vec![0; len];
        if io.read_exact(&mut packet).await.is_err() {
            return;
        }
        let mut packet = Bytes::from(packet);
        let kind = packet.get_u8();
        // INIT has the client's version where others have the request id.
        let id = packet.get_u32();
        let mut out = match sftp.handle(kind, id, Fields(packet)).await {
            Ok(out) => out,
            Err(e) => status(id, e.code, &e.message),
        };
        let len = (out.len() - 4) as u32;
        out[..4].copy_from_slice(&len.to_be_bytes());
        if io.write_all(&out).await.is_err() || io.flush().await.is_err() {
            return;
        }
    }
}

/// A file's or a directory's attributes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Attrs {
    Dir,
    File { size: u64, mtime: Option<u32> },
}

impl Attrs {
    fn put(self, out: &mut Vec<u8>) {
        const SIZE: u32 = 1;
        const PERMISSIONS: u32 = 4;
        const TIMES: u32 = 8;
        match self {
            Attrs::Dir => {
                out.extend_from_slice(&PERMISSIONS.to_be_bytes());
                out.extend_from_slice(&0o040755u32.to_be_bytes());
            }
            Attrs::File { size, mtime } => {
                out.extend_from_slice(&(SIZE | PERMISSIONS | if mtime.is_some() { TIMES } else { 0 }).to_be_bytes());
                out.extend_from_slice(&size.to_be_bytes());
                out.extend_from_slice(&0o100644u32.to_be_bytes());
                for t in mtime.into_iter().flat_map(|t| [t, t]) {
                    out.extend_from_slice(&t.to_be_bytes());
                }
            }
        }
    }

    /// The line `ls -l` shows for a file of these attributes.
    fn line(self, name: &str) -> String {
        let (mode, size, mtime) = match self {
            Attrs::Dir => ("drwxr-xr-x", 0, 0),
            Attrs::File { size, mtime } => ("-rw-r--r--", size, u64::from(mtime.unwrap_or(0))),
        };
        // Sun, 06 Nov 1994 08:49:37 GMT
        let then = std::time::UNIX_EPOCH + Duration::from_secs(mtime);
        let date = httpdate::fmt_http_date(then);
        let (day, month) = (date[5..7].trim_start_matches('0'), &date[8..11]);
        // As `ls` does: the time of the last six months' files, the year of others.
        let recent = then.elapsed().is_ok_and(|age| age.as_secs() < 15_778_476);
        let when = if recent { &date[17..22] } else { &date[12..16] };
        format!("{mode} 0 0 0 {size} {month} {day:>2} {when:>5} {name}")
    }
}

struct File {
    name: String,
    attrs: Attrs,
}

/// The first of `files`, taken off it: as many as fit in a packet that clients accept.
fn names(id: u32, files: &mut VecDeque<File>) -> Vec<u8> {
    let (mut out, mut count) = (answer(kind::NAME, id), 0u32);
    out.extend_from_slice(&[0; 4]);
    while let Some(f) = files.front() {
        let before = out.len();
        put_str(&mut out, &f.name);
        put_str(&mut out, &f.attrs.line(&f.name));
        f.attrs.put(&mut out);
        if out.len() > MAX_READ && count > 0 {
            out.truncate(before);
            break;
        }
        files.pop_front();
        count += 1;
    }
    out[9..13].copy_from_slice(&count.to_be_bytes());
    out
}

fn attrs(id: u32, attrs: Attrs) -> Vec<u8> {
    let mut out = answer(kind::ATTRS, id);
    attrs.put(&mut out);
    out
}

/// A path's bucket and key. Paths are taken from the root, where every session starts.
fn split(path: &str) -> Result<(String, String), Refused> {
    let mut parts = Vec::new();
    for p in path.split('/') {
        match p {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            p => parts.push(p),
        }
    }
    let bucket = parts.first().map_or("", |b| *b).to_owned();
    Ok((bucket, parts.get(1..).unwrap_or_default().join("/")))
}

/// Makes S3 requests as the logged-in user.
#[derive(Clone)]
struct Client {
    st: Arc<State>,
    peer: SocketAddr,
    server: Arc<import::Server>,
}

fn none() -> In {
    Empty::new().map_err(|never| match never {}).boxed()
}

impl Client {
    async fn call(&self, method: Method, bucket: &str, key: &str, query: &[(&str, String)], headers: HeaderMap, body: In) -> Result<Response<Body>, Refused> {
        let mut req = self.server.request(method, bucket, key, query, headers, body).map_err(|e| fail(StatusCode::Failure, e.to_string()))?;
        req.extensions_mut().insert(self.peer);
        let res = s3::handle(self.st.clone(), req).await.unwrap_or_else(|never| match never {});
        let status = res.status();
        if status.is_success() {
            return Ok(res);
        }
        let body = res.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();
        let text = String::from_utf8_lossy(&body);
        let tag = |name| xml_tags(&text, name).first().map(|t| t.to_string());
        let message = match (tag("Code"), tag("Message")) {
            (Some(code), Some(m)) => format!("{code}: {m}"),
            _ => status.to_string(),
        };
        Err(fail(
            match status {
                hyper::StatusCode::NOT_FOUND => StatusCode::NoSuchFile,
                hyper::StatusCode::FORBIDDEN => StatusCode::PermissionDenied,
                _ => StatusCode::Failure,
            },
            message,
        ))
    }

    async fn text(&self, bucket: &str, query: &[(&str, String)]) -> Result<String, Refused> {
        let res = self.call(Method::GET, bucket, "", query, HeaderMap::new(), none()).await?;
        let body = res.into_body().collect().await.map_err(|e| fail(StatusCode::Failure, e.to_string()))?.to_bytes();
        Ok(String::from_utf8_lossy(&body).into_owned())
    }

    /// One page of what is directly under `prefix`.
    async fn list(&self, bucket: &str, prefix: &str, token: Option<&str>, max: u32) -> Result<Listing, Refused> {
        if bucket.is_empty() {
            let xml = self.text("", &[]).await?;
            let files = xml_tags(&xml, "Bucket").into_iter().filter_map(|b| Some(File { name: unescape(b, "Name")?, attrs: Attrs::Dir })).collect::<Vec<_>>();
            return Ok(Listing { any: !files.is_empty(), files, next: None });
        }
        let mut q = vec![("list-type", "2".to_owned()), ("prefix", prefix.to_owned()), ("delimiter", "/".to_owned()), ("max-keys", max.to_string())];
        if let Some(t) = token {
            q.push(("continuation-token", t.to_owned()));
        }
        let xml = self.text(bucket, &q).await?;
        let (prefixes, contents) = (xml_tags(&xml, "CommonPrefixes"), xml_tags(&xml, "Contents"));
        let mut files = Vec::new();
        for p in &prefixes {
            let name = unescape(p, "Prefix").unwrap_or_default();
            let name = name.strip_prefix(prefix).unwrap_or(&name).trim_end_matches('/');
            if !name.is_empty() {
                files.push(File { name: name.to_owned(), attrs: Attrs::Dir });
            }
        }
        for c in &contents {
            let key = unescape(c, "Key").unwrap_or_default();
            // The marker of an empty directory, `mkdir` made.
            let name = key.strip_prefix(prefix).unwrap_or(&key);
            if !name.is_empty() {
                let size = unescape(c, "Size").and_then(|s| s.parse().ok()).unwrap_or(0);
                let mtime = unescape(c, "LastModified").and_then(|t| parse_iso8601_ms(&t)).map(|ms| (ms / 1000) as u32);
                files.push(File { name: name.to_owned(), attrs: Attrs::File { size, mtime } });
            }
        }
        let next = (unescape(&xml, "IsTruncated").as_deref() == Some("true")).then(|| unescape(&xml, "NextContinuationToken")).flatten();
        Ok(Listing { any: !prefixes.is_empty() || !contents.is_empty(), files, next })
    }

    async fn attrs(&self, bucket: &str, key: &str) -> Result<Attrs, Refused> {
        if bucket.is_empty() {
            return Ok(Attrs::Dir);
        }
        if key.is_empty() {
            self.call(Method::HEAD, bucket, "", &[], HeaderMap::new(), none()).await?;
            return Ok(Attrs::Dir);
        }
        match self.call(Method::HEAD, bucket, key, &[], HeaderMap::new(), none()).await {
            Ok(res) => Ok(Attrs::File { size: length(&res), mtime: mtime(&res) }),
            Err(e) if e.code == StatusCode::NoSuchFile && self.list(bucket, &format!("{key}/"), None, 1).await?.any => Ok(Attrs::Dir),
            Err(e) => Err(e),
        }
    }
}

fn unescape(xml: &str, tag: &str) -> Option<String> {
    xml_unescape(xml_tags(xml, tag).first()?).ok()
}

fn length(res: &Response<Body>) -> u64 {
    res.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(0)
}

fn mtime(res: &Response<Body>) -> Option<u32> {
    let t = httpdate::parse_http_date(res.headers().get(header::LAST_MODIFIED)?.to_str().ok()?).ok()?;
    Some(t.duration_since(std::time::UNIX_EPOCH).ok()?.as_secs() as u32)
}

struct Listing {
    files: Vec<File>,
    next: Option<String>,
    /// Whether the page had anything, an empty directory's marker included.
    any: bool,
}

/// What a request body for an upload is: the data of each write, in order.
struct Upload(mpsc::Receiver<Bytes>);

impl hyper::body::Body for Upload {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        self.0.poll_recv(cx).map(|b| b.map(|b| Ok(Frame::data(b))))
    }
}

enum Open {
    /// `files` are those of the last page still to be sent.
    Dir { bucket: String, prefix: String, token: Option<String>, done: bool, files: VecDeque<File> },
    Read(Reading),
    Write { written: u64, data: Option<mpsc::Sender<Bytes>>, put: JoinHandle<Result<(), Refused>> },
}

struct Reading {
    bucket: String,
    key: String,
    version: Option<String>,
    size: u64,
    mtime: Option<u32>,
    /// A GET from `at`, while reads follow on from each other.
    body: Option<Body>,
    at: u64,
    buf: Bytes,
}

struct Sftp {
    client: Client,
    open: HashMap<String, Open>,
    next: u64,
}

impl Sftp {
    fn new(st: Arc<State>, peer: SocketAddr, creds: Credentials) -> Sftp {
        let server = import::Server::new("http://sftp", creds, &s3::region().unwrap_or_else(|| "us-east-1".into())).expect("a valid URL");
        Sftp { client: Client { st, peer, server: Arc::new(server) }, open: HashMap::new(), next: 0 }
    }

    fn get(&mut self, handle: &str) -> Result<&mut Open, Refused> {
        self.open.get_mut(handle).ok_or_else(|| fail(StatusCode::Failure, "no such handle"))
    }

    fn add(&mut self, id: u32, open: Open) -> Vec<u8> {
        self.next += 1;
        let handle = self.next.to_string();
        let mut out = answer(kind::HANDLE, id);
        put_str(&mut out, &handle);
        self.open.insert(handle, open);
        out
    }

    /// Answers a request. Attributes it sets are left unread, as objects have none of them.
    async fn handle(&mut self, kind: u8, id: u32, mut f: Fields) -> Result<Vec<u8>, Refused> {
        match kind {
            kind::INIT => Ok(answer(kind::VERSION, 3)),
            kind::OPEN => self.open(id, &f.str()?, f.u32()?).await,
            kind::CLOSE => self.close(id, &f.str()?).await,
            kind::READ => self.read(id, &f.str()?, f.u64()?, f.u32()?).await,
            kind::WRITE => self.write(id, &f.str()?, f.u64()?, f.bytes()?).await,
            kind::STAT | kind::LSTAT => self.stat(id, &f.str()?).await,
            kind::FSTAT => self.fstat(id, &f.str()?),
            kind::SETSTAT | kind::FSETSTAT => Ok(ok(id)),
            kind::OPENDIR => self.opendir(id, &f.str()?).await,
            kind::READDIR => self.readdir(id, &f.str()?).await,
            kind::REMOVE => self.remove(id, &f.str()?).await,
            kind::MKDIR => self.mkdir(id, &f.str()?).await,
            kind::RMDIR => self.rmdir(id, &f.str()?).await,
            kind::REALPATH => realpath(id, &f.str()?),
            _ => Err(fail(StatusCode::OpUnsupported, "not supported")),
        }
    }

    async fn stat(&mut self, id: u32, path: &str) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        Ok(attrs(id, self.client.attrs(&bucket, &key).await?))
    }

    fn fstat(&mut self, id: u32, handle: &str) -> Result<Vec<u8>, Refused> {
        let a = match self.get(handle)? {
            Open::Dir { .. } => Attrs::Dir,
            Open::Read(r) => Attrs::File { size: r.size, mtime: r.mtime },
            Open::Write { written, .. } => Attrs::File { size: *written, mtime: None },
        };
        Ok(attrs(id, a))
    }

    async fn opendir(&mut self, id: u32, path: &str) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        if self.client.attrs(&bucket, &key).await? != Attrs::Dir {
            return Err(fail(StatusCode::Failure, "not a directory"));
        }
        let prefix = if key.is_empty() { key } else { format!("{key}/") };
        Ok(self.add(id, Open::Dir { bucket, prefix, token: None, done: false, files: VecDeque::new() }))
    }

    async fn readdir(&mut self, id: u32, handle: &str) -> Result<Vec<u8>, Refused> {
        let client = self.client.clone();
        let Open::Dir { bucket, prefix, token, done, files } = self.get(handle)? else {
            return Err(fail(StatusCode::Failure, "not a directory"));
        };
        // A page can hold only the directory's own marker.
        while files.is_empty() && !*done {
            let page = client.list(bucket, prefix, token.as_deref(), 1000).await?;
            *done = page.next.is_none();
            *token = page.next;
            *files = page.files.into();
        }
        if files.is_empty() { Err(eof()) } else { Ok(names(id, files)) }
    }

    async fn open(&mut self, id: u32, path: &str, flags: u32) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        if key.is_empty() {
            return Err(fail(StatusCode::Failure, "buckets are directories"));
        }
        if flags & WRITE == 0 {
            let res = self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await?;
            let version = res.headers().get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_owned);
            let reading = Reading { bucket, key, version, size: length(&res), mtime: mtime(&res), body: None, at: 0, buf: Bytes::new() };
            return Ok(self.add(id, Open::Read(reading)));
        }
        if flags & (READ | APPEND) != 0 {
            return Err(fail(StatusCode::OpUnsupported, "objects are written whole: open them to write only"));
        }
        if flags & EXCLUDE != 0 && self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await.is_ok() {
            return Err(fail(StatusCode::Failure, "the file exists"));
        }
        let (tx, rx) = mpsc::channel(4);
        let client = self.client.clone();
        let put = tokio::spawn(async move { client.call(Method::PUT, &bucket, &key, &[], HeaderMap::new(), Upload(rx).boxed()).await.map(drop) });
        Ok(self.add(id, Open::Write { written: 0, data: Some(tx), put }))
    }

    async fn write(&mut self, id: u32, handle: &str, offset: u64, data: Bytes) -> Result<Vec<u8>, Refused> {
        let Open::Write { written, data: Some(tx), .. } = self.get(handle)? else {
            return Err(fail(StatusCode::Failure, "not open to write"));
        };
        if offset != *written {
            return Err(fail(StatusCode::Failure, "files are written in one pass, from the start"));
        }
        *written += data.len() as u64;
        if tx.send(data).await.is_err() {
            // The upload ended early; closing the handle says why.
            return Err(fail(StatusCode::Failure, "the upload failed"));
        }
        Ok(ok(id))
    }

    async fn read(&mut self, id: u32, handle: &str, offset: u64, len: u32) -> Result<Vec<u8>, Refused> {
        let client = self.client.clone();
        let Open::Read(r) = self.get(handle)? else {
            return Err(fail(StatusCode::Failure, "not open to read"));
        };
        if offset >= r.size {
            return Err(eof());
        }
        if r.body.is_none() || offset != r.at {
            let mut q = Vec::new();
            if let Some(v) = &r.version {
                q.push(("versionId", v.clone()));
            }
            let range = HeaderMap::from_iter([(header::RANGE, format!("bytes={offset}-").parse().expect("a valid header"))]);
            r.body = Some(client.call(Method::GET, &r.bucket, &r.key, &q, range, none()).await?.into_body());
            (r.at, r.buf) = (offset, Bytes::new());
        }
        let body = r.body.as_mut().expect("set above");
        // Fewer bytes than asked for are a valid answer.
        let len = (len as usize).min(MAX_READ);
        let mut out = Vec::with_capacity(DATA_HEAD + len);
        out.extend_from_slice(&answer(kind::DATA, id));
        out.extend_from_slice(&[0; 4]);
        while out.len() < DATA_HEAD + len {
            if r.buf.is_empty() {
                match body.frame().await {
                    Some(Ok(f)) => r.buf = f.into_data().unwrap_or_default(),
                    Some(Err(e)) => return Err(fail(StatusCode::Failure, e.to_string())),
                    None => break,
                }
                continue;
            }
            let n = r.buf.len().min(DATA_HEAD + len - out.len());
            out.extend_from_slice(&r.buf.split_to(n));
        }
        let got = out.len() - DATA_HEAD;
        r.at += got as u64;
        if got == 0 {
            return Err(eof());
        }
        out[DATA_HEAD - 4..DATA_HEAD].copy_from_slice(&(got as u32).to_be_bytes());
        Ok(out)
    }

    async fn close(&mut self, id: u32, handle: &str) -> Result<Vec<u8>, Refused> {
        match self.open.remove(handle) {
            None => Err(fail(StatusCode::Failure, "no such handle")),
            Some(Open::Write { data, put, .. }) => {
                drop(data);
                put.await.map_err(|e| fail(StatusCode::Failure, e.to_string()))??;
                Ok(ok(id))
            }
            Some(_) => Ok(ok(id)),
        }
    }

    async fn remove(&mut self, id: u32, path: &str) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        if key.is_empty() {
            return Err(fail(StatusCode::Failure, "buckets are directories"));
        }
        self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await?;
        self.client.call(Method::DELETE, &bucket, &key, &[], HeaderMap::new(), none()).await?;
        Ok(ok(id))
    }

    async fn mkdir(&mut self, id: u32, path: &str) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        let length = HeaderMap::from_iter([(header::CONTENT_LENGTH, header::HeaderValue::from_static("0"))]);
        match (bucket.as_str(), key.as_str()) {
            ("", _) => return Err(fail(StatusCode::Failure, "the root exists")),
            (b, "") => self.client.call(Method::PUT, b, "", &[], length, none()).await?,
            (b, k) => self.client.call(Method::PUT, b, &format!("{k}/"), &[], length, none()).await?,
        };
        Ok(ok(id))
    }

    async fn rmdir(&mut self, id: u32, path: &str) -> Result<Vec<u8>, Refused> {
        let (bucket, key) = split(path)?;
        match (bucket.as_str(), key.as_str()) {
            ("", _) => return Err(fail(StatusCode::PermissionDenied, "the root stays")),
            (b, "") => self.client.call(Method::DELETE, b, "", &[], HeaderMap::new(), none()).await?,
            (b, k) => {
                let marker = format!("{k}/");
                let page = self.client.list(b, &marker, None, 2).await?;
                if !page.any {
                    return Err(fail(StatusCode::NoSuchFile, "no such directory"));
                }
                if !page.files.is_empty() {
                    return Err(fail(StatusCode::Failure, "the directory is not empty"));
                }
                self.client.call(Method::DELETE, b, &marker, &[], HeaderMap::new(), none()).await?
            }
        };
        Ok(ok(id))
    }
}

/// What an answer of data has before the data: length, kind, request id and the data's length.
const DATA_HEAD: usize = 13;

fn realpath(id: u32, path: &str) -> Result<Vec<u8>, Refused> {
    let (bucket, key) = split(path)?;
    let path = match (bucket.as_str(), key.as_str()) {
        ("", _) => "/".to_owned(),
        (b, "") => format!("/{b}"),
        (b, k) => format!("/{b}/{k}"),
    };
    Ok(names(id, &mut [File { name: path, attrs: Attrs::Dir }].into()))
}

/// Whole sessions without SSH, for tests and fuzzing.
#[cfg(any(test, fuzzing))]
pub(crate) mod harness {
    use std::{path::Path, sync::RwLock};

    use super::*;

    fn root() -> Credentials {
        Credentials { access_key: "root".into(), secret_key: "rootsecret".into() }
    }

    /// A server of one disk at `dir`.
    pub fn server(dir: &Path) -> Arc<State> {
        let disks = crate::erasure::Disks::open(vec![dir.to_owned()], None).expect("a disk");
        let st = State {
            store: crate::store::Store::open_in(Arc::new(disks), 1 << 20, None, Duration::ZERO).expect("a store"),
            users: RwLock::new((u64::MAX, Arc::new(auth::Users::load(root(), None).expect("a user")))),
            keys: crate::sse::Keys::from_env().expect("no keys"),
            started: 0,
            connections: RwLock::new((u64::MAX, Arc::new(crate::settings::Connections::parse(Default::default()).expect("no connections")))),
            pools_whose_removal_changes_voters: Vec::new(),
        };
        Arc::new(st)
    }

    /// What the server answers root's `input`: each answer's kind and what follows its request's
    /// id. Every request gets one answer, in order, that a client accepts the size of.
    pub async fn session(st: &Arc<State>, input: &[u8]) -> Vec<(u8, Bytes)> {
        let (client, server) = tokio::io::duplex(64 << 10);
        let (mut from, mut to) = tokio::io::split(client);
        let mut out = Vec::new();
        let send = async {
            // The server hangs up at a packet of a bad length.
            let _ = to.write_all(input).await;
            let _ = to.shutdown().await;
        };
        let (_, _, read) = tokio::join!(run(server, Sftp::new(st.clone(), ([127, 0, 0, 1], 1).into(), root())), send, from.read_to_end(&mut out));
        read.expect("reading from memory");
        let (mut asked, mut answered, mut answers) = (packets(input), packets(&out), Vec::new());
        for (kind, id, _) in &mut asked {
            let (got, got_id, rest) = answered.next().unwrap_or_else(|| panic!("no answer to request {id} of kind {kind}"));
            assert!(got_id == id || kind == kind::INIT, "{got_id} answers {id}");
            let fits = match kind {
                kind::INIT => got == kind::VERSION,
                kind::OPEN | kind::OPENDIR => matches!(got, kind::HANDLE | kind::STATUS),
                kind::READ => matches!(got, kind::DATA | kind::STATUS),
                kind::READDIR | kind::REALPATH => matches!(got, kind::NAME | kind::STATUS),
                kind::STAT | kind::LSTAT | kind::FSTAT => matches!(got, kind::ATTRS | kind::STATUS),
                _ => got == kind::STATUS,
            };
            assert!(fits, "{got} answers {kind}");
            answers.push((got, rest));
        }
        assert!(answered.next().is_none(), "more answers than requests");
        answers
    }

    /// The whole packets at the start of `stream`: kind, id and the rest.
    fn packets(stream: &[u8]) -> impl Iterator<Item = (u8, u32, Bytes)> {
        let mut rest = Bytes::copy_from_slice(stream);
        std::iter::from_fn(move || {
            let len = rest.try_get_u32().ok()? as usize;
            if !(5..=MAX_PACKET).contains(&len) || len > rest.len() {
                rest.clear();
                return None;
            }
            let mut p = rest.split_to(len);
            Some((p.get_u8(), p.get_u32(), p))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        harness::{server, session},
        *,
    };

    /// A temporary disk, removed at the end.
    struct Dir(std::path::PathBuf);

    impl Dir {
        fn new() -> Dir {
            Dir(std::env::temp_dir().join(format!("objelith-sftp-{}", uuid::Uuid::new_v4().simple())))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Requests of a client, numbered from 1.
    #[derive(Default)]
    struct Requests(Vec<u8>, u32);

    impl Requests {
        fn add(&mut self, kind: u8, name: &str, rest: &[&[u8]]) -> &mut Self {
            self.1 += 1;
            let mut p = answer(kind, self.1);
            put_str(&mut p, name);
            rest.iter().for_each(|r| p.extend_from_slice(r));
            let len = (p.len() - 4) as u32;
            p[..4].copy_from_slice(&len.to_be_bytes());
            self.0.extend(p);
            self
        }

        fn open(&mut self, path: &str, flags: u32) -> &mut Self {
            self.add(kind::OPEN, path, &[&flags.to_be_bytes(), &[0; 4]])
        }

        fn write(&mut self, handle: &str, at: u64, data: &[u8]) -> &mut Self {
            self.add(kind::WRITE, handle, &[&at.to_be_bytes(), &(data.len() as u32).to_be_bytes(), data])
        }

        fn read(&mut self, handle: &str, at: u64, len: u32) -> &mut Self {
            self.add(kind::READ, handle, &[&at.to_be_bytes(), &len.to_be_bytes()])
        }

        /// Runs them as one session: the status, or else the kind, of each answer, and the answers.
        async fn run(&mut self, st: &Arc<State>) -> (Vec<Result<u8, u8>>, Vec<Bytes>) {
            let answers = session(st, &std::mem::take(self).0).await;
            (answers.iter().map(|(k, rest)| if *k == kind::STATUS { Err(rest[3]) } else { Ok(*k) }).collect(), answers.into_iter().map(|a| a.1).collect())
        }
    }

    const OK: Result<u8, u8> = Err(StatusCode::Ok as u8);
    const EOF: Result<u8, u8> = Err(StatusCode::Eof as u8);
    const MISSING: Result<u8, u8> = Err(StatusCode::NoSuchFile as u8);
    const FAILED: Result<u8, u8> = Err(StatusCode::Failure as u8);
    const UNSUPPORTED: Result<u8, u8> = Err(StatusCode::OpUnsupported as u8);

    #[tokio::test]
    async fn files_and_directories() {
        let dir = Dir::new();
        let st = server(&dir.0);
        let mut r = Requests::default();
        r.add(kind::MKDIR, "/bkt", &[&[0; 4]]).open("/bkt/d/a", WRITE).write("1", 0, b"hello ").write("1", 6, b"world").add(kind::FSTAT, "1", &[]).add(kind::CLOSE, "1", &[]);
        r.add(kind::STAT, "/bkt/d/a", &[]).add(kind::STAT, "/bkt/d", &[]).add(kind::STAT, "/bkt/none", &[]);
        let (got, a) = r.run(&st).await;
        assert_eq!(got, [OK, Ok(kind::HANDLE), OK, OK, Ok(kind::ATTRS), OK, Ok(kind::ATTRS), Ok(kind::ATTRS), MISSING]);
        assert_eq!((a[4][4..12].to_vec(), a[6][4..12].to_vec()), (11u64.to_be_bytes().to_vec(), 11u64.to_be_bytes().to_vec()));

        r.open("/bkt/d/a", READ).read("1", 0, 5).read("1", 5, 100).read("1", 2, 3).read("1", 11, 1).read("1", u64::MAX, u32::MAX).write("1", 0, b"x");
        let (got, a) = r.run(&st).await;
        assert_eq!(got, [Ok(kind::HANDLE), Ok(kind::DATA), Ok(kind::DATA), Ok(kind::DATA), EOF, EOF, FAILED]);
        assert_eq!((&a[1][4..], &a[2][4..], &a[3][4..]), (&b"hello"[..], &b" world"[..], &b"llo"[..]));

        r.open("/bkt/b", WRITE | APPEND).open("/bkt/d/a", WRITE | EXCLUDE).open("/bkt", WRITE).open("/bkt/b", WRITE).write("1", 5, b"x").read("1", 0, 1).read("9", 0, 1).add(kind::CLOSE, "9", &[]);
        assert_eq!(r.run(&st).await.0, [UNSUPPORTED, FAILED, FAILED, Ok(kind::HANDLE), FAILED, FAILED, FAILED, FAILED]);

        r.add(kind::RMDIR, "/bkt/d", &[]).add(kind::OPENDIR, "/bkt/d/a", &[]).add(kind::OPENDIR, "/bkt", &[]).add(kind::READDIR, "1", &[]).add(kind::READDIR, "1", &[]).add(kind::REMOVE, "/bkt/d/a", &[]).add(kind::REMOVE, "/bkt/d/a", &[]).add(kind::RMDIR, "/bkt/d", &[]);
        let (got, a) = r.run(&st).await;
        assert_eq!(got, [FAILED, FAILED, Ok(kind::HANDLE), Ok(kind::NAME), EOF, OK, MISSING, MISSING]);
        assert!(a[3].windows(2).any(|w| w == b"\x01d"), "the directory is listed");

        r.add(kind::REALPATH, "/bkt/../x/./y", &[]).add(18, "/bkt/a", &[]).add(200, "statvfs@openssh.com", &[]).add(kind::SETSTAT, "/bkt/a", &[]).add(kind::STAT, "/../..", &[]);
        let (got, a) = r.run(&st).await;
        assert_eq!(got, [Ok(kind::NAME), UNSUPPORTED, UNSUPPORTED, OK, Ok(kind::ATTRS)]);
        assert_eq!(a[0][4..12], *b"\0\0\0\x04/x/y");
    }

    /// A page of long names is more than clients take in a packet.
    #[test]
    fn long_listings_are_split() {
        let name = |i: usize| format!("{}{i}", "x".repeat(i % 1000));
        let mut files: VecDeque<File> = (0..1000).map(|i| File { name: name(i), attrs: Attrs::File { size: 1, mtime: Some(1) } }).collect();
        let mut next = 0;
        while !files.is_empty() {
            let packet = names(1, &mut files);
            assert!(packet.len() <= MAX_PACKET, "{}", packet.len());
            let mut f = Fields(Bytes::from(packet).slice(9..));
            for _ in 0..f.u32().unwrap() {
                assert_eq!(f.str().unwrap(), name(next));
                f.str().unwrap();
                f.0.advance(4 + 8 + 4 + 8);
                next += 1;
            }
            assert!(f.0.is_empty());
        }
        assert_eq!(next, 1000);
    }

    /// The seed sessions, changed at random, never break the server or its answers; what a
    /// random session writes reads back in random pieces.
    #[test]
    fn fuzz_sessions() {
        let dir = Dir::new();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _guard = rt.enter();
        let st = server(&dir.0);
        let seeds = crate::fuzzing::tests::seeds("sftp");
        for (name, seed) in &seeds {
            let answers = rt.block_on(session(&st, seed));
            assert!(answers.iter().any(|a| a.0 == kind::DATA && a.1.ends_with(b"hello, sftp")), "fuzz/seeds/sftp/{name} does not read its file back");
        }
        rt.block_on(async { Requests::default().add(kind::MKDIR, "/fuzz", &[&[0; 4]]).run(&st).await });
        let words: &[&[u8]] = &[b"\0\0\0\x01", b"\xff\xff\xff\xff", b"/", b"..", b"\0", b"1", b"2", b"\0\0\0\x05\x05", b"\xc3\xa9", b"%", b"?", b"#"];
        crate::fuzz::run("fuzz_sessions", 40, |rng| {
            for _ in 0..5 {
                let seed = &seeds[rng.below(seeds.len())].1;
                rt.block_on(session(&st, &rng.mutate(seed, words)));
            }
            let data = rng.data(600_000);
            let mut r = Requests::default();
            r.open("/fuzz/f", WRITE);
            let mut at = 0;
            while at < data.len() {
                let n = (1 + rng.len(100_000)).min(data.len() - at);
                r.write("1", at as u64, &data[at..at + n]);
                at += n;
            }
            r.add(kind::CLOSE, "1", &[]).open("/fuzz/f", READ);
            let before = r.1 as usize;
            let reads: Vec<(usize, usize)> = (0..20).map(|_| (rng.below(data.len() + 10), 1 + rng.len(300_000))).collect();
            for &(at, n) in &reads {
                r.read("2", at as u64, n as u32);
            }
            let (got, answers) = rt.block_on(r.run(&st));
            assert!(got[1..before - 1].iter().all(|a| *a == OK), "{got:?}");
            for ((at, n), (kind, a)) in reads.into_iter().zip(got[before..].iter().zip(&answers[before..])) {
                let want = data.get(at..data.len().min(at + n.min(MAX_READ))).filter(|w| !w.is_empty());
                match want {
                    None => assert_eq!(*kind, EOF),
                    Some(w) => assert!(*kind == Ok(kind::DATA) && a[4..] == *w, "{n} bytes at {at} of {}", data.len()),
                }
            }
        });
    }

    #[test]
    fn paths_resolve_from_the_root() {
        let s = |p: &str| split(p).unwrap();
        assert_eq!(s("."), (String::new(), String::new()));
        assert_eq!(s("/photos"), ("photos".into(), String::new()));
        assert_eq!(s("photos/2024/./a.jpg"), ("photos".into(), "2024/a.jpg".into()));
        assert_eq!(s("/photos/2024/../b.jpg/"), ("photos".into(), "b.jpg".into()));
        assert_eq!(s("/../../x"), ("x".into(), String::new()));
    }

    #[test]
    fn listings_look_like_ls() {
        let f = |mtime| Attrs::File { size: 12, mtime }.line("a b");
        assert_eq!(Attrs::Dir.line("d"), "drwxr-xr-x 0 0 0 0 Jan  1  1970 d");
        assert_eq!(f(Some(784_111_777)), "-rw-r--r-- 0 0 0 12 Nov  6  1994 a b");
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() as u32;
        assert!(f(Some(now)).contains(':'), "{}", f(Some(now)));
    }

    #[test]
    fn requests_cut_short_are_refused() {
        let mut p = 5u32.to_be_bytes().to_vec();
        p.extend_from_slice(b"ab");
        assert_eq!(Fields(Bytes::from(p.clone())).bytes().unwrap_err().code, StatusCode::BadMessage);
        p.extend_from_slice(b"cde!");
        let mut f = Fields(Bytes::from(p));
        assert_eq!(f.str().unwrap(), "abcde");
        assert_eq!(f.u32().unwrap_err().code, StatusCode::BadMessage);
    }

    #[test]
    fn answers_are_framed_as_the_protocol_has_them() {
        let mut out = Vec::new();
        Attrs::File { size: 258, mtime: Some(7) }.put(&mut out);
        assert_eq!(out, [0, 0, 0, 13, 0, 0, 0, 0, 0, 0, 1, 2, 0, 0, 0x81, 0xa4, 0, 0, 0, 7, 0, 0, 0, 7]);
        assert_eq!(status(9, StatusCode::Eof, "x"), [0, 0, 0, 0, 101, 0, 0, 0, 9, 0, 0, 0, 1, 0, 0, 0, 1, b'x', 0, 0, 0, 5, b'e', b'n', b'-', b'U', b'S']);
    }
}
