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
    collections::HashMap,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, combinators::BoxBody};
use hyper::{HeaderMap, Method, Response, body::Frame, header};
use russh::{
    Channel, ChannelId, MethodKind,
    server::{Auth, ChannelOpenHandle, Msg, Session},
};
use russh_sftp::{
    protocol::{Attrs, Data, File, FileAttributes, Handle, Name, OpenFlags, SftpHandle, SftpString, Status, StatusCode, Version},
    server::StatusReply,
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};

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
                let client = Client { st: self.st.clone(), peer: self.peer, server: Arc::new(import::Server::new("http://sftp", creds.clone(), &s3::region().unwrap_or_else(|| "us-east-1".into())).expect("a valid URL")) };
                russh_sftp::server::run(channel.into_stream(), Sftp { client, open: HashMap::new(), next: 0 }).await;
                Ok(())
            }
            _ => session.channel_failure(id),
        }
    }
}

fn fail(code: StatusCode, message: impl Into<String>) -> StatusReply {
    StatusReply::new(code).with_message(message)
}

fn ok(id: u32) -> Status {
    Status { id, status_code: StatusCode::Ok, error_message: "Ok".into(), language_tag: "en-US".into() }
}

fn dir() -> FileAttributes {
    FileAttributes { permissions: Some(0o040755), ..Default::default() }
}

fn file(size: u64, mtime: Option<u32>) -> FileAttributes {
    FileAttributes { size: Some(size), permissions: Some(0o100644), mtime, atime: mtime, ..Default::default() }
}

/// A path's bucket and key. Paths are taken from the root, where every session starts.
fn split(path: &str) -> Result<(String, String), StatusReply> {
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
    async fn call(&self, method: Method, bucket: &str, key: &str, query: &[(&str, String)], headers: HeaderMap, body: In) -> Result<Response<Body>, StatusReply> {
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

    async fn text(&self, bucket: &str, query: &[(&str, String)]) -> Result<String, StatusReply> {
        let res = self.call(Method::GET, bucket, "", query, HeaderMap::new(), none()).await?;
        let body = res.into_body().collect().await.map_err(|e| fail(StatusCode::Failure, e.to_string()))?.to_bytes();
        Ok(String::from_utf8_lossy(&body).into_owned())
    }

    /// One page of what is directly under `prefix`.
    async fn list(&self, bucket: &str, prefix: &str, token: Option<&str>, max: u32) -> Result<Listing, StatusReply> {
        if bucket.is_empty() {
            let xml = self.text("", &[]).await?;
            let files = xml_tags(&xml, "Bucket").into_iter().filter_map(|b| Some(File::new(unescape(b, "Name")?, dir()))).collect::<Vec<_>>();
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
                files.push(File::new(name, dir()));
            }
        }
        for c in &contents {
            let key = unescape(c, "Key").unwrap_or_default();
            // The marker of an empty directory, `mkdir` made.
            let name = key.strip_prefix(prefix).unwrap_or(&key);
            if !name.is_empty() {
                let size = unescape(c, "Size").and_then(|s| s.parse().ok()).unwrap_or(0);
                let mtime = unescape(c, "LastModified").and_then(|t| parse_iso8601_ms(&t)).map(|ms| (ms / 1000) as u32);
                files.push(File::new(name, file(size, mtime)));
            }
        }
        let next = (unescape(&xml, "IsTruncated").as_deref() == Some("true")).then(|| unescape(&xml, "NextContinuationToken")).flatten();
        Ok(Listing { any: !prefixes.is_empty() || !contents.is_empty(), files, next })
    }

    async fn attrs(&self, bucket: &str, key: &str) -> Result<FileAttributes, StatusReply> {
        if bucket.is_empty() {
            return Ok(dir());
        }
        if key.is_empty() {
            self.call(Method::HEAD, bucket, "", &[], HeaderMap::new(), none()).await?;
            return Ok(dir());
        }
        match self.call(Method::HEAD, bucket, key, &[], HeaderMap::new(), none()).await {
            Ok(res) => Ok(file(length(&res), mtime(&res))),
            Err(e) if e.status_code == StatusCode::NoSuchFile && self.list(bucket, &format!("{key}/"), None, 1).await?.any => Ok(dir()),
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
    Dir { bucket: String, prefix: String, token: Option<String>, done: bool },
    Read(Reading),
    Write { written: u64, data: Option<mpsc::Sender<Bytes>>, put: JoinHandle<Result<(), StatusReply>> },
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
    fn get(&mut self, handle: &SftpHandle) -> Result<&mut Open, StatusReply> {
        let h = String::from_utf8_lossy(handle.as_bytes());
        self.open.get_mut(h.as_ref()).ok_or_else(|| fail(StatusCode::Failure, "no such handle"))
    }

    fn add(&mut self, id: u32, open: Open) -> Handle {
        self.next += 1;
        self.open.insert(self.next.to_string(), open);
        Handle { id, handle: self.next.to_string().into() }
    }
}

impl russh_sftp::server::Handler for Sftp {
    type Error = StatusReply;

    fn unimplemented(&self) -> StatusReply {
        StatusReply::new(StatusCode::OpUnsupported)
    }

    async fn init(&mut self, _: u32, _: HashMap<String, String>) -> Result<Version, StatusReply> {
        Ok(Version::new())
    }

    async fn realpath(&mut self, id: u32, path: SftpString) -> Result<Name, StatusReply> {
        let (bucket, key) = split(&path)?;
        let path = match (bucket.as_str(), key.as_str()) {
            ("", _) => "/".to_owned(),
            (b, "") => format!("/{b}"),
            (b, k) => format!("/{b}/{k}"),
        };
        Ok(Name { id, files: vec![File::dummy(path)] })
    }

    async fn stat(&mut self, id: u32, path: SftpString) -> Result<Attrs, StatusReply> {
        let (bucket, key) = split(&path)?;
        Ok(Attrs { id, attrs: self.client.attrs(&bucket, &key).await? })
    }

    async fn lstat(&mut self, id: u32, path: SftpString) -> Result<Attrs, StatusReply> {
        self.stat(id, path).await
    }

    async fn fstat(&mut self, id: u32, handle: SftpHandle) -> Result<Attrs, StatusReply> {
        let attrs = match self.get(&handle)? {
            Open::Dir { .. } => dir(),
            Open::Read(r) => file(r.size, r.mtime),
            Open::Write { written, .. } => file(*written, None),
        };
        Ok(Attrs { id, attrs })
    }

    async fn setstat(&mut self, id: u32, _: SftpString, _: FileAttributes) -> Result<Status, StatusReply> {
        Ok(ok(id))
    }

    async fn fsetstat(&mut self, id: u32, _: SftpHandle, _: FileAttributes) -> Result<Status, StatusReply> {
        Ok(ok(id))
    }

    async fn opendir(&mut self, id: u32, path: SftpString) -> Result<Handle, StatusReply> {
        let (bucket, key) = split(&path)?;
        if !self.client.attrs(&bucket, &key).await?.is_dir() {
            return Err(fail(StatusCode::Failure, "not a directory"));
        }
        let prefix = if key.is_empty() { key } else { format!("{key}/") };
        Ok(self.add(id, Open::Dir { bucket, prefix, token: None, done: false }))
    }

    async fn readdir(&mut self, id: u32, handle: SftpHandle) -> Result<Name, StatusReply> {
        let client = self.client.clone();
        let Open::Dir { bucket, prefix, token, done } = self.get(&handle)? else {
            return Err(fail(StatusCode::Failure, "not a directory"));
        };
        // A page can hold only the directory's own marker.
        while !*done {
            let page = client.list(bucket, prefix, token.as_deref(), 1000).await?;
            *done = page.next.is_none();
            *token = page.next;
            if !page.files.is_empty() {
                return Ok(Name { id, files: page.files });
            }
        }
        Err(StatusCode::Eof.into())
    }

    async fn open(&mut self, id: u32, path: SftpString, flags: OpenFlags, _: FileAttributes) -> Result<Handle, StatusReply> {
        let (bucket, key) = split(&path)?;
        if key.is_empty() {
            return Err(fail(StatusCode::Failure, "buckets are directories"));
        }
        if !flags.contains(OpenFlags::WRITE) {
            let res = self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await?;
            let version = res.headers().get("x-amz-version-id").and_then(|v| v.to_str().ok()).map(str::to_owned);
            let reading = Reading { bucket, key, version, size: length(&res), mtime: mtime(&res), body: None, at: 0, buf: Bytes::new() };
            return Ok(self.add(id, Open::Read(reading)));
        }
        if flags.intersects(OpenFlags::READ | OpenFlags::APPEND) {
            return Err(fail(StatusCode::OpUnsupported, "objects are written whole: open them to write only"));
        }
        if flags.contains(OpenFlags::EXCLUDE) && self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await.is_ok() {
            return Err(fail(StatusCode::Failure, "the file exists"));
        }
        let (tx, rx) = mpsc::channel(4);
        let client = self.client.clone();
        let put = tokio::spawn(async move { client.call(Method::PUT, &bucket, &key, &[], HeaderMap::new(), Upload(rx).boxed()).await.map(drop) });
        Ok(self.add(id, Open::Write { written: 0, data: Some(tx), put }))
    }

    async fn write(&mut self, id: u32, handle: SftpHandle, offset: u64, data: Vec<u8>) -> Result<Status, StatusReply> {
        let Open::Write { written, data: Some(tx), .. } = self.get(&handle)? else {
            return Err(fail(StatusCode::Failure, "not open to write"));
        };
        if offset != *written {
            return Err(fail(StatusCode::Failure, "files are written in one pass, from the start"));
        }
        *written += data.len() as u64;
        if tx.send(Bytes::from(data)).await.is_err() {
            // The upload ended early; closing the handle says why.
            return Err(fail(StatusCode::Failure, "the upload failed"));
        }
        Ok(ok(id))
    }

    async fn read(&mut self, id: u32, handle: SftpHandle, offset: u64, len: u32) -> Result<Data, StatusReply> {
        let client = self.client.clone();
        let Open::Read(r) = self.get(&handle)? else {
            return Err(fail(StatusCode::Failure, "not open to read"));
        };
        if offset >= r.size {
            return Err(StatusCode::Eof.into());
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
        let mut out = Vec::with_capacity(len as usize);
        while out.len() < len as usize {
            if r.buf.is_empty() {
                match body.frame().await {
                    Some(Ok(f)) => r.buf = f.into_data().unwrap_or_default(),
                    Some(Err(e)) => return Err(fail(StatusCode::Failure, e.to_string())),
                    None => break,
                }
                continue;
            }
            let n = r.buf.len().min(len as usize - out.len());
            out.extend_from_slice(&r.buf.split_to(n));
        }
        r.at += out.len() as u64;
        if out.is_empty() {
            return Err(StatusCode::Eof.into());
        }
        Ok(Data { id, data: out })
    }

    async fn close(&mut self, id: u32, handle: SftpHandle) -> Result<Status, StatusReply> {
        let h = String::from_utf8_lossy(handle.as_bytes()).into_owned();
        match self.open.remove(&h) {
            None => Err(fail(StatusCode::Failure, "no such handle")),
            Some(Open::Write { data, put, .. }) => {
                drop(data);
                put.await.map_err(|e| fail(StatusCode::Failure, e.to_string()))??;
                Ok(ok(id))
            }
            Some(_) => Ok(ok(id)),
        }
    }

    async fn remove(&mut self, id: u32, path: SftpString) -> Result<Status, StatusReply> {
        let (bucket, key) = split(&path)?;
        if key.is_empty() {
            return Err(fail(StatusCode::Failure, "buckets are directories"));
        }
        self.client.call(Method::HEAD, &bucket, &key, &[], HeaderMap::new(), none()).await?;
        self.client.call(Method::DELETE, &bucket, &key, &[], HeaderMap::new(), none()).await?;
        Ok(ok(id))
    }

    async fn mkdir(&mut self, id: u32, path: SftpString, _: FileAttributes) -> Result<Status, StatusReply> {
        let (bucket, key) = split(&path)?;
        let length = HeaderMap::from_iter([(header::CONTENT_LENGTH, header::HeaderValue::from_static("0"))]);
        match (bucket.as_str(), key.as_str()) {
            ("", _) => return Err(fail(StatusCode::Failure, "the root exists")),
            (b, "") => self.client.call(Method::PUT, b, "", &[], length, none()).await?,
            (b, k) => self.client.call(Method::PUT, b, &format!("{k}/"), &[], length, none()).await?,
        };
        Ok(ok(id))
    }

    async fn rmdir(&mut self, id: u32, path: SftpString) -> Result<Status, StatusReply> {
        let (bucket, key) = split(&path)?;
        match (bucket.as_str(), key.as_str()) {
            ("", _) => return Err(fail(StatusCode::PermissionDenied, "the root stays")),
            (b, "") => self.client.call(Method::DELETE, b, "", &[], HeaderMap::new(), none()).await?,
            (b, k) => {
                let marker = format!("{k}/");
                let page = self.client.list(b, &marker, None, 2).await?;
                if !page.any {
                    return Err(StatusCode::NoSuchFile.into());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_resolve_from_the_root() {
        let s = |p: &str| split(p).unwrap();
        assert_eq!(s("."), (String::new(), String::new()));
        assert_eq!(s("/photos"), ("photos".into(), String::new()));
        assert_eq!(s("photos/2024/./a.jpg"), ("photos".into(), "2024/a.jpg".into()));
        assert_eq!(s("/photos/2024/../b.jpg/"), ("photos".into(), "b.jpg".into()));
        assert_eq!(s("/../../x"), ("x".into(), String::new()));
    }
}
