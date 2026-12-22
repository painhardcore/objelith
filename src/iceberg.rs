//! An Apache Iceberg REST catalog under `/_iceberg/v1/` on the S3 port: Spark, Trino, Flink,
//! DuckDB and PyIceberg find, create and commit tables here, and read and write their files
//! over S3 as usual. A warehouse is a bucket (`warehouse=s3://bucket` or `bucket`).
//!
//! The catalog's own state is small JSON objects in that bucket under `.iceberg/`: a `.ns`
//! object per namespace, with its properties, and a `<table>.tbl` pointer per table, naming its
//! current metadata file. A commit writes a new metadata file and then swaps the pointer with an
//! `If-Match` conditional write, so of two concurrent commits one wins and the other gets the
//! 409 that tells clients to retry. Being objects, they go through the same encryption,
//! versioning, replication and events as any other.
//!
//! Clients sign in with OAuth2 client credentials (`POST /v1/oauth/tokens`, an access key as
//! the client id and its secret key as the secret), and each operation needs the S3 permission
//! it amounts to on the warehouse bucket: `s3:ListBucket` to list, `s3:GetObject` to load,
//! `s3:PutObject` to create and commit, `s3:DeleteObject` to drop, on the key
//! `<namespace>/<table>`, and on each file the catalog reads, writes or purges at a location the
//! client chose. Tables keep format version 2.

use std::{net::IpAddr, sync::Arc};

use base64::Engine;
use hyper::{HeaderMap, Method, Response, StatusCode, header};
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value, json};

use crate::{
    auth::{self, Payload, Users},
    notify::{Origin, Source},
    oidc,
    s3::{self, Body, S3Error, State, empty, full, unix_ms},
};

pub const PREFIX: &str = "/_iceberg/";
/// Where the catalog keeps its objects in a warehouse bucket.
const ROOT: &str = ".iceberg/";
const NS: &str = ".ns";
const TABLE: &str = ".tbl";
const TOKEN_SECS: i64 = 3600;
const TOKEN_EXCHANGE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const MAX_BODY: usize = 8 << 20;
const MAX_METADATA: usize = 64 << 20;

#[derive(Debug)]
struct Fail {
    status: StatusCode,
    kind: &'static str,
    message: String,
}

type Res<T> = Result<T, Fail>;

fn fail(status: StatusCode, kind: &'static str, message: impl Into<String>) -> Fail {
    Fail { status, kind, message: message.into() }
}

fn bad(message: impl Into<String>) -> Fail {
    fail(StatusCode::BAD_REQUEST, "BadRequestException", message)
}

fn commit_failed(message: impl Into<String>) -> Fail {
    fail(StatusCode::CONFLICT, "CommitFailedException", message)
}

impl From<S3Error> for Fail {
    fn from(e: S3Error) -> Fail {
        let kind = match e.code {
            "NoSuchBucket" => "NoSuchWarehouseException",
            "NoSuchKey" => "NoSuchTableException", // dropped or renamed since it was read
            "AccessDenied" => "ForbiddenException",
            "PreconditionFailed" | "ConditionalRequestConflict" => "CommitFailedException",
            _ if e.status.is_server_error() => "ServiceFailureException",
            _ => "BadRequestException",
        };
        let status = if kind == "CommitFailedException" { StatusCode::CONFLICT } else { e.status };
        Fail { status, kind, message: e.message }
    }
}

/// Answers a catalog request; errors are the spec's JSON, not S3's XML.
#[allow(clippy::too_many_arguments)]
pub async fn handle(st: &State, method: &Method, path: &str, query: &str, h: &HeaderMap, payload: Payload, ip: Option<IpAddr>, request_id: &str) -> Response<Body> {
    let res = serve(st, method, path, query, h, payload, ip, request_id).await;
    res.unwrap_or_else(|e| {
        let body = json!({"error": {"message": e.message, "type": e.kind, "code": e.status.as_u16()}});
        Response::builder().status(e.status).header(header::CONTENT_TYPE, "application/json").body(full(body.to_string())).expect("valid response")
    })
}

fn reply(v: Value) -> Res<Response<Body>> {
    Ok(Response::builder().header(header::CONTENT_TYPE, "application/json").body(full(v.to_string())).expect("valid response"))
}

fn no_content() -> Res<Response<Body>> {
    Ok(Response::builder().status(StatusCode::NO_CONTENT).body(empty()).expect("valid response"))
}

/// One request's context: who asks, about which warehouse.
struct Cx<'a> {
    st: &'a State,
    users: Arc<Users>,
    user: String,
    bucket: String,
    h: &'a HeaderMap,
    ip: Option<IpAddr>,
    origin: Origin,
}

impl Cx<'_> {
    async fn may(&self, action: &'static str, key: &str) -> Res<()> {
        Ok(s3::allowed(self.st, &self.users, &self.user, action, &self.bucket, key, self.h, self.ip).await?)
    }

    async fn read(&self, key: &str) -> Res<Option<(Value, String)>> {
        match s3::read_small(self.st, &self.bucket, key, MAX_METADATA).await? {
            None => Ok(None),
            Some((bytes, etag)) => Ok(Some((serde_json::from_slice(&bytes).map_err(|e| fail(StatusCode::INTERNAL_SERVER_ERROR, "ServiceFailureException", format!("{key}: not JSON: {e}")))?, etag))),
        }
    }

    async fn write(&self, key: &str, v: &Value, if_match: Option<&str>) -> Res<()> {
        Ok(s3::write_small(self.st, &self.bucket, key, v.to_string().into_bytes(), if_match, &self.origin).await?)
    }

    async fn delete(&self, key: &str, if_match: Option<&str>) -> Res<()> {
        Ok(s3::delete_small(self.st, &self.bucket, key, if_match, &self.origin).await?)
    }

    /// Every key and common prefix under `prefix`, at `/` if `delimited`.
    async fn list(&self, prefix: &str, delimited: bool) -> Res<(Vec<String>, Vec<String>)> {
        let (mut keys, mut prefixes, mut marker) = (Vec::new(), Vec::new(), String::new());
        loop {
            let l = s3::list_small(self.st, &self.bucket, prefix, delimited.then_some("/"), &marker).await?;
            keys.extend(l.objects.into_iter().map(|(k, _)| k));
            prefixes.extend(l.prefixes);
            match l.last {
                Some(last) if l.truncated => marker = last,
                _ => return Ok((keys, prefixes)),
            }
        }
    }

    async fn namespace_exists(&self, ns: &[String]) -> Res<bool> {
        Ok(self.read(&format!("{}{NS}", dir(ns))).await?.is_some())
    }

    async fn need_namespace(&self, ns: &[String]) -> Res<()> {
        if self.namespace_exists(ns).await? { Ok(()) } else { Err(no_namespace(ns)) }
    }

    /// The table's pointer and its ETag, and the metadata it names.
    async fn table(&self, ns: &[String], name: &str) -> Res<Option<(Value, String, Value)>> {
        let Some((pointer, etag)) = self.read(&table_key(ns, name)).await? else { return Ok(None) };
        let location = pointer["metadata-location"].as_str().unwrap_or_default();
        let key = self.key_of(location)?;
        // After a rename, or with a location of its own, the file is not where the table's
        // permission reaches.
        if !key.starts_with(&format!("{}/", resource(ns, Some(name)))) {
            self.may("s3:GetObject", &key).await?;
        }
        let (metadata, _) = self.read(&key).await?.ok_or_else(|| fail(StatusCode::INTERNAL_SERVER_ERROR, "ServiceFailureException", format!("The metadata file {location} is gone")))?;
        Ok(Some((pointer, etag, metadata)))
    }

    /// The key in this warehouse of an `s3://bucket/key` location.
    fn key_of(&self, location: &str) -> Res<String> {
        let rest = ["s3://", "s3a://", "s3n://"].iter().find_map(|s| location.strip_prefix(s)).ok_or_else(|| bad(format!("{location} is not an s3:// location")))?;
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket != self.bucket {
            return Err(bad(format!("{location} is outside warehouse {}: tables live in their warehouse's bucket", self.bucket)));
        }
        Ok(key.to_owned())
    }

    /// What clients need besides the metadata: where to reach the files.
    fn config(&self) -> Value {
        let region = s3::region().unwrap_or_else(|| "us-east-1".into());
        let scheme = if crate::policy::SECURE_TRANSPORT.load(std::sync::atomic::Ordering::Relaxed) { "https" } else { "http" };
        match self.h.get(header::HOST).and_then(|v| v.to_str().ok()) {
            Some(host) => json!({"s3.endpoint": format!("{scheme}://{host}"), "s3.path-style-access": "true", "s3.region": region}),
            None => json!({"s3.region": region}),
        }
    }
}

fn no_namespace(ns: &[String]) -> Fail {
    fail(StatusCode::NOT_FOUND, "NoSuchNamespaceException", format!("Namespace does not exist: {}", ns.join(".")))
}

fn no_table(ns: &[String], name: &str) -> Fail {
    fail(StatusCode::NOT_FOUND, "NoSuchTableException", format!("Table does not exist: {}.{name}", ns.join(".")))
}

/// A namespace level or table name: not empty, no `/` or control characters, not starting with
/// `.` (which the catalog's own objects do).
fn name(s: &str) -> Res<String> {
    if s.is_empty() || s.len() > 255 || s.starts_with('.') || s.contains('/') || s.chars().any(char::is_control) {
        return Err(bad(format!("Invalid name {s:?}: names are 1-255 characters, without / or control characters, not starting with .")));
    }
    Ok(s.to_owned())
}

/// A namespace from a path segment, its levels separated by the unit separator (%1F).
fn namespace(segment: &str) -> Res<Vec<String>> {
    segment.split('\u{1f}').map(name).collect()
}

fn namespace_json(v: &Value) -> Res<Vec<String>> {
    v.as_array().filter(|a| !a.is_empty()).ok_or_else(|| bad("A namespace is a non-empty array of strings"))?.iter().map(|l| name(l.as_str().unwrap_or_default())).collect()
}

fn dir(ns: &[String]) -> String {
    ns.iter().fold(ROOT.to_owned(), |d, l| d + l + "/")
}

fn table_key(ns: &[String], name: &str) -> String {
    format!("{}{name}{TABLE}", dir(ns))
}

/// The S3 key permissions are checked on for a namespace or table.
fn resource(ns: &[String], table: Option<&str>) -> String {
    ns.iter().map(String::as_str).chain(table).collect::<Vec<_>>().join("/")
}

#[allow(clippy::too_many_arguments)]
async fn serve(st: &State, method: &Method, path: &str, query: &str, h: &HeaderMap, mut payload: Payload, ip: Option<IpAddr>, request_id: &str) -> Res<Response<Body>> {
    let not_found = || fail(StatusCode::NOT_FOUND, "NotFoundException", "No such catalog endpoint");
    let rest = path.strip_prefix(PREFIX).and_then(|p| p.strip_prefix("v1/")).ok_or_else(not_found)?;
    let segs: Vec<String> = rest.split('/').map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned()).collect();
    let segs: Vec<&str> = segs.iter().map(String::as_str).collect();
    let q = auth::decode_query(query);
    let param = |k: &str| q.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let users = st.users();
    if *method == Method::POST && segs == ["oauth", "tokens"] {
        let form = payload.read_all(64 << 10).await?;
        return token(&users, &String::from_utf8_lossy(&form), h);
    }
    let mut body = async || -> Res<Value> {
        let bytes = payload.read_all(MAX_BODY).await?;
        serde_json::from_slice(&bytes).map_err(|e| bad(format!("The body is not JSON: {e}")))
    };

    let unauthorized = || fail(StatusCode::UNAUTHORIZED, "NotAuthorizedException", "Sign in with OAuth2 client credentials: an access key and its secret key, at /v1/oauth/tokens");
    let token = h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).ok_or_else(unauthorized)?;
    let user = oidc::bearer_user(token.trim(), &users, unix_ms() / 1000).ok_or_else(unauthorized)?.id.clone();
    let origin = Origin { request_id: request_id.to_owned(), ip, principal: user.clone(), source: Source::Client };

    if segs == ["config"] {
        let warehouse = param("warehouse").ok_or_else(|| bad("Name the warehouse: ?warehouse=s3://bucket"))?;
        let bucket = warehouse.trim_start_matches("s3://").trim_end_matches('/').to_owned();
        let cx = Cx { st, users, user, bucket: bucket.clone(), h, ip, origin };
        cx.may("s3:ListBucket", "").await?;
        return reply(json!({"defaults": {}, "overrides": {"prefix": bucket}}));
    }
    let [bucket, rest @ ..] = &segs[..] else { return Err(not_found()) };
    let cx = Cx { st, users, user, bucket: bucket.to_string(), h, ip, origin };
    let read = *method == Method::GET || *method == Method::HEAD;
    match (method.clone(), rest) {
        (Method::GET, ["namespaces"]) => {
            let parent = param("parent").map(namespace).transpose()?.unwrap_or_default();
            cx.may("s3:ListBucket", "").await?;
            if !parent.is_empty() {
                cx.need_namespace(&parent).await?;
            }
            let (_, prefixes) = cx.list(&dir(&parent), true).await?;
            let children = prefixes.iter().filter_map(|p| p.strip_suffix('/')?.rsplit('/').next()).map(|c| parent.iter().cloned().chain([c.to_owned()]).collect::<Vec<_>>());
            reply(json!({"namespaces": children.collect::<Vec<_>>()}))
        }
        (Method::POST, ["namespaces"]) => {
            let b = body().await?;
            let ns = namespace_json(&b["namespace"])?;
            let props = b.get("properties").cloned().unwrap_or_else(|| json!({}));
            if !props.is_object() {
                return Err(bad("properties must be an object"));
            }
            cx.may("s3:PutObject", &resource(&ns, None)).await?;
            match cx.write(&format!("{}{NS}", dir(&ns)), &json!({"properties": props}), None).await {
                Err(e) if e.kind == "CommitFailedException" => Err(fail(StatusCode::CONFLICT, "AlreadyExistsException", format!("Namespace already exists: {}", ns.join(".")))),
                r => r.and_then(|()| reply(json!({"namespace": ns, "properties": props}))),
            }
        }
        (_, ["namespaces", ns]) if read => {
            let ns = namespace(ns)?;
            cx.may("s3:GetObject", &resource(&ns, None)).await?;
            let (marker, _) = cx.read(&format!("{}{NS}", dir(&ns))).await?.ok_or_else(|| no_namespace(&ns))?;
            if *method == Method::HEAD {
                return no_content();
            }
            reply(json!({"namespace": ns, "properties": marker["properties"]}))
        }
        (Method::DELETE, ["namespaces", ns]) => {
            let ns = namespace(ns)?;
            cx.may("s3:DeleteObject", &resource(&ns, None)).await?;
            cx.need_namespace(&ns).await?;
            let marker = format!("{}{NS}", dir(&ns));
            let (keys, prefixes) = cx.list(&dir(&ns), true).await?;
            if !prefixes.is_empty() || keys.iter().any(|k| *k != marker) {
                return Err(fail(StatusCode::CONFLICT, "NamespaceNotEmptyException", format!("Namespace is not empty: {}", ns.join("."))));
            }
            cx.delete(&marker, None).await?;
            no_content()
        }
        (Method::POST, ["namespaces", ns, "properties"]) => {
            let ns = namespace(ns)?;
            let b = body().await?;
            cx.may("s3:PutObject", &resource(&ns, None)).await?;
            let key = format!("{}{NS}", dir(&ns));
            let (mut marker, etag) = cx.read(&key).await?.ok_or_else(|| no_namespace(&ns))?;
            let props = marker["properties"].as_object_mut().ok_or_else(|| bad("Corrupt namespace"))?;
            let (mut removed, mut missing) = (Vec::new(), Vec::new());
            for r in b["removals"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                if props.remove(r).is_some() { removed.push(r) } else { missing.push(r) }
            }
            let updates = b["updates"].as_object().cloned().unwrap_or_default();
            let updated: Vec<String> = updates.keys().cloned().collect();
            props.extend(updates);
            cx.write(&key, &marker, Some(&etag)).await?;
            reply(json!({"updated": updated, "removed": removed, "missing": missing}))
        }
        (Method::GET, ["namespaces", ns, "tables"]) => {
            let ns = namespace(ns)?;
            cx.may("s3:ListBucket", "").await?;
            cx.need_namespace(&ns).await?;
            let d = dir(&ns);
            let (keys, _) = cx.list(&d, true).await?;
            let ids: Vec<Value> = keys.iter().filter_map(|k| k.strip_prefix(&d)?.strip_suffix(TABLE)).map(|n| json!({"namespace": ns, "name": n})).collect();
            reply(json!({"identifiers": ids}))
        }
        (Method::POST, ["namespaces", ns, "tables"]) => {
            let ns = namespace(ns)?;
            create_table(&cx, ns, body().await?).await
        }
        (Method::POST, ["namespaces", ns, "register"]) => {
            let ns = namespace(ns)?;
            let b = body().await?;
            let table = name(b["name"].as_str().unwrap_or_default())?;
            cx.may("s3:PutObject", &resource(&ns, Some(&table))).await?;
            cx.need_namespace(&ns).await?;
            let location = b["metadata-location"].as_str().ok_or_else(|| bad("metadata-location is required"))?;
            let file = cx.key_of(location)?;
            cx.may("s3:GetObject", &file).await?;
            let (metadata, _) = cx.read(&file).await?.ok_or_else(|| bad(format!("No metadata file at {location}")))?;
            whole(&metadata)?;
            match cx.write(&table_key(&ns, &table), &json!({"metadata-location": location}), None).await {
                Err(e) if e.kind == "CommitFailedException" => Err(fail(StatusCode::CONFLICT, "AlreadyExistsException", format!("Table already exists: {}.{table}", ns.join(".")))),
                r => r.and_then(|()| reply(json!({"metadata-location": location, "metadata": metadata, "config": cx.config()}))),
            }
        }
        (_, ["namespaces", ns, "tables", table]) if read => {
            let (ns, table) = (namespace(ns)?, name(table)?);
            cx.may("s3:GetObject", &resource(&ns, Some(&table))).await?;
            let (pointer, _, metadata) = cx.table(&ns, &table).await?.ok_or_else(|| no_table(&ns, &table))?;
            if *method == Method::HEAD {
                return no_content();
            }
            reply(json!({"metadata-location": pointer["metadata-location"], "metadata": metadata, "config": cx.config()}))
        }
        (Method::POST, ["namespaces", ns, "tables", table]) => {
            let (ns, table) = (namespace(ns)?, name(table)?);
            let b = body().await?;
            cx.may("s3:PutObject", &resource(&ns, Some(&table))).await?;
            let (requirements, updates) = (b["requirements"].as_array().cloned().unwrap_or_default(), b["updates"].as_array().cloned().unwrap_or_default());
            let (location, metadata) = commit(&cx, &ns, &table, &requirements, &updates).await?;
            reply(json!({"metadata-location": location, "metadata": metadata}))
        }
        (Method::DELETE, ["namespaces", ns, "tables", table]) => {
            let (ns, table) = (namespace(ns)?, name(table)?);
            cx.may("s3:DeleteObject", &resource(&ns, Some(&table))).await?;
            let (_, etag) = cx.read(&table_key(&ns, &table)).await?.ok_or_else(|| no_table(&ns, &table))?;
            let mut files = Vec::new();
            if param("purgeRequested") == Some("true") {
                let (_, _, metadata) = cx.table(&ns, &table).await?.ok_or_else(|| no_table(&ns, &table))?;
                let dir = cx.key_of(metadata["location"].as_str().unwrap_or_default())?;
                files = cx.list(&format!("{}/", dir.trim_end_matches('/')), false).await?.0;
            }
            for key in &files {
                cx.may("s3:DeleteObject", key).await?;
            }
            cx.delete(&table_key(&ns, &table), Some(&etag)).await?;
            // ponytail: deletes the latest version of each key, one at a time; fine for a table's files, slow for millions.
            for key in &files {
                cx.delete(key, None).await?;
            }
            no_content()
        }
        (Method::POST, ["tables", "rename"]) => {
            let b = body().await?;
            let (from_ns, from) = (namespace_json(&b["source"]["namespace"])?, name(b["source"]["name"].as_str().unwrap_or_default())?);
            let (to_ns, to) = (namespace_json(&b["destination"]["namespace"])?, name(b["destination"]["name"].as_str().unwrap_or_default())?);
            cx.may("s3:DeleteObject", &resource(&from_ns, Some(&from))).await?;
            cx.may("s3:PutObject", &resource(&to_ns, Some(&to))).await?;
            let (pointer, etag) = cx.read(&table_key(&from_ns, &from)).await?.ok_or_else(|| no_table(&from_ns, &from))?;
            cx.need_namespace(&to_ns).await?;
            // ponytail: two writes, not one: a crash between them leaves the table under both names; dropping either then leaves the other.
            let new = table_key(&to_ns, &to);
            match cx.write(&new, &pointer, None).await {
                Err(e) if e.kind == "CommitFailedException" => return Err(fail(StatusCode::CONFLICT, "AlreadyExistsException", format!("Table already exists: {}.{to}", to_ns.join(".")))),
                r => r?,
            }
            if let Err(e) = cx.delete(&table_key(&from_ns, &from), Some(&etag)).await {
                // Committed to, dropped or renamed since it was read: take the new name back. Not
                // after a server error, which may have deleted the old name all the same.
                if e.status.is_client_error()
                    && let Some((p, etag)) = cx.read(&new).await?
                    && p == pointer
                {
                    cx.delete(&new, Some(&etag)).await?;
                }
                return Err(e);
            }
            no_content()
        }
        _ => Err(not_found()),
    }
}

/// OAuth2 client credentials (RFC 6749 section 4.4): an access key and its secret key, in the
/// form or in HTTP Basic authorization (section 2.3.1), for a bearer token, as Iceberg clients ask
/// at `/v1/oauth/tokens`. Iceberg's Java client renews a token by exchanging it (RFC 8693) for a
/// new one, or once it has expired, with its keys in Basic authorization.
fn token(users: &Users, form: &str, h: &HeaderMap) -> Res<Response<Body>> {
    let mut pairs = auth::decode_query(&form.replace('+', "%20"));
    let basic = h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Basic "));
    if let Some((id, secret)) = basic.and_then(|b| base64::engine::general_purpose::STANDARD.decode(b.trim()).ok()).and_then(|b| String::from_utf8(b).ok()).as_deref().and_then(|s| s.split_once(':')) {
        let dec = |s: &str| percent_decode_str(&s.replace('+', "%20")).decode_utf8_lossy().into_owned();
        pairs.extend([("client_id".to_owned(), dec(id)), ("client_secret".to_owned(), dec(secret))]);
    }
    let get = |k: &str| pairs.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str()).unwrap_or_default();
    let refuse = |status: StatusCode, error: &str, why: &str| {
        let body = json!({"error": error, "error_description": why}).to_string();
        Ok(Response::builder().status(status).header(header::CONTENT_TYPE, "application/json").body(full(body)).expect("valid response"))
    };
    let same = |a: &str, b: &str| a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |x, (p, q)| x | (p ^ q)) == 0;
    let user = match get("grant_type") {
        TOKEN_EXCHANGE if basic.is_none() => oidc::bearer_user(get("subject_token"), users, unix_ms() / 1000),
        "client_credentials" | TOKEN_EXCHANGE => users.get(get("client_id")).filter(|u| same(&u.creds.secret_key, get("client_secret"))),
        _ => return refuse(StatusCode::BAD_REQUEST, "unsupported_grant_type", "Only client_credentials and token exchange are offered"),
    };
    let Some(user) = user else {
        return refuse(StatusCode::UNAUTHORIZED, "invalid_client", "Unknown access key, wrong secret key or expired token");
    };
    // A token names only the user, so it would carry all of the user's policies.
    if user.limit.is_some() {
        return refuse(StatusCode::UNAUTHORIZED, "invalid_client", "Keys limited to some of their user's policies can't sign in to the catalog");
    }
    reply(json!({
        "access_token": oidc::bearer(&user.creds, unix_ms() / 1000 + TOKEN_SECS),
        "token_type": "bearer",
        "expires_in": TOKEN_SECS,
        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
    }))
}

async fn create_table(cx: &Cx<'_>, ns: Vec<String>, b: Value) -> Res<Response<Body>> {
    let table = name(b["name"].as_str().unwrap_or_default())?;
    cx.may("s3:PutObject", &resource(&ns, Some(&table))).await?;
    cx.need_namespace(&ns).await?;
    if cx.read(&table_key(&ns, &table)).await?.is_some() {
        return Err(fail(StatusCode::CONFLICT, "AlreadyExistsException", format!("Table already exists: {}.{table}", ns.join("."))));
    }
    let location = match b["location"].as_str() {
        Some(l) => l.trim_end_matches('/').to_owned(),
        None => format!("s3://{}/{}", cx.bucket, resource(&ns, Some(&table))),
    };
    cx.key_of(&location)?;
    let mut props = b["properties"].as_object().cloned().unwrap_or_default();
    // A table property only in requests: it picks the format.
    if let Some(v) = props.remove("format-version").filter(|v| v.as_str() != Some("2")) {
        return Err(bad(format!("objelith's catalog writes format version 2 tables, not {v}")));
    }
    let updates = vec![
        json!({"action": "assign-uuid", "uuid": uuid::Uuid::new_v4().to_string()}),
        json!({"action": "upgrade-format-version", "format-version": 2}),
        json!({"action": "add-schema", "schema": b["schema"]}),
        json!({"action": "set-current-schema", "schema-id": -1}),
        json!({"action": "add-spec", "spec": b.get("partition-spec").cloned().unwrap_or_else(|| json!({"spec-id": 0, "fields": []}))}),
        json!({"action": "set-default-spec", "spec-id": -1}),
        json!({"action": "add-sort-order", "sort-order": b.get("write-order").cloned().unwrap_or_else(|| json!({"order-id": 0, "fields": []}))}),
        json!({"action": "set-default-sort-order", "sort-order-id": -1}),
        json!({"action": "set-location", "location": location}),
        json!({"action": "set-properties", "updates": props}),
    ];
    if b["stage-create"].as_bool() == Some(true) {
        let mut m = Builder::new(None, unix_ms());
        for u in &updates {
            m.apply(u)?;
        }
        return reply(json!({"metadata": m.finish()?, "config": cx.config()}));
    }
    let (location, metadata) = commit(cx, &ns, &table, &[json!({"type": "assert-create"})], &updates).await?;
    reply(json!({"metadata-location": location, "metadata": metadata, "config": cx.config()}))
}

/// Checks the requirements against the table as it is, applies the updates, writes the new
/// metadata file and swaps the table's pointer to it if no one else did meanwhile. Returns the
/// metadata's location and the metadata.
async fn commit(cx: &Cx<'_>, ns: &[String], table: &str, requirements: &[Value], updates: &[Value]) -> Res<(String, Value)> {
    let current = cx.table(ns, table).await?;
    let base = current.as_ref().map(|(_, _, m)| m);
    for r in requirements {
        check(r, base)?;
    }
    if base.is_none() && !requirements.iter().any(|r| r["type"] == "assert-create") {
        return Err(no_table(ns, table));
    }
    let now = unix_ms();
    let mut b = Builder::new(base.cloned(), now);
    for u in updates {
        b.apply(u)?;
    }
    // A commit that changes nothing writes nothing.
    if let Some((pointer, _, base)) = &current
        && b.m == *base
    {
        return Ok((pointer["metadata-location"].as_str().unwrap_or_default().to_owned(), b.m));
    }
    let mut m = b.finish()?;
    let mut version = 0;
    if let Some((pointer, _, base)) = &current {
        let previous = pointer["metadata-location"].as_str().unwrap_or_default();
        let keep = m["properties"]["write.metadata.previous-versions-max"].as_str().and_then(|v| v.parse().ok()).unwrap_or(100usize);
        let log = m["metadata-log"].as_array_mut().expect("finish keeps a metadata-log");
        log.push(json!({"timestamp-ms": base["last-updated-ms"], "metadata-file": previous}));
        let excess = log.len().saturating_sub(keep);
        log.drain(..excess);
        version = previous.rsplit('/').next().and_then(|f| f.split('-').next()).and_then(|n| n.parse::<u64>().ok()).map_or(0, |n| n + 1);
    }
    let location = format!("{}/metadata/{version:05}-{}.metadata.json", m["location"].as_str().expect("finish checks it").trim_end_matches('/'), uuid::Uuid::new_v4());
    let file = cx.key_of(&location)?;
    cx.may("s3:PutObject", &file).await?;
    cx.write(&file, &m, None).await?;
    let pointer = json!({"metadata-location": location});
    cx.write(&table_key(ns, table), &pointer, current.as_ref().map(|(_, etag, _)| etag.as_str())).await.map_err(|e| {
        if e.kind == "CommitFailedException" { commit_failed(format!("{}.{table} changed meanwhile: retry", ns.join("."))) } else { e }
    })?;
    Ok((location, m))
}

/// Whether the table, as it is, meets one of a commit's requirements.
fn check(r: &Value, m: Option<&Value>) -> Res<()> {
    let kind = r["type"].as_str().unwrap_or_default();
    if kind == "assert-create" {
        return if m.is_some() { Err(commit_failed("Requirement failed: the table already exists")) } else { Ok(()) };
    }
    let Some(m) = m else { return Err(commit_failed(format!("Requirement {kind} failed: the table does not exist"))) };
    let (have, want) = match kind {
        "assert-table-uuid" => (&m["table-uuid"], &r["uuid"]),
        "assert-ref-snapshot-id" => (&m["refs"][r["ref"].as_str().unwrap_or_default()]["snapshot-id"], &r["snapshot-id"]),
        "assert-last-assigned-field-id" => (&m["last-column-id"], &r["last-assigned-field-id"]),
        "assert-current-schema-id" => (&m["current-schema-id"], &r["current-schema-id"]),
        "assert-last-assigned-partition-id" => (&m["last-partition-id"], &r["last-assigned-partition-id"]),
        "assert-default-spec-id" => (&m["default-spec-id"], &r["default-spec-id"]),
        "assert-default-sort-order-id" => (&m["default-sort-order-id"], &r["default-sort-order-id"]),
        other => return Err(bad(format!("Unknown requirement {other:?}"))),
    };
    if have != want {
        return Err(commit_failed(format!("Requirement {kind} failed: expected {want}, found {have}")));
    }
    Ok(())
}

/// Table metadata (format version 2) as updates change it. `-1` in set-current-schema,
/// set-default-spec and set-default-sort-order means the one this commit added last.
struct Builder {
    m: Value,
    last_schema: Option<i64>,
    last_spec: Option<i64>,
    last_order: Option<i64>,
    /// When a snapshot this commit adds was taken, for the snapshot log and last-updated-ms.
    snapshot_ms: Option<i64>,
    now: i64,
}

const LISTS: [&str; 8] = ["schemas", "partition-specs", "sort-orders", "snapshots", "snapshot-log", "metadata-log", "statistics", "partition-statistics"];

fn int(v: &Value, k: &str) -> Res<i64> {
    v[k].as_i64().ok_or_else(|| bad(format!("{k} must be an integer")))
}

fn object(v: &Value, what: &str) -> Res<Value> {
    if v.is_object() { Ok(v.clone()) } else { Err(bad(format!("{what} must be an object"))) }
}

fn whole(m: &Value) -> Res<()> {
    object(m, "Table metadata")?;
    if m["format-version"] != 2 {
        return Err(bad("objelith's catalog keeps tables at format version 2"));
    }
    if let Some(k) = LISTS.iter().find(|k| !m[**k].is_null() && m[**k].as_array().is_none_or(|l| l.iter().any(|e| !e.is_object()))) {
        return Err(bad(format!("The table's {k} must be a list of objects")));
    }
    if let Some(k) = ["refs", "properties"].iter().find(|k| !m[**k].is_null() && !m[**k].is_object()) {
        return Err(bad(format!("The table's {k} must be an object")));
    }
    Builder::new(Some(m.clone()), 0).finish().map(drop)
}

/// The highest field id anywhere in a schema: of fields, list elements and map keys and values.
fn max_field_id(v: &Value) -> i64 {
    match v {
        Value::Object(o) => o.iter().map(|(k, x)| if matches!(k.as_str(), "id" | "element-id" | "key-id" | "value-id") { x.as_i64().unwrap_or(0) } else { max_field_id(x) }).max().unwrap_or(0),
        Value::Array(a) => a.iter().map(max_field_id).max().unwrap_or(0),
        _ => 0,
    }
}

impl Builder {
    fn new(base: Option<Value>, now: i64) -> Builder {
        let m = base.unwrap_or_else(|| {
            json!({"format-version": 2, "last-sequence-number": 0, "last-updated-ms": now, "last-column-id": 0, "schemas": [], "partition-specs": [],
                   "last-partition-id": 999, "sort-orders": [], "properties": {}, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": [],
                   "statistics": [], "partition-statistics": []})
        });
        Builder { m, last_schema: None, last_spec: None, last_order: None, snapshot_ms: None, now }
    }

    fn list(&mut self, k: &str) -> &mut Vec<Value> {
        let o = self.m.as_object_mut().expect("metadata is an object");
        o.entry(k).or_insert_with(|| json!([]));
        o.get_mut(k).and_then(Value::as_array_mut).expect("a list")
    }

    /// The id of an entry of `list` equal to `item` but for its id, or the next free one, at
    /// least `min`; and whether it is new.
    fn place(&mut self, list: &str, id_key: &str, item: &Value, min: i64) -> (i64, bool) {
        let strip = |v: &Value| {
            let mut v = v.clone();
            v.as_object_mut().map(|o| o.remove(id_key));
            v
        };
        let entries = self.list(list);
        if let Some(e) = entries.iter().find(|e| strip(e) == strip(item)) {
            return (e[id_key].as_i64().unwrap_or(0), false);
        }
        (entries.iter().filter_map(|e| e[id_key].as_i64()).map(|i| i + 1).max().unwrap_or(min).max(min), true)
    }

    fn last_or(&self, v: i64, last: Option<i64>, what: &str) -> Res<i64> {
        if v != -1 {
            return Ok(v);
        }
        last.ok_or_else(|| bad(format!("{what} -1 names the last one this commit added, and it added none")))
    }

    fn apply(&mut self, u: &Value) -> Res<()> {
        let action = u["action"].as_str().unwrap_or_default();
        match action {
            "assign-uuid" => {
                let id = u["uuid"].as_str().ok_or_else(|| bad("uuid is required"))?;
                if self.m["table-uuid"].as_str().is_some_and(|old| old != id) {
                    return Err(bad("The table's uuid cannot change"));
                }
                self.m["table-uuid"] = json!(id);
            }
            "upgrade-format-version" => {
                if int(u, "format-version")? != 2 {
                    return Err(bad("objelith's catalog keeps tables at format version 2"));
                }
            }
            "add-schema" => {
                let mut schema = object(&u["schema"], "schema")?;
                if schema["fields"].as_array().is_none() {
                    return Err(bad("A schema needs fields"));
                }
                let high = max_field_id(&schema).max(u["last-column-id"].as_i64().unwrap_or(0));
                let (id, new) = self.place("schemas", "schema-id", &schema, 0);
                if new {
                    schema["schema-id"] = json!(id);
                    self.list("schemas").push(schema);
                }
                self.last_schema = Some(id);
                self.m["last-column-id"] = json!(self.m["last-column-id"].as_i64().unwrap_or(0).max(high));
            }
            "set-current-schema" => {
                let id = self.last_or(int(u, "schema-id")?, self.last_schema, "schema-id")?;
                if !self.list("schemas").iter().any(|s| s["schema-id"] == id) {
                    return Err(bad(format!("No schema {id}")));
                }
                self.m["current-schema-id"] = json!(id);
            }
            "add-spec" => {
                let mut spec = object(&u["spec"], "spec")?;
                let mut next = self.m["last-partition-id"].as_i64().unwrap_or(999);
                for f in spec["fields"].as_array_mut().ok_or_else(|| bad("A partition spec needs fields"))? {
                    object(f, "A partition field")?;
                    if f["field-id"].as_i64().is_none() {
                        next += 1;
                        f["field-id"] = json!(next);
                    }
                    next = next.max(int(f, "field-id")?);
                }
                let (id, new) = self.place("partition-specs", "spec-id", &spec, 0);
                if new {
                    spec["spec-id"] = json!(id);
                    self.list("partition-specs").push(spec);
                }
                self.last_spec = Some(id);
                self.m["last-partition-id"] = json!(next);
            }
            "set-default-spec" => {
                let id = self.last_or(int(u, "spec-id")?, self.last_spec, "spec-id")?;
                if !self.list("partition-specs").iter().any(|s| s["spec-id"] == id) {
                    return Err(bad(format!("No partition spec {id}")));
                }
                self.m["default-spec-id"] = json!(id);
            }
            "add-sort-order" => {
                let mut order = object(&u["sort-order"], "sort-order")?;
                let unsorted = order["fields"].as_array().ok_or_else(|| bad("A sort order needs fields"))?.is_empty();
                // Order 0 is reserved for unsorted.
                let (id, new) = if unsorted { (0, !self.list("sort-orders").iter().any(|o| o["order-id"] == 0)) } else { self.place("sort-orders", "order-id", &order, 1) };
                if new {
                    order["order-id"] = json!(id);
                    self.list("sort-orders").push(order);
                }
                self.last_order = Some(id);
            }
            "set-default-sort-order" => {
                let id = self.last_or(int(u, "sort-order-id")?, self.last_order, "sort-order-id")?;
                if !self.list("sort-orders").iter().any(|o| o["order-id"] == id) {
                    return Err(bad(format!("No sort order {id}")));
                }
                self.m["default-sort-order-id"] = json!(id);
            }
            "add-snapshot" => {
                let snap = u["snapshot"].clone();
                let id = int(&snap, "snapshot-id")?;
                if self.list("snapshots").iter().any(|s| s["snapshot-id"] == id) {
                    return Err(bad(format!("Snapshot {id} exists already")));
                }
                let seq = int(&snap, "sequence-number")?;
                let last = self.m["last-sequence-number"].as_i64().unwrap_or(0);
                if seq <= last && snap["parent-snapshot-id"].is_i64() {
                    return Err(bad(format!("Snapshot sequence number {seq} is not above the table's {last}")));
                }
                self.m["last-sequence-number"] = json!(last.max(seq));
                self.snapshot_ms = snap["timestamp-ms"].as_i64();
                self.list("snapshots").push(snap);
            }
            "set-snapshot-ref" => {
                let (name, id) = (u["ref-name"].as_str().ok_or_else(|| bad("ref-name is required"))?.to_owned(), int(u, "snapshot-id")?);
                let snap_ms = self.list("snapshots").iter().find(|s| s["snapshot-id"] == id).map(|s| s["timestamp-ms"].as_i64()).ok_or_else(|| bad(format!("No snapshot {id}")))?;
                let mut r = Map::new();
                for k in ["snapshot-id", "type", "min-snapshots-to-keep", "max-snapshot-age-ms", "max-ref-age-ms"] {
                    if !u[k].is_null() {
                        r.insert(k.to_owned(), u[k].clone());
                    }
                }
                let changed = self.m["refs"][&name]["snapshot-id"] != id;
                self.m["refs"][&name] = Value::Object(r);
                if name == "main" && changed {
                    self.m["current-snapshot-id"] = json!(id);
                    let at = if self.snapshot_ms.is_some() { snap_ms.unwrap_or(self.now) } else { self.now };
                    self.list("snapshot-log").push(json!({"timestamp-ms": at, "snapshot-id": id}));
                }
            }
            "remove-snapshots" => {
                let gone: Vec<i64> = u["snapshot-ids"].as_array().ok_or_else(|| bad("snapshot-ids is required"))?.iter().filter_map(Value::as_i64).collect();
                let hit = |v: &Value| v["snapshot-id"].as_i64().is_some_and(|i| gone.contains(&i));
                for list in ["snapshots", "snapshot-log", "statistics", "partition-statistics"] {
                    self.list(list).retain(|e| !hit(e));
                }
                let refs: Vec<String> = self.m["refs"].as_object().into_iter().flatten().filter(|(_, r)| hit(r)).map(|(n, _)| n.clone()).collect();
                for name in refs {
                    self.remove_ref(&name);
                }
            }
            "remove-snapshot-ref" => {
                let name = u["ref-name"].as_str().ok_or_else(|| bad("ref-name is required"))?.to_owned();
                self.remove_ref(&name);
            }
            "set-location" => {
                self.m["location"] = json!(u["location"].as_str().ok_or_else(|| bad("location is required"))?.trim_end_matches('/'));
            }
            "set-properties" => {
                let updates = u["updates"].as_object().ok_or_else(|| bad("updates must be an object"))?.clone();
                self.m["properties"].as_object_mut().ok_or_else(|| bad("Corrupt properties"))?.extend(updates);
            }
            "remove-properties" => {
                let props = self.m["properties"].as_object_mut().ok_or_else(|| bad("Corrupt properties"))?;
                for k in u["removals"].as_array().ok_or_else(|| bad("removals must be a list"))?.iter().filter_map(Value::as_str) {
                    props.remove(k);
                }
            }
            "set-statistics" | "set-partition-statistics" => {
                let (list, key) = if action == "set-statistics" { ("statistics", "statistics") } else { ("partition-statistics", "partition-statistics") };
                let stats = u[key].clone();
                let id = int(&stats, "snapshot-id")?;
                let l = self.list(list);
                l.retain(|s| s["snapshot-id"] != id);
                l.push(stats);
            }
            "remove-statistics" | "remove-partition-statistics" => {
                let id = int(u, "snapshot-id")?;
                self.list(if action == "remove-statistics" { "statistics" } else { "partition-statistics" }).retain(|s| s["snapshot-id"] != id);
            }
            "remove-partition-specs" | "remove-schemas" => {
                let (list, key, ids_key, current) =
                    if action == "remove-schemas" { ("schemas", "schema-id", "schema-ids", "current-schema-id") } else { ("partition-specs", "spec-id", "spec-ids", "default-spec-id") };
                let ids: Vec<i64> = u[ids_key].as_array().ok_or_else(|| bad(format!("{ids_key} is required")))?.iter().filter_map(Value::as_i64).collect();
                if self.m[current].as_i64().is_some_and(|c| ids.contains(&c)) {
                    return Err(bad(format!("Cannot remove the table's {current}")));
                }
                self.list(list).retain(|e| !e[key].as_i64().is_some_and(|i| ids.contains(&i)));
            }
            other => return Err(bad(format!("objelith's catalog does not support update {other:?}"))),
        }
        Ok(())
    }

    fn remove_ref(&mut self, name: &str) {
        if let Some(refs) = self.m["refs"].as_object_mut() {
            refs.remove(name);
        }
        if name == "main" {
            self.m.as_object_mut().expect("an object").remove("current-snapshot-id");
        }
    }

    /// The metadata, once checked to describe a whole table.
    fn finish(mut self) -> Res<Value> {
        for k in ["table-uuid", "location"] {
            if !self.m[k].is_string() {
                return Err(bad(format!("The table has no {k}")));
            }
        }
        for (k, list, id) in [("current-schema-id", "schemas", "schema-id"), ("default-spec-id", "partition-specs", "spec-id"), ("default-sort-order-id", "sort-orders", "order-id")] {
            let want = self.m[k].clone();
            if want.is_null() || !self.list(list).iter().any(|e| e[id] == want) {
                return Err(bad(format!("The table's {k} names none of its {list}")));
            }
        }
        if let Some(id) = self.m["current-snapshot-id"].as_i64()
            && !self.list("snapshots").iter().any(|s| s["snapshot-id"] == id)
        {
            return Err(bad(format!("The current snapshot {id} is not among the snapshots")));
        }
        self.m["last-updated-ms"] = json!(self.snapshot_ms.unwrap_or(self.now));
        self.list("metadata-log");
        Ok(self.m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn created() -> Value {
        let mut b = Builder::new(None, 1000);
        let schema = json!({"type": "struct", "fields": [{"id": 1, "name": "a", "required": true, "type": "long"}, {"id": 2, "name": "m", "required": false, "type": {"type": "map", "key-id": 3, "key": "string", "value-id": 4, "value": "int", "value-required": false}}]});
        for u in [
            json!({"action": "assign-uuid", "uuid": "u-1"}),
            json!({"action": "add-schema", "schema": schema}),
            json!({"action": "set-current-schema", "schema-id": -1}),
            json!({"action": "add-spec", "spec": {"fields": [{"source-id": 1, "name": "a_bucket", "transform": "bucket[4]"}]}}),
            json!({"action": "set-default-spec", "spec-id": -1}),
            json!({"action": "add-sort-order", "sort-order": {"fields": []}}),
            json!({"action": "set-default-sort-order", "sort-order-id": -1}),
            json!({"action": "set-location", "location": "s3://w/ns/t/"}),
        ] {
            b.apply(&u).unwrap();
        }
        b.finish().unwrap()
    }

    #[test]
    fn creating_assigns_ids_and_checks_completeness() {
        let m = created();
        assert_eq!((m["current-schema-id"].clone(), m["last-column-id"].clone(), m["default-spec-id"].clone()), (json!(0), json!(4), json!(0)));
        assert_eq!(m["partition-specs"][0]["fields"][0]["field-id"], 1000);
        assert_eq!((m["last-partition-id"].clone(), m["default-sort-order-id"].clone(), m["location"].clone()), (json!(1000), json!(0), json!("s3://w/ns/t")));
        // Without a schema, a table is incomplete.
        let mut b = Builder::new(None, 1);
        b.apply(&json!({"action": "assign-uuid", "uuid": "u"})).unwrap();
        b.apply(&json!({"action": "set-location", "location": "s3://w/t"})).unwrap();
        assert!(b.finish().is_err());
        assert!(Builder::new(None, 1).apply(&json!({"action": "set-current-schema", "schema-id": -1})).is_err(), "-1 with no schema added");
    }

    #[test]
    fn snapshots_move_main_and_logs() {
        let mut b = Builder::new(Some(created()), 5000);
        b.apply(&json!({"action": "add-snapshot", "snapshot": {"snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 4000, "manifest-list": "s3://w/x", "summary": {"operation": "append"}}})).unwrap();
        b.apply(&json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 7})).unwrap();
        let m = b.finish().unwrap();
        assert_eq!((m["current-snapshot-id"].clone(), m["last-sequence-number"].clone(), m["last-updated-ms"].clone()), (json!(7), json!(1), json!(4000)));
        assert_eq!(m["snapshot-log"], json!([{"timestamp-ms": 4000, "snapshot-id": 7}]));
        assert_eq!(m["refs"]["main"], json!({"snapshot-id": 7, "type": "branch"}));
        // A child snapshot must have a higher sequence number.
        let mut b = Builder::new(Some(m.clone()), 6000);
        assert!(b.apply(&json!({"action": "add-snapshot", "snapshot": {"snapshot-id": 8, "parent-snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 6000}})).is_err());
        // Removing the snapshot takes main and the current snapshot with it.
        let mut b = Builder::new(Some(m), 7000);
        b.apply(&json!({"action": "remove-snapshots", "snapshot-ids": [7]})).unwrap();
        let m = b.finish().unwrap();
        assert!(m["current-snapshot-id"].is_null() && m["refs"].as_object().unwrap().is_empty() && m["snapshot-log"].as_array().unwrap().is_empty());
    }

    #[test]
    fn evolving_reuses_equal_schemas_and_numbers_new_ones() {
        let base = created();
        let mut b = Builder::new(Some(base.clone()), 1);
        b.apply(&json!({"action": "add-schema", "schema": base["schemas"][0]})).unwrap();
        assert_eq!(b.last_schema, Some(0), "the same fields are the same schema");
        let wider = json!({"type": "struct", "fields": [{"id": 1, "name": "a", "required": true, "type": "long"}, {"id": 5, "name": "b", "required": false, "type": "string"}]});
        b.apply(&json!({"action": "add-schema", "schema": wider, "last-column-id": 5})).unwrap();
        b.apply(&json!({"action": "set-current-schema", "schema-id": -1})).unwrap();
        let m = b.finish().unwrap();
        assert_eq!((m["current-schema-id"].clone(), m["last-column-id"].clone()), (json!(1), json!(5)));
        let mut b = Builder::new(Some(m), 1);
        assert!(b.apply(&json!({"action": "remove-schemas", "schema-ids": [1]})).is_err(), "the current schema stays");
        b.apply(&json!({"action": "remove-schemas", "schema-ids": [0]})).unwrap();
        assert!(b.apply(&json!({"action": "enable-row-lineage"})).is_err());
    }

    #[test]
    fn requirements_compare_with_the_table_as_it_is() {
        let m = created();
        assert!(check(&json!({"type": "assert-create"}), None).is_ok());
        assert_eq!(check(&json!({"type": "assert-create"}), Some(&m)).unwrap_err().status, StatusCode::CONFLICT);
        assert!(check(&json!({"type": "assert-table-uuid", "uuid": "u-1"}), Some(&m)).is_ok());
        assert!(check(&json!({"type": "assert-table-uuid", "uuid": "u-2"}), Some(&m)).is_err());
        assert!(check(&json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null}), Some(&m)).is_ok(), "no main yet");
        assert!(check(&json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 3}), Some(&m)).is_err());
        assert!(check(&json!({"type": "assert-current-schema-id", "current-schema-id": 0}), Some(&m)).is_ok());
        assert!(check(&json!({"type": "assert-last-assigned-field-id", "last-assigned-field-id": 3}), Some(&m)).is_err());
        assert_eq!(check(&json!({"type": "assert-default-spec-id", "default-spec-id": 0}), None).unwrap_err().kind, "CommitFailedException");
        assert_eq!(check(&json!({"type": "assert-nothing"}), Some(&m)).unwrap_err().status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn malformed_metadata_and_updates_are_refused() {
        whole(&created()).unwrap();
        for (k, v) in [("schemas", json!(5)), ("snapshots", json!([1])), ("refs", json!([])), ("format-version", json!(1)), ("location", json!(null))] {
            let mut m = created();
            m[k] = v;
            assert!(whole(&m).is_err(), "{k}");
        }
        assert!(whole(&json!(["secret"])).is_err());
        for u in [json!({"action": "add-spec", "spec": 5}), json!({"action": "add-spec", "spec": {"fields": [5]}}), json!({"action": "add-schema"}), json!({"action": "add-sort-order", "sort-order": "x"})] {
            assert!(Builder::new(Some(created()), 1).apply(&u).is_err(), "{u}");
        }
    }

    #[tokio::test]
    async fn a_table_location_opens_nothing_the_user_may_not_touch() {
        let root = std::env::temp_dir().join(format!("objelith-iceberg-{}", uuid::Uuid::new_v4().simple()));
        oidc::init_key();
        let st = crate::sftp::harness::server(&root);
        let policy = r#"{"Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::lake/team/*"},{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::lake"},{"Effect":"Deny","Action":["s3:PutObject","s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":"arn:aws:s3:::lake/.iceberg/*"}]}"#;
        st.store.put_policy("team", policy).await.unwrap();
        st.store.put_user(crate::store::IamUser { id: "bob".into(), email: None, access_key: "bobkey".into(), secret_key: "bobsecret".into(), policies: vec!["team".into()], keys: Vec::new(), disabled: false, rate: None, limits: Default::default() }).await.unwrap();
        let origin = || Origin { request_id: String::new(), ip: None, principal: "root".into(), source: Source::Client };
        st.store.create_bucket("lake", false, "root", None, None).await.unwrap();
        for (key, v) in [("private/secret.json", json!({"password": "hunter2"})), (".iceberg/team/.ns", json!({"properties": {}}))] {
            s3::write_small(&st, "lake", key, v.to_string().into_bytes(), None, &origin()).await.unwrap();
        }
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, format!("Bearer {}", oidc::bearer(&auth::Credentials { access_key: "bobkey".into(), secret_key: "bobsecret".into() }, unix_ms() / 1000 + 60)).parse().unwrap());
        let call = async |method: Method, path: &str, query: &str, body: Value| {
            let body = http_body_util::BodyExt::boxed_unsync(http_body_util::BodyExt::map_err(http_body_util::Full::new(bytes::Bytes::from(body.to_string())), |never| match never {}));
            handle(&st, &method, &format!("/_iceberg/v1/lake/{path}"), query, &h, Payload::new(body, auth::Mode::Unsigned, &h).unwrap(), None, "r").await.status()
        };
        let schema = json!({"type": "struct", "fields": [{"id": 1, "name": "a", "required": true, "type": "long"}]});
        let create = |name: &str, location: Option<&str>| json!({"name": name, "schema": schema, "location": location});

        assert_eq!(call(Method::POST, "namespaces/team/register", "", json!({"name": "t", "metadata-location": "s3://lake/private/secret.json"})).await, StatusCode::FORBIDDEN);
        assert_eq!(call(Method::POST, "namespaces/team/tables", "", create("t", Some("s3://lake/private"))).await, StatusCode::FORBIDDEN);
        assert_eq!(call(Method::POST, "namespaces/team/tables", "", create("t", None)).await, StatusCode::OK);
        let moved = json!({"requirements": [], "updates": [{"action": "set-location", "location": "s3://lake/private"}]});
        assert_eq!(call(Method::POST, "namespaces/team/tables/t", "", moved).await, StatusCode::FORBIDDEN);

        let m = {
            let mut m = created();
            m["location"] = json!("s3://lake/private");
            m
        };
        for (key, v) in [("team/m.json", m), (".iceberg/team/bad.tbl", json!({"metadata-location": "s3://lake/team/m.json"}))] {
            s3::write_small(&st, "lake", key, v.to_string().into_bytes(), None, &origin()).await.unwrap();
        }
        assert_eq!(call(Method::DELETE, "namespaces/team/tables/bad", "purgeRequested=true", json!({})).await, StatusCode::FORBIDDEN);
        assert!(s3::read_small(&st, "lake", "private/secret.json", 1000).await.unwrap().is_some());

        s3::write_small(&st, "lake", ".iceberg/team/peek.tbl", json!({"metadata-location": "s3://lake/private/secret.json"}).to_string().into_bytes(), None, &origin()).await.unwrap();
        assert_eq!(call(Method::GET, "namespaces/team/tables/peek", "", json!({})).await, StatusCode::FORBIDDEN, "a pointer to a file the user may not read");
        assert_eq!(call(Method::POST, "namespaces/team/tables/peek", "", json!({"requirements": [], "updates": []})).await, StatusCode::FORBIDDEN);
        assert_eq!(call(Method::GET, "namespaces/team/tables/t", "", json!({})).await, StatusCode::OK);
        assert_eq!(call(Method::DELETE, "namespaces/team/tables/t", "purgeRequested=true", json!({})).await, StatusCode::NO_CONTENT);
        s3::write_small(&st, "lake", ".iceberg/team/gone.tbl", json!({"metadata-location": "s3://lake/team/gone.json"}).to_string().into_bytes(), None, &origin()).await.unwrap();
        assert_eq!(call(Method::DELETE, "namespaces/team/tables/gone", "", json!({})).await, StatusCode::NO_CONTENT, "a table whose metadata file is gone");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn tokens_are_renewed_by_exchange() {
        oidc::init_key();
        let creds = auth::Credentials { access_key: "alice".into(), secret_key: "alicesecret".into() };
        let users = Users::load(auth::Credentials { access_key: "alice".into(), secret_key: "alicesecret".into() }, None).unwrap();
        let now = unix_ms() / 1000;
        let exchange = |bearer: &str, basic: Option<&str>| {
            let mut h = HeaderMap::new();
            h.insert(header::AUTHORIZATION, basic.map_or(format!("Bearer {bearer}"), |b| format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(b))).parse().unwrap());
            token(&users, &format!("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange&scope=catalog&subject_token={bearer}"), &h).unwrap().status()
        };
        let (current, expired) = (oidc::bearer(&creds, now + 60), oidc::bearer(&creds, now - 60));
        assert_eq!(exchange(&current, None), StatusCode::OK);
        assert_eq!(exchange(&expired, None), StatusCode::UNAUTHORIZED);
        assert_eq!(exchange(&expired, Some("alice:alicesecret")), StatusCode::OK);
        assert_eq!(exchange(&current, Some("alice:wrong")), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn names_and_namespaces_stay_inside_the_catalog() {
        assert_eq!(namespace("a\u{1f}b").unwrap(), ["a", "b"]);
        for bad in ["", ".hidden", "a/b", "x\u{1f}", "tab\tname"] {
            assert!(namespace(bad).is_err(), "{bad:?}");
        }
        assert_eq!(table_key(&["a".into(), "b".into()], "t"), ".iceberg/a/b/t.tbl");
        assert_eq!(resource(&["a".into()], Some("t")), "a/t");
    }
}
