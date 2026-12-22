//! Bucket inventory, as S3 delivers it: daily or weekly, a list of a bucket's current objects or
//! all its versions, written to a destination bucket of the same owner as gzipped CSV, Parquet or
//! ORC files, a `manifest.json` naming them, its `manifest.checksum`, and a Hive `symlink.txt`. The leader
//! delivers each report when it falls due; the admin API can also deliver one at once.

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, StatusCode, header};
use crate::md5::Md5;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::parquet::{Kind, Value};
use crate::s3::{S3Error, State, XML_DECL, XMLNS, iso8601, tag, unix_ms, xml_tags, xml_unescape};
use crate::store::{BucketChange, Data, ObjectMeta, Store, VersionEntry, VersionRef};

/// The optional fields S3 offers, in the order its reports put them.
pub const FIELDS: &[&str] = &[
    "Size", "LastModifiedDate", "StorageClass", "ETag", "IsMultipartUploaded", "ReplicationStatus", "EncryptionStatus", "ObjectLockRetainUntilDate", "ObjectLockMode",
    "ObjectLockLegalHoldStatus", "IntelligentTieringAccessTier", "BucketKeyStatus", "ChecksumAlgorithm", "ObjectAccessControlList", "ObjectOwner",
];

const ROWS_PER_FILE: usize = 1_000_000;

const DAY_MS: i64 = 86_400_000;

static DAY: LazyLock<i64> = LazyLock::new(|| std::env::var("OBJELITH_INVENTORY_DAY_SECS").ok().and_then(|s| s.parse::<i64>().ok()).map_or(DAY_MS, |s| s * 1000));

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Config {
    pub id: String,
    pub enabled: bool,
    pub destination: String,
    pub account: Option<String>,
    /// Where in the destination reports go.
    pub prefix: String,
    /// Which keys of the source it lists.
    pub filter: String,
    pub all_versions: bool,
    /// Optional fields, in [`FIELDS`] order.
    pub fields: Vec<String>,
    pub weekly: bool,
    /// When the last report was delivered, in Unix milliseconds.
    #[serde(default)]
    pub last_run: Option<i64>,
    /// Parquet files rather than gzipped CSV.
    #[serde(default)]
    pub parquet: bool,
    /// ORC files rather than gzipped CSV.
    #[serde(default)]
    pub orc: bool,
}

impl Config {
    fn format(&self) -> &'static str {
        match (self.parquet, self.orc) {
            (true, _) => "Parquet",
            (_, true) => "ORC",
            _ => "CSV",
        }
    }

    /// Whether reports are typed tables, built in memory, rather than lines of CSV.
    fn typed(&self) -> bool {
        self.parquet || self.orc
    }
}

fn invalid(m: &str) -> S3Error {
    S3Error::invalid_argument(m)
}

pub fn parse(xml: &str, id: &str) -> Result<Config, S3Error> {
    let one = |within: &str, name: &str| xml_tags(within, name).first().map(|v| xml_unescape(v.trim())).transpose();
    let need = |within: &str, name: &str| one(within, name)?.ok_or_else(S3Error::malformed_xml);
    if need(xml, "Id")? != id {
        return Err(invalid("The Id in the configuration must match the id parameter"));
    }
    let dest = xml_tags(xml, "S3BucketDestination").first().copied().ok_or_else(S3Error::malformed_xml)?;
    let arn = need(dest, "Bucket")?;
    let destination = arn.strip_prefix("arn:aws:s3:::").filter(|b| !b.is_empty() && !b.contains('/')).ok_or_else(|| invalid("The destination bucket must be an ARN: arn:aws:s3:::bucket"))?.to_owned();
    let (parquet, orc) = match need(dest, "Format")?.as_str() {
        "CSV" => (false, false),
        "Parquet" => (true, false),
        "ORC" => (false, true),
        _ => return Err(invalid("The format must be CSV, ORC or Parquet")),
    };
    if xml_tags(dest, "Encryption").first().is_some_and(|e| !e.trim().is_empty()) {
        return Err(S3Error::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "Encrypting inventory reports is not supported; the destination bucket's default encryption applies"));
    }
    let enabled = match need(xml, "IsEnabled")?.as_str() {
        "true" => true,
        "false" => false,
        _ => return Err(S3Error::malformed_xml()),
    };
    let all_versions = match need(xml, "IncludedObjectVersions")?.as_str() {
        "All" => true,
        "Current" => false,
        _ => return Err(invalid("IncludedObjectVersions must be All or Current")),
    };
    let schedule = xml_tags(xml, "Schedule").first().copied().ok_or_else(S3Error::malformed_xml)?;
    let weekly = match need(schedule, "Frequency")?.as_str() {
        "Weekly" => true,
        "Daily" => false,
        _ => return Err(invalid("Frequency must be Daily or Weekly")),
    };
    let mut fields = Vec::new();
    for f in xml_tags(xml, "OptionalFields").first().map(|o| xml_tags(o, "Field")).unwrap_or_default() {
        let f = f.trim();
        if !FIELDS.contains(&f) {
            return Err(invalid(&format!("Unknown optional field {f}")));
        }
        fields.push(f.to_owned());
    }
    fields.sort_by_key(|f| FIELDS.iter().position(|k| k == f));
    fields.dedup();
    let filter = xml_tags(xml, "Filter").first().map(|f| one(f, "Prefix")).transpose()?.flatten().unwrap_or_default();
    Ok(Config { id: id.to_owned(), enabled, destination, account: one(dest, "AccountId")?, prefix: one(dest, "Prefix")?.unwrap_or_default(), filter, all_versions, fields, weekly, last_run: None, parquet, orc })
}

fn render_one(c: &Config, x: &mut String) {
    x.push_str("<Destination><S3BucketDestination>");
    if let Some(a) = &c.account {
        tag(x, "AccountId", a);
    }
    tag(x, "Bucket", &format!("arn:aws:s3:::{}", c.destination));
    tag(x, "Format", c.format());
    if !c.prefix.is_empty() {
        tag(x, "Prefix", &c.prefix);
    }
    x.push_str("</S3BucketDestination></Destination>");
    tag(x, "IsEnabled", if c.enabled { "true" } else { "false" });
    if !c.filter.is_empty() {
        x.push_str("<Filter>");
        tag(x, "Prefix", &c.filter);
        x.push_str("</Filter>");
    }
    tag(x, "Id", &c.id);
    tag(x, "IncludedObjectVersions", if c.all_versions { "All" } else { "Current" });
    if !c.fields.is_empty() {
        x.push_str("<OptionalFields>");
        for f in &c.fields {
            tag(x, "Field", f);
        }
        x.push_str("</OptionalFields>");
    }
    x.push_str("<Schedule>");
    tag(x, "Frequency", if c.weekly { "Weekly" } else { "Daily" });
    x.push_str("</Schedule>");
}

pub fn render(c: &Config) -> String {
    let mut x = format!("{XML_DECL}<InventoryConfiguration{XMLNS}>");
    render_one(c, &mut x);
    x + "</InventoryConfiguration>"
}

pub fn render_list(configs: &[Config]) -> String {
    let mut x = format!("{XML_DECL}<ListInventoryConfigurationsResult{XMLNS}>");
    for c in configs {
        x.push_str("<InventoryConfiguration>");
        render_one(c, &mut x);
        x.push_str("</InventoryConfiguration>");
    }
    x + "<IsTruncated>false</IsTruncated></ListInventoryConfigurationsResult>"
}

/// The form encoding S3 gives keys in reports: what `unquote_plus` reads back.
const KEY: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'*').remove(b' ');

fn csv_row(out: &mut Vec<u8>, values: &[Value]) {
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        let text = match v {
            Value::Text(s) => s.replace('"', "\"\""),
            Value::Bool(b) => b.to_string(),
            Value::Int(n) => n.to_string(),
            Value::Millis(ms) => iso8601(*ms),
            Value::Null => String::new(),
        };
        out.push(b'"');
        out.extend_from_slice(text.as_bytes());
        out.push(b'"');
    }
    out.push(b'\n');
}

fn kind(name: &str) -> Kind {
    match name {
        "Size" => Kind::Int,
        "LastModifiedDate" | "ObjectLockRetainUntilDate" => Kind::Millis,
        "IsLatest" | "IsDeleteMarker" | "IsMultipartUploaded" => Kind::Bool,
        _ => Kind::Text,
    }
}

fn field(name: &str, meta: &ObjectMeta) -> Value {
    let text = |s: &str| Value::Text(s.to_owned());
    let lock = meta.retention.as_ref();
    match name {
        "Size" => Value::Int(meta.size as i64),
        "LastModifiedDate" => Value::Millis(meta.mtime),
        "StorageClass" => match &meta.data {
            Data::Remote(t) => text(&t.class),
            _ => text("STANDARD"),
        },
        "ETag" => text(&meta.etag),
        "IsMultipartUploaded" => Value::Bool(meta.etag.contains('-')),
        "EncryptionStatus" => text(match meta.sse.as_ref().map(|s| &s.mode) {
            None => "NOT-SSE",
            Some(crate::sse::Mode::S3) => "SSE-S3",
            Some(crate::sse::Mode::Kms(_)) => "SSE-KMS",
            Some(crate::sse::Mode::Customer) => "SSE-C",
        }),
        "ObjectLockRetainUntilDate" => lock.map_or(Value::Null, |r| Value::Millis(r.until)),
        "ObjectLockMode" => lock.map_or(Value::Null, |r| text(if r.mode == crate::store::LockMode::Governance { "GOVERNANCE" } else { "COMPLIANCE" })),
        "ObjectLockLegalHoldStatus" => text(if meta.legal_hold { "ON" } else { "OFF" }),
        "BucketKeyStatus" => text("DISABLED"),
        "ChecksumAlgorithm" => meta.checksum.as_ref().map_or(Value::Null, |c| Value::Text(c.algo.name().to_ascii_uppercase())),
        _ => Value::Null,
    }
}

#[allow(clippy::type_complexity)]
fn chunk(store: &Store, bucket: &str, c: &Config, marker: (String, Option<VersionRef>)) -> Result<(Vec<u8>, usize, Option<(String, Option<VersionRef>)>), S3Error> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let limit = if c.typed() { crate::parquet::MAX_ROWS_IN_MEMORY } else { ROWS_PER_FILE };
    let (mut key_marker, mut version_marker) = marker;
    let (mut rows, mut line, mut table) = (0, Vec::new(), Vec::new());
    loop {
        let page = store.list_versions(bucket, &c.filter, None, &key_marker, version_marker, 1000)?;
        for e in &page.entries {
            let VersionEntry::Version { key, meta, latest } = e else { continue };
            if !c.all_versions && (!latest || meta.delete_marker) {
                continue;
            }
            // CSV reports encode keys as S3's do; Parquet and ORC ones keep them as they are.
            let key = if c.typed() { key.clone() } else { utf8_percent_encode(key, KEY).to_string().replace(' ', "+") };
            let mut values = vec![Value::Text(bucket.to_owned()), Value::Text(key)];
            if c.all_versions {
                values.extend([Value::Text(meta.version_id()), Value::Bool(*latest), Value::Bool(meta.delete_marker)]);
            }
            values.extend(c.fields.iter().map(|f| if meta.delete_marker && f != "LastModifiedDate" { Value::Null } else { field(f, meta) }));
            if c.typed() {
                table.push(values);
            } else {
                line.clear();
                csv_row(&mut line, &values);
                gz.write_all(&line).map_err(|e| S3Error::internal(e.to_string()))?;
            }
            rows += 1;
        }
        let next = match page.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) if page.truncated => Some((key.clone(), VersionRef::parse(&meta.version_id()))),
            _ => None,
        };
        match next {
            Some(n) if rows < limit => (key_marker, version_marker) = n,
            next if c.parquet => return Ok((crate::parquet::write(&columns(c), &table), rows, next)),
            next if c.orc => return Ok((crate::orc::write(&columns(c), &table), rows, next)),
            next => return Ok((gz.finish().map_err(|e| S3Error::internal(e.to_string()))?, rows, next)),
        }
    }
}

fn names(c: &Config) -> Vec<&str> {
    let mut cols = vec!["Bucket", "Key"];
    if c.all_versions {
        cols.extend(["VersionId", "IsLatest", "IsDeleteMarker"]);
    }
    cols.extend(c.fields.iter().map(String::as_str));
    cols
}

/// Column names, as S3's Parquet and ORC reports have them: `LastModifiedDate` is
/// `last_modified_date`.
fn columns(c: &Config) -> Vec<(String, Kind)> {
    let snake = |name: &str| name.chars().enumerate().fold(String::new(), |mut s, (i, ch)| {
        if ch.is_ascii_uppercase() && i > 0 {
            s.push('_');
        }
        s.push(ch.to_ascii_lowercase());
        s
    });
    names(c).into_iter().map(|n| (snake(n), kind(n))).collect()
}

fn schema(c: &Config) -> String {
    if c.orc {
        let fields: Vec<String> = columns(c)
            .iter()
            .map(|(name, kind)| {
                let t = match kind {
                    Kind::Text => "string",
                    Kind::Bool => "boolean",
                    Kind::Int => "bigint",
                    Kind::Millis => "timestamp",
                };
                format!("{name}:{t}")
            })
            .collect();
        return format!("struct<{}>", fields.join(","));
    }
    if !c.parquet {
        return names(c).join(", ");
    }
    let fields: Vec<String> = columns(c)
        .iter()
        .map(|(name, kind)| match kind {
            Kind::Text => format!("optional binary {name} (UTF8);"),
            Kind::Bool => format!("optional boolean {name};"),
            Kind::Int => format!("optional int64 {name};"),
            Kind::Millis => format!("optional int64 {name} (TIMESTAMP_MILLIS);"),
        })
        .collect();
    format!("message s3.inventory {{ {} }}", fields.join(" "))
}

fn origin() -> crate::notify::Origin {
    crate::notify::Origin { request_id: String::new(), ip: None, principal: "service:inventory".into(), source: crate::notify::Source::Client }
}

async fn put(st: &State, bucket: &str, key: String, body: Vec<u8>, content_type: &'static str, written: &mut Vec<String>) -> Result<(), S3Error> {
    let h = HeaderMap::from_iter([(header::CONTENT_TYPE, header::HeaderValue::from_static(content_type))]);
    let body = Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed_unsync();
    crate::s3::put_object(st, bucket.to_owned(), key.clone(), &h, crate::auth::Payload::new(body, crate::auth::Mode::Unsigned, &h)?, "s3:ObjectCreated:Put", &origin()).await?;
    written.push(key);
    Ok(())
}

/// Delivers a report of `bucket` for `c` now, and records when; returns the manifest's key.
pub async fn deliver(st: &State, bucket: &str, c: &Config) -> Result<String, S3Error> {
    let mut written = Vec::new();
    let result = write(st, bucket, c, &mut written).await;
    if result.is_err() {
        for key in written {
            if let Err(e) = crate::s3::delete_small(st, &c.destination, &key, None, &origin()).await
                && e.code != "NoSuchKey"
            {
                warn!("inventory {} of {bucket}: cannot remove {key} of the report that failed: {e}", c.id);
            }
        }
    }
    result
}

async fn write(st: &State, bucket: &str, c: &Config, written: &mut Vec<String>) -> Result<String, S3Error> {
    let source = st.store.bucket(bucket)?;
    let dest = st.store.bucket(&c.destination).map_err(|e| if e.code == "NoSuchBucket" { invalid("The inventory's destination bucket does not exist") } else { e })?;
    let users = st.users();
    if users.account(&dest.owner) != users.account(&source.owner) {
        return Err(S3Error::access_denied());
    }
    let now = unix_ms();
    let base = format!("{}{}{bucket}/{}", c.prefix, if c.prefix.is_empty() || c.prefix.ends_with('/') { "" } else { "/" }, c.id);
    let (mut files, mut marker, mut total) = (Vec::new(), Some((String::new(), None)), 0);
    while let Some(m) = marker {
        let (store, b, conf) = (st.store.clone(), bucket.to_owned(), c.clone());
        let (gz, rows, next) = tokio::task::spawn_blocking(move || chunk(&store, &b, &conf, m)).await.map_err(|e| S3Error::internal(e.to_string()))??;
        marker = next;
        total += rows;
        if rows == 0 && !files.is_empty() {
            break;
        }
        let (extension, content_type) = match c.format() {
            "Parquet" => ("parquet", "application/vnd.apache.parquet"),
            "ORC" => ("orc", "application/octet-stream"),
            _ => ("csv.gz", "application/gzip"),
        };
        let key = format!("{base}/data/{}.{extension}", uuid::Uuid::new_v4());
        let md5 = crate::hex::encode(Md5::digest(&gz));
        let size = gz.len();
        put(st, &c.destination, key.clone(), gz, content_type, written).await?;
        files.push(json!({"key": key, "size": size, "MD5checksum": md5}));
    }
    let t = iso8601(now);
    let stamp = format!("{}-{}Z", &t[..13], &t[14..16]);
    let manifest = json!({
        "sourceBucket": bucket,
        "destinationBucket": format!("arn:aws:s3:::{}", c.destination),
        "version": "2016-11-30",
        "creationTimestamp": now.to_string(),
        "fileFormat": c.format(),
        "fileSchema": schema(c),
        "files": files,
    });
    let manifest = serde_json::to_vec_pretty(&manifest).expect("JSON values serialize");
    let symlinks: String = files.iter().map(|f| format!("s3://{}/{}\n", c.destination, f["key"].as_str().unwrap_or_default())).collect();
    put(st, &c.destination, format!("{base}/hive/dt={}-{}-{}/symlink.txt", &t[..10], &t[11..13], &t[14..16]), symlinks.into_bytes(), "text/plain", written).await?;
    let checksum = crate::hex::encode(Md5::digest(&manifest));
    let manifest_key = format!("{base}/{stamp}/manifest.json");
    put(st, &c.destination, manifest_key.clone(), manifest, "application/json", written).await?;
    put(st, &c.destination, format!("{base}/{stamp}/manifest.checksum"), checksum.into_bytes(), "text/plain", written).await?;
    st.store.update_bucket(bucket, BucketChange::InventoryRan { id: c.id.clone(), at: now }).await?;
    info!("inventory {} of {bucket}: {total} rows in {} files, manifest {}/{manifest_key}", c.id, files.len(), c.destination);
    Ok(manifest_key)
}

/// Delivers every report as it falls due, while this node leads.
pub async fn run(st: Arc<State>) {
    let mut failed: HashMap<(String, String), i64> = HashMap::new();
    let hour = *DAY / 24;
    let retry_after = hour;
    let every = Duration::from_millis(hour.clamp(1000, 60_000) as u64);
    loop {
        tokio::time::sleep(every).await;
        if !st.store.leads() {
            continue;
        }
        let Ok(buckets) = st.store.list_buckets() else { continue };
        for (bucket, ..) in buckets {
            let Ok(meta) = st.store.bucket(&bucket) else { continue };
            let now = unix_ms();
            for c in meta.inventory.iter().filter(|c| c.enabled && c.last_run.is_none_or(|t| now - t >= *DAY * if c.weekly { 7 } else { 1 })) {
                let id = (bucket.clone(), c.id.clone());
                if failed.get(&id).is_some_and(|t| now - t < retry_after) {
                    continue;
                }
                match deliver(&st, &bucket, c).await {
                    Ok(_) => drop(failed.remove(&id)),
                    Err(e) => {
                        warn!("inventory {} of {bucket}: {e}", c.id);
                        failed.insert(id, now);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configurations_parse_and_render_as_s3_has_them() {
        let xml = "<InventoryConfiguration><Destination><S3BucketDestination><AccountId>123</AccountId><Bucket>arn:aws:s3:::reports</Bucket><Format>CSV</Format><Prefix>inv</Prefix></S3BucketDestination></Destination>\
                   <IsEnabled>true</IsEnabled><Filter><Prefix>photos/</Prefix></Filter><Id>daily</Id><IncludedObjectVersions>All</IncludedObjectVersions>\
                   <OptionalFields><Field>ETag</Field><Field>Size</Field></OptionalFields><Schedule><Frequency>Weekly</Frequency></Schedule></InventoryConfiguration>";
        let c = parse(xml, "daily").unwrap();
        assert_eq!((c.destination.as_str(), c.prefix.as_str(), c.filter.as_str(), c.all_versions, c.weekly), ("reports", "inv", "photos/", true, true));
        assert_eq!(c.fields, ["Size", "ETag"], "in S3's order");
        assert_eq!(parse(&render(&c), "daily").unwrap(), c);
        assert_eq!(schema(&c), "Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, ETag");
        assert_eq!(parse(xml, "other").unwrap_err().code, "InvalidArgument");
        let orc = parse(&xml.replace("CSV", "ORC"), "daily").unwrap();
        assert_eq!(parse(&render(&orc), "daily").unwrap(), orc);
        assert_eq!(schema(&orc), "struct<bucket:string,key:string,version_id:string,is_latest:boolean,is_delete_marker:boolean,size:bigint,e_tag:string>");
        assert_eq!(parse(&xml.replace("CSV", "JSON"), "daily").unwrap_err().code, "InvalidArgument");
        assert_eq!(parse(&xml.replace("<Field>Size</Field>", "<Field>Colour</Field>"), "daily").unwrap_err().code, "InvalidArgument");
        assert_eq!(parse(&xml.replace("arn:aws:s3:::reports", "reports"), "daily").unwrap_err().code, "InvalidArgument");
    }

    #[test]
    fn rows_quote_values_and_encode_keys() {
        let mut out = Vec::new();
        let key = utf8_percent_encode("a b/c\"d+é", KEY).to_string().replace(' ', "+");
        let text = |s: &str| Value::Text(s.to_owned());
        csv_row(&mut out, &[text("b"), text(&key), text("x\"y"), Value::Bool(true), Value::Int(4), Value::Millis(0), Value::Null]);
        assert_eq!(String::from_utf8(out).unwrap(), "\"b\",\"a+b%2Fc%22d%2B%C3%A9\",\"x\"\"y\",\"true\",\"4\",\"1970-01-01T00:00:00.000Z\",\"\"\n");
    }
}
