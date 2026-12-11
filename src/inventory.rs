//! Bucket inventory, as S3 delivers it: daily or weekly, a list of a bucket's current objects or
//! all its versions, written to a destination bucket of the same owner as gzipped CSV files, a
//! `manifest.json` naming them, its `manifest.checksum`, and a Hive `symlink.txt`. The leader
//! delivers each report when it falls due; the admin API can also deliver one at once.

use std::io::Write;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, StatusCode, header};
use md5::{Digest, Md5};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::s3::{S3Error, State, XML_DECL, XMLNS, iso8601, tag, unix_ms, xml_tags, xml_unescape};
use crate::store::{BucketChange, Data, ObjectMeta, Store, VersionEntry, VersionRef};

/// The optional fields S3 offers, in the order its reports put them.
pub const FIELDS: &[&str] = &[
    "Size", "LastModifiedDate", "StorageClass", "ETag", "IsMultipartUploaded", "ReplicationStatus", "EncryptionStatus", "ObjectLockRetainUntilDate", "ObjectLockMode",
    "ObjectLockLegalHoldStatus", "IntelligentTieringAccessTier", "BucketKeyStatus", "ChecksumAlgorithm", "ObjectAccessControlList", "ObjectOwner",
];

/// Rows per data file.
const ROWS: usize = 1_000_000;

const DAY_MS: i64 = 86_400_000;

/// How long a day lasts; OBJELITH_INVENTORY_DAY_SECS shortens it for testing.
static DAY: LazyLock<i64> = LazyLock::new(|| std::env::var("OBJELITH_INVENTORY_DAY_SECS").ok().and_then(|s| s.parse::<i64>().ok()).map_or(DAY_MS, |s| s * 1000));

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Config {
    pub id: String,
    pub enabled: bool,
    pub destination: String,
    /// The destination's AccountId, as given.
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
}

fn invalid(m: &str) -> S3Error {
    S3Error::invalid_argument(m)
}

/// Parses a PutBucketInventoryConfiguration body for the configuration `id`.
pub fn parse(xml: &str, id: &str) -> Result<Config, S3Error> {
    let one = |within: &str, name: &str| xml_tags(within, name).first().map(|v| xml_unescape(v.trim())).transpose();
    let need = |within: &str, name: &str| one(within, name)?.ok_or_else(S3Error::malformed_xml);
    if need(xml, "Id")? != id {
        return Err(invalid("The Id in the configuration must match the id parameter"));
    }
    let dest = xml_tags(xml, "S3BucketDestination").first().copied().ok_or_else(S3Error::malformed_xml)?;
    let arn = need(dest, "Bucket")?;
    let destination = arn.strip_prefix("arn:aws:s3:::").filter(|b| !b.is_empty() && !b.contains('/')).ok_or_else(|| invalid("The destination bucket must be an ARN: arn:aws:s3:::bucket"))?.to_owned();
    if need(dest, "Format")? != "CSV" {
        return Err(S3Error::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "Only the CSV format is supported"));
    }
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
    Ok(Config { id: id.to_owned(), enabled, destination, account: one(dest, "AccountId")?, prefix: one(dest, "Prefix")?.unwrap_or_default(), filter, all_versions, fields, weekly, last_run: None })
}

fn render_one(c: &Config, x: &mut String) {
    x.push_str("<Destination><S3BucketDestination>");
    if let Some(a) = &c.account {
        tag(x, "AccountId", a);
    }
    tag(x, "Bucket", &format!("arn:aws:s3:::{}", c.destination));
    tag(x, "Format", "CSV");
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

/// All of them, as ListBucketInventoryConfigurations answers; no paging, as there are few.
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

fn csv_row(out: &mut Vec<u8>, values: &[&str]) {
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.push(b'"');
        out.extend_from_slice(v.replace('"', "\"\"").as_bytes());
        out.push(b'"');
    }
    out.push(b'\n');
}

fn field(name: &str, meta: &ObjectMeta) -> String {
    let lock = meta.retention.as_ref();
    match name {
        "Size" => meta.size.to_string(),
        "LastModifiedDate" => iso8601(meta.mtime),
        "StorageClass" => match &meta.data {
            Data::Remote(t) => t.class.clone(),
            _ => "STANDARD".into(),
        },
        "ETag" => meta.etag.clone(),
        "IsMultipartUploaded" => meta.etag.contains('-').to_string(),
        "EncryptionStatus" => match meta.sse.as_ref().map(|s| &s.mode) {
            None => "NOT-SSE",
            Some(crate::sse::Mode::S3) => "SSE-S3",
            Some(crate::sse::Mode::Kms(_)) => "SSE-KMS",
            Some(crate::sse::Mode::Customer) => "SSE-C",
        }
        .into(),
        "ObjectLockRetainUntilDate" => lock.map(|r| iso8601(r.until)).unwrap_or_default(),
        "ObjectLockMode" => lock.map(|r| if r.mode == crate::store::LockMode::Governance { "GOVERNANCE" } else { "COMPLIANCE" }).unwrap_or_default().into(),
        "ObjectLockLegalHoldStatus" => if meta.legal_hold { "ON" } else { "OFF" }.into(),
        "BucketKeyStatus" => "DISABLED".into(),
        "ChecksumAlgorithm" => meta.checksum.as_ref().map(|c| c.algo.name().to_ascii_uppercase()).unwrap_or_default(),
        // Not tracked per object: replication status, tiering tier, ACLs and owners.
        _ => String::new(),
    }
}

/// A gzipped CSV file of up to [`ROWS`] rows from `marker` on, and the marker to go on from.
/// Blocking.
#[allow(clippy::type_complexity)]
fn chunk(store: &Store, bucket: &str, c: &Config, marker: (String, Option<VersionRef>)) -> Result<(Vec<u8>, usize, Option<(String, Option<VersionRef>)>), S3Error> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let (mut key_marker, mut version_marker) = marker;
    let (mut rows, mut line) = (0, Vec::new());
    loop {
        let page = store.list_versions(bucket, &c.filter, None, &key_marker, version_marker, 1000)?;
        for e in &page.entries {
            let VersionEntry::Version { key, meta, latest } = e else { continue };
            if !c.all_versions && (!latest || meta.delete_marker) {
                continue;
            }
            let key = utf8_percent_encode(key, KEY).to_string().replace(' ', "+");
            let mut values = vec![bucket.to_owned(), key];
            if c.all_versions {
                values.extend([meta.version_id(), latest.to_string(), meta.delete_marker.to_string()]);
            }
            values.extend(c.fields.iter().map(|f| if meta.delete_marker && f != "LastModifiedDate" { String::new() } else { field(f, meta) }));
            line.clear();
            csv_row(&mut line, &values.iter().map(String::as_str).collect::<Vec<_>>());
            gz.write_all(&line).map_err(|e| S3Error::internal(e.to_string()))?;
            rows += 1;
        }
        let next = match page.entries.last() {
            Some(VersionEntry::Version { key, meta, .. }) if page.truncated => Some((key.clone(), VersionRef::parse(&meta.version_id()))),
            _ => None,
        };
        match next {
            Some(n) if rows < ROWS => (key_marker, version_marker) = n,
            next => return Ok((gz.finish().map_err(|e| S3Error::internal(e.to_string()))?, rows, next)),
        }
    }
}

/// The column names, as the manifest lists them.
fn schema(c: &Config) -> String {
    let mut cols = vec!["Bucket", "Key"];
    if c.all_versions {
        cols.extend(["VersionId", "IsLatest", "IsDeleteMarker"]);
    }
    cols.extend(c.fields.iter().map(String::as_str));
    cols.join(", ")
}

async fn put(st: &State, bucket: &str, key: String, body: Vec<u8>, content_type: &'static str) -> Result<(), S3Error> {
    let h = HeaderMap::from_iter([(header::CONTENT_TYPE, header::HeaderValue::from_static(content_type))]);
    let body = Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed_unsync();
    let origin = crate::notify::Origin { request_id: String::new(), ip: None, principal: "service:inventory".into(), replica: false };
    crate::s3::put_object(st, bucket.to_owned(), key, &h, crate::auth::Payload::new(body, crate::auth::Mode::Unsigned, &h)?, "s3:ObjectCreated:Put", &origin).await.map(drop)
}

/// Delivers a report of `bucket` for `c` now, and records when; returns the manifest's key.
pub async fn deliver(st: &State, bucket: &str, c: &Config) -> Result<String, S3Error> {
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
        let key = format!("{base}/data/{}.csv.gz", uuid::Uuid::new_v4());
        let md5 = hex::encode(Md5::digest(&gz));
        let size = gz.len();
        put(st, &c.destination, key.clone(), gz, "application/gzip").await?;
        files.push(json!({"key": key, "size": size, "MD5checksum": md5}));
    }
    let t = iso8601(now);
    let stamp = format!("{}-{}Z", &t[..13], &t[14..16]);
    let manifest = json!({
        "sourceBucket": bucket,
        "destinationBucket": format!("arn:aws:s3:::{}", c.destination),
        "version": "2016-11-30",
        "creationTimestamp": now.to_string(),
        "fileFormat": "CSV",
        "fileSchema": schema(c),
        "files": files,
    });
    let manifest = serde_json::to_vec_pretty(&manifest).expect("JSON values serialize");
    let symlinks: String = files.iter().map(|f| format!("s3://{}/{}\n", c.destination, f["key"].as_str().unwrap_or_default())).collect();
    put(st, &c.destination, format!("{base}/hive/dt={}-{}-{}/symlink.txt", &t[..10], &t[11..13], &t[14..16]), symlinks.into_bytes(), "text/plain").await?;
    let checksum = hex::encode(Md5::digest(&manifest));
    let manifest_key = format!("{base}/{stamp}/manifest.json");
    put(st, &c.destination, manifest_key.clone(), manifest, "application/json").await?;
    put(st, &c.destination, format!("{base}/{stamp}/manifest.checksum"), checksum.into_bytes(), "text/plain").await?;
    st.store.update_bucket(bucket, BucketChange::InventoryRan { id: c.id.clone(), at: now }).await?;
    info!("inventory {} of {bucket}: {total} rows in {} files, manifest {}/{manifest_key}", c.id, files.len(), c.destination);
    Ok(manifest_key)
}

/// Delivers every report as it falls due, while this node leads.
pub async fn run(st: Arc<State>) {
    let every = Duration::from_millis((*DAY / 24).clamp(1000, 60_000) as u64);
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
                if let Err(e) = deliver(&st, &bucket, c).await {
                    warn!("inventory {} of {bucket}: {}", c.id, e.message);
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
        assert_eq!(parse(&xml.replace("CSV", "ORC"), "daily").unwrap_err().code, "NotImplemented");
        assert_eq!(parse(&xml.replace("<Field>Size</Field>", "<Field>Colour</Field>"), "daily").unwrap_err().code, "InvalidArgument");
        assert_eq!(parse(&xml.replace("arn:aws:s3:::reports", "reports"), "daily").unwrap_err().code, "InvalidArgument");
    }

    #[test]
    fn rows_quote_values_and_encode_keys() {
        let mut out = Vec::new();
        let key = utf8_percent_encode("a b/c\"d+é", KEY).to_string().replace(' ', "+");
        csv_row(&mut out, &["b", &key, "x\"y"]);
        assert_eq!(String::from_utf8(out).unwrap(), "\"b\",\"a+b%2Fc%22d%2B%C3%A9\",\"x\"\"y\"\n");
    }
}
