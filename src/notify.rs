//! Bucket event notifications. A bucket's notification configuration sends records of its object
//! writes, deletes and reads to targets: webhooks, Kafka topics and NATS subjects. Records of
//! writes and deletes are queued in the metadata, committed before the write is acknowledged, and
//! sent to each target in order until it takes them: delivery is at least once, and survives
//! restarts and target outages. A record the target refuses for good is set aside instead (see
//! [`Failure`]). Records of reads (`s3:ObjectAccessed:*`) are gathered for up to 100 ms and queued
//! together, so a read never waits on a commit; a crash loses the reads gathered but not queued.
//!
//! Targets are configured at startup, each under an id of its own:
//! - `OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_<ID>=http://host/path`, with an optional
//!   `OBJELITH_NOTIFY_WEBHOOK_AUTH_TOKEN_<ID>` sent as a bearer token; ARN
//!   `arn:objelith:sqs::<ID>:webhook`.
//! - `OBJELITH_NOTIFY_KAFKA_BROKERS_<ID>=host:port[,host:port...]` and
//!   `OBJELITH_NOTIFY_KAFKA_TOPIC_<ID>`; records go to partition 0, which keeps them in order;
//!   ARN `arn:objelith:sqs::<ID>:kafka`. `..._TLS_<ID>=on` connects over TLS;
//!   `..._SASL_USERNAME_<ID>` and `..._SASL_PASSWORD_<ID>` log in with SASL, by
//!   `..._SASL_MECHANISM_<ID>`: `PLAIN` (the default), `SCRAM-SHA-256` or `SCRAM-SHA-512`.
//! - `OBJELITH_NOTIFY_NATS_ADDRESS_<ID>=host:port` and `OBJELITH_NOTIFY_NATS_SUBJECT_<ID>`, with
//!   an optional `OBJELITH_NOTIFY_NATS_TOKEN_<ID>`, or `..._USERNAME_<ID>` and `..._PASSWORD_<ID>`;
//!   ARN `arn:objelith:sqs::<ID>:nats`. TLS is used when the server requires it, or
//!   `..._TLS_<ID>=on`. `..._JETSTREAM_<ID>=on` publishes to JetStream: a record counts as sent
//!   once a stream has stored it, and a record sent twice is stored once.
//! - MQTT topics, Redis keys, PostgreSQL tables and AMQP exchanges: see [`crate::targets`].
//!
//! TLS trusts the system's CA certificates plus `OBJELITH_TLS_CA`.
//!
//! A bucket's configuration names a target by its ARN.

use std::{collections::BTreeMap, future::Future, net::IpAddr, sync::Arc, time::Duration};

use rskafka::{
    BackoffConfig,
    client::{
        ClientBuilder, Credentials, SaslConfig,
        partition::{Compression, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Uri, header};
use hyper_util::rt::TokioIo;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    s3::{S3Error, XMLNS, iso8601, tag, xml_tags, xml_unescape},
    store::Store,
    tls,
};

const EVENTS: [&str; 8] = [
    "s3:ObjectCreated:Put",
    "s3:ObjectCreated:Post",
    "s3:ObjectCreated:Copy",
    "s3:ObjectCreated:CompleteMultipartUpload",
    "s3:ObjectRemoved:Delete",
    "s3:ObjectRemoved:DeleteMarkerCreated",
    "s3:ObjectAccessed:Get",
    "s3:ObjectAccessed:Head",
];
const FAMILIES: [&str; 3] = ["s3:ObjectCreated:*", "s3:ObjectRemoved:*", "s3:ObjectAccessed:*"];

/// One QueueConfiguration: where to send which events for which keys.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rule {
    pub id: String,
    pub arn: String,
    /// `s3:ObjectCreated:Put`, ..., or a whole family: `s3:ObjectCreated:*`.
    pub events: Vec<String>,
    pub prefix: String,
    pub suffix: String,
}

impl Rule {
    fn matches(&self, event: &str, key: &str) -> bool {
        key.starts_with(&self.prefix)
            && key.ends_with(&self.suffix)
            && self.events.iter().any(|e| e == event || e.strip_suffix('*').is_some_and(|family| event.starts_with(family)))
    }
}

pub fn parse(xml: &str, targets: &Targets, new_id: impl Fn() -> String) -> Result<Vec<Rule>, S3Error> {
    if !xml_tags(xml, "TopicConfiguration").is_empty() || !xml_tags(xml, "CloudFunctionConfiguration").is_empty() {
        return Err(S3Error::invalid_argument("Only QueueConfiguration is supported"));
    }
    let mut rules = Vec::new();
    for q in xml_tags(xml, "QueueConfiguration") {
        let all = |name| xml_tags(q, name).into_iter().map(|v| xml_unescape(v).map(|v| v.trim().to_owned())).collect::<Result<Vec<_>, _>>();
        let arn = all("Queue")?.pop().ok_or_else(S3Error::malformed_xml)?;
        if !targets.0.contains_key(&arn) {
            return Err(S3Error::invalid_argument(&format!("A target with ARN {arn} is not configured")));
        }
        let events = all("Event")?;
        if events.is_empty() {
            return Err(S3Error::malformed_xml());
        }
        for e in &events {
            if !EVENTS.contains(&e.as_str()) && !FAMILIES.contains(&e.as_str()) {
                return Err(S3Error::invalid_argument(&format!("The event {e} is not supported")));
            }
        }
        let (mut prefix, mut suffix) = (String::new(), String::new());
        for f in xml_tags(q, "FilterRule") {
            let field = |name| xml_tags(f, name).first().map(|v| xml_unescape(v.trim())).transpose();
            let value = field("Value")?.unwrap_or_default();
            match field("Name")?.map(|n| n.to_ascii_lowercase()).as_deref() {
                Some("prefix") => prefix = value,
                Some("suffix") => suffix = value,
                _ => return Err(S3Error::invalid_argument("Filter rule names must be prefix or suffix")),
            }
        }
        let id = all("Id")?.pop().unwrap_or_else(&new_id);
        rules.push(Rule { id, arn, events, prefix, suffix });
    }
    Ok(rules)
}

pub fn render(rules: &[Rule]) -> String {
    let mut x = format!("<NotificationConfiguration{XMLNS}>");
    for r in rules {
        x += "<QueueConfiguration>";
        tag(&mut x, "Id", &r.id);
        tag(&mut x, "Queue", &r.arn);
        for e in &r.events {
            tag(&mut x, "Event", e);
        }
        if !r.prefix.is_empty() || !r.suffix.is_empty() {
            x += "<Filter><S3Key>";
            for (name, value) in [("prefix", &r.prefix), ("suffix", &r.suffix)].into_iter().filter(|(_, v)| !v.is_empty()) {
                x += "<FilterRule>";
                tag(&mut x, "Name", name);
                tag(&mut x, "Value", value);
                x += "</FilterRule>";
            }
            x += "</S3Key></Filter>";
        }
        x += "</QueueConfiguration>";
    }
    x + "</NotificationConfiguration>"
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Origin {
    pub request_id: String,
    pub ip: Option<IpAddr>,
    /// A user id; empty for anonymous requests.
    pub principal: String,
    #[serde(skip)]
    pub replica: bool,
}

pub struct Event<'a> {
    /// One of [`EVENTS`].
    pub name: &'a str,
    pub key: &'a str,
    /// Size and ETag of a created object.
    pub created: Option<(u64, &'a str)>,
    pub version_id: Option<&'a str>,
    /// Orders the events of a key.
    pub seq: u64,
}

/// Like S3, keys in records are URL-encoded, with `+` for spaces.
const KEY: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~').remove(b'/').remove(b' ');

static WATCH: std::sync::LazyLock<tokio::sync::broadcast::Sender<Arc<serde_json::Value>>> = std::sync::LazyLock::new(|| tokio::sync::broadcast::channel(1024).0);

/// Whether anyone follows `GET /_admin/v1/watch`: events are built for it only then.
pub fn watching() -> bool {
    WATCH.receiver_count() > 0
}

/// Tells those watching about `event` in `bucket`. `origin` and `at` come with the request that
/// made it, known only where the bucket queues events.
pub fn watched(bucket: &str, event: &Event, origin: Option<(&Origin, i64)>) {
    let mut v = json!({
        "time": crate::s3::iso8601(origin.map_or_else(crate::s3::unix_ms, |(_, at)| at)),
        "bucket": bucket,
        "key": event.key,
        "event": event.name,
        "versionId": event.version_id,
    });
    if let Some((size, etag)) = event.created {
        v["size"] = size.into();
        v["etag"] = etag.into();
    }
    if let Some((o, _)) = origin {
        v["user"] = o.principal.as_str().into();
        v["sourceIP"] = o.ip.map(|ip| ip.to_string()).into();
    }
    // An error only says the last watcher just left.
    drop(WATCH.send(Arc::new(v)));
}

/// Versions created and removed, in `bucket` or in every bucket, as JSON lines, from now until
/// the client goes away. Every node sees the whole cluster's, as each applies every change.
pub fn watch(bucket: Option<String>) -> crate::s3::Body {
    crate::audit::follow(Vec::new(), WATCH.subscribe(), move |v| bucket.as_deref().is_none_or(|b| v["bucket"] == b))
}

pub fn records(rules: &[Rule], bucket: &str, owner: &str, origin: &Origin, event: &Event, now: i64) -> Vec<(String, Vec<u8>)> {
    let object = Object {
        etag: event.created.map(|c| c.1),
        key: utf8_percent_encode(event.key, KEY).to_string().replace(' ', "+"),
        sequencer: format!("{:016X}", event.seq),
        size: event.created.map(|c| c.0),
        version_id: event.version_id,
    };
    let (time, ip, arn) = (iso8601(now), origin.ip.map(|ip| ip.to_string()).unwrap_or_default(), format!("arn:aws:s3:::{bucket}"));
    rules
        .iter()
        .filter(|r| r.matches(event.name, event.key))
        .map(|r| {
            let record = EventRecord {
                aws_region: "us-east-1",
                event_name: event.name.trim_start_matches("s3:"),
                event_source: "objelith:s3",
                event_time: &time,
                event_version: "2.1",
                request_parameters: SourceIp { source_ip_address: &ip },
                response_elements: RequestId { request_id: &origin.request_id },
                s3: S3 { bucket: BucketRef { arn: &arn, name: bucket, owner_identity: Principal { principal_id: owner } }, configuration_id: &r.id, object: &object, schema: "1.0" },
                user_identity: Principal { principal_id: &origin.principal },
            };
            (r.arn.clone(), serde_json::to_vec(&Records { records: [record] }).expect("a record serializes"))
        })
        .collect()
}

#[derive(Serialize)]
struct Records<'a> {
    #[serde(rename = "Records")]
    records: [EventRecord<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EventRecord<'a> {
    aws_region: &'static str,
    event_name: &'a str,
    event_source: &'static str,
    event_time: &'a str,
    event_version: &'static str,
    request_parameters: SourceIp<'a>,
    response_elements: RequestId<'a>,
    s3: S3<'a>,
    user_identity: Principal<'a>,
}

#[derive(Serialize)]
struct SourceIp<'a> {
    #[serde(rename = "sourceIPAddress")]
    source_ip_address: &'a str,
}

#[derive(Serialize)]
struct RequestId<'a> {
    #[serde(rename = "x-amz-request-id")]
    request_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Principal<'a> {
    principal_id: &'a str,
}

#[derive(Serialize)]
struct S3<'a> {
    bucket: BucketRef<'a>,
    #[serde(rename = "configurationId")]
    configuration_id: &'a str,
    object: &'a Object<'a>,
    #[serde(rename = "s3SchemaVersion")]
    schema: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BucketRef<'a> {
    arn: &'a str,
    name: &'a str,
    owner_identity: Principal<'a>,
}

#[derive(Serialize)]
struct Object<'a> {
    #[serde(rename = "eTag", skip_serializing_if = "Option::is_none")]
    etag: Option<&'a str>,
    key: String,
    sequencer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(rename = "versionId", skip_serializing_if = "Option::is_none")]
    version_id: Option<&'a str>,
}

/// Whether any of `rules` sends reads: only then do GET and HEAD build records.
pub fn wants_reads(rules: &[Rule]) -> bool {
    rules.iter().any(|r| r.events.iter().any(|e| e.starts_with("s3:ObjectAccessed")))
}

static READS: std::sync::Mutex<Vec<(String, Vec<u8>)>> = std::sync::Mutex::new(Vec::new());
const READS_MAX: usize = 100_000;
pub static READS_DROPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn gather_read(records: Vec<(String, Vec<u8>)>) {
    let mut reads = READS.lock().expect("reads lock");
    if reads.len() >= READS_MAX {
        READS_DROPPED.fetch_add(records.len() as u64, std::sync::atomic::Ordering::Relaxed);
        return;
    }
    reads.extend(records);
}

/// Queues the read records gathered, every 100 ms, for as long as the server runs.
pub async fn queue_reads(store: Store) {
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let batch = std::mem::take(&mut *READS.lock().expect("reads lock"));
        if batch.is_empty() {
            continue;
        }
        let n = batch.len() as u64;
        if let Err(e) = store.queue_events(batch).await {
            READS_DROPPED.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            warn!("dropped {n} read event records: {}", e.message);
        }
    }
}

/// The bucket and key a record of [`records`] is about, as `bucket/key`.
pub fn record_key(record: &[u8]) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(record).ok()?;
    let s3 = &v["Records"][0]["s3"];
    let key = s3["object"]["key"].as_str()?.replace('+', " ");
    Some(format!("{}/{}", s3["bucket"]["name"].as_str()?, percent_decode_str(&key).decode_utf8_lossy()))
}

#[derive(Clone)]
pub struct Webhook {
    pub uri: Uri,
    pub token: Option<String>,
}

impl Webhook {
    /// From `OBJELITH_<what>_ENDPOINT<id>` and `..._AUTH_TOKEN<id>`, as `get` finds them.
    pub fn from_vars(get: impl Fn(&str) -> Option<String>, what: &str, id: &str) -> Result<Option<Webhook>, String> {
        let name = format!("OBJELITH_{what}_ENDPOINT{id}");
        let Some(url) = get(&name) else { return Ok(None) };
        let uri: Uri = url.parse().map_err(|e| format!("{name}: {e}"))?;
        if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
            return Err(format!("{name}: webhooks must be http(s)://host[:port]/path URLs"));
        }
        Ok(Some(Webhook { uri, token: get(&format!("OBJELITH_{what}_AUTH_TOKEN{id}")) }))
    }
}

#[derive(Clone)]
pub enum Target {
    Webhook(Webhook),
    Kafka { brokers: Vec<String>, topic: String, tls: bool, sasl: Option<SaslConfig> },
    /// `connect` is the CONNECT message's JSON, credentials included.
    Nats { address: String, subject: String, connect: String, tls: bool, jetstream: bool },
    Broker(crate::targets::Broker),
}

/// Configured targets, by ARN.
#[derive(Clone, Default)]
pub struct Targets(pub Arc<BTreeMap<String, Target>>);

impl Targets {
    pub fn from_vars(vars: &crate::settings::Vars) -> Result<Targets, String> {
        let get = |name: &str| vars.get(name).cloned();
        let var = |name: String| get(&name).ok_or_else(|| format!("{name} is not set"));
        let on = |name: String| match get(&name).as_deref() {
            None | Some("off") => Ok(false),
            Some("on") => Ok(true),
            Some(v) => Err(format!("{name} must be on or off, not {v}")),
        };
        let mut out = BTreeMap::new();
        for (name, value) in vars {
            let value = value.clone();
            if let Some(id) = name.strip_prefix("OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_") {
                let hook = Webhook::from_vars(get, "NOTIFY_WEBHOOK", &format!("_{id}"))?.expect("listed");
                out.insert(format!("arn:objelith:sqs::{id}:webhook"), Target::Webhook(hook));
            } else if let Some(id) = name.strip_prefix("OBJELITH_NOTIFY_KAFKA_BROKERS_") {
                let brokers: Vec<String> = value.split(',').map(|b| b.trim().to_owned()).filter(|b| !b.is_empty()).collect();
                if brokers.is_empty() {
                    return Err(format!("{name}: no brokers"));
                }
                let topic = var(format!("OBJELITH_NOTIFY_KAFKA_TOPIC_{id}"))?;
                let sasl = match get(&format!("OBJELITH_NOTIFY_KAFKA_SASL_USERNAME_{id}")) {
                    None => None,
                    Some(user) => {
                        let creds = Credentials::new(user, var(format!("OBJELITH_NOTIFY_KAFKA_SASL_PASSWORD_{id}"))?);
                        Some(match get(&format!("OBJELITH_NOTIFY_KAFKA_SASL_MECHANISM_{id}")).as_deref().unwrap_or("PLAIN") {
                            "PLAIN" => SaslConfig::Plain(creds),
                            "SCRAM-SHA-256" => SaslConfig::ScramSha256(creds),
                            "SCRAM-SHA-512" => SaslConfig::ScramSha512(creds),
                            m => return Err(format!("OBJELITH_NOTIFY_KAFKA_SASL_MECHANISM_{id}: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, not {m}")),
                        })
                    }
                };
                let tls = on(format!("OBJELITH_NOTIFY_KAFKA_TLS_{id}"))?;
                out.insert(format!("arn:objelith:sqs::{id}:kafka"), Target::Kafka { brokers, topic, tls, sasl });
            } else if let Some(broker) = crate::targets::Broker::from_vars(&get, name) {
                let (arn, broker) = broker?;
                out.insert(arn, Target::Broker(broker));
            } else if let Some(id) = name.strip_prefix("OBJELITH_NOTIFY_NATS_ADDRESS_") {
                let subject = var(format!("OBJELITH_NOTIFY_NATS_SUBJECT_{id}"))?;
                if subject.is_empty() || subject.contains(char::is_whitespace) {
                    return Err(format!("OBJELITH_NOTIFY_NATS_SUBJECT_{id}: a subject has no spaces"));
                }
                let mut connect = json!({ "verbose": false, "pedantic": false, "name": "objelith", "lang": "rust", "version": env!("CARGO_PKG_VERSION") });
                if let Some(token) = get(&format!("OBJELITH_NOTIFY_NATS_TOKEN_{id}")) {
                    connect["auth_token"] = token.into();
                }
                if let Some(user) = get(&format!("OBJELITH_NOTIFY_NATS_USERNAME_{id}")) {
                    connect["user"] = user.into();
                    connect["pass"] = var(format!("OBJELITH_NOTIFY_NATS_PASSWORD_{id}"))?.into();
                }
                if !value.contains(':') {
                    return Err(format!("{name}: expected host:port"));
                }
                let tls = on(format!("OBJELITH_NOTIFY_NATS_TLS_{id}"))?;
                let jetstream = on(format!("OBJELITH_NOTIFY_NATS_JETSTREAM_{id}"))?;
                if jetstream {
                    // JetStream's answers come on our inbox; with no stream for the subject the
                    // server answers 503 at once, in a message with headers, rather than never.
                    connect["headers"] = true.into();
                    connect["no_responders"] = true.into();
                }
                out.insert(format!("arn:objelith:sqs::{id}:nats"), Target::Nats { address: value, subject, connect: connect.to_string(), tls, jetstream });
            }
        }
        Ok(Targets(Arc::new(out)))
    }
}

/// Starts a delivery worker for each target.
pub fn spawn(store: Store, targets: &Targets) -> Vec<tokio::task::JoinHandle<()>> {
    let mut workers = Vec::new();
    for (arn, target) in targets.0.iter() {
        let (store, arn) = (store.clone(), arn.clone());
        workers.push(match target.clone() {
            Target::Webhook(hook) => tokio::spawn(deliver(store, arn, Hook { hook, conn: None })),
            Target::Kafka { brokers, topic, tls, sasl } => tokio::spawn(deliver(store, arn, Kafka { brokers, topic, tls, sasl, client: None })),
            Target::Nats { address, subject, connect, tls, jetstream } => {
                let inbox = jetstream.then(|| format!("_INBOX.objelith.{}", uuid::Uuid::new_v4().simple()));
                tokio::spawn(deliver(store, arn, Nats { address, subject, connect, tls, inbox, conn: None }))
            }
            Target::Broker(b) => tokio::spawn(deliver(store, arn, b.sink())),
        });
    }
    workers
}

pub trait Sink: Send + 'static {
    /// Delivers one record; an error retries it later, or sets it aside (see [`Failure`]).
    fn send(&mut self, record: Vec<u8>) -> impl Future<Output = Result<(), Failure>> + Send;

    /// Delivers `records` in order: how many were delivered, and why the next one was not.
    fn send_many(&mut self, records: Vec<Vec<u8>>) -> impl Future<Output = (usize, Option<Failure>)> + Send {
        async move {
            let n = records.len();
            for (i, r) in records.into_iter().enumerate() {
                if let Err(e) = self.send(r).await {
                    return (i, Some(e));
                }
            }
            (n, None)
        }
    }
}

#[derive(Debug)]
pub enum Failure {
    /// No answer, or one that says to try later or to fix the target's setup: the record waits,
    /// in order, until the target takes it. Kafka and NATS failures are all of this kind: their
    /// records are small JSON, so a refusal there is about the target's setup (credentials,
    /// ACLs, topic), which an operator fixes for every record at once.
    Down(String),
    /// The target answered that it will not take this record: after [`PARK_AFTER`] such answers
    /// the record is set aside, so it stops blocking the records behind it.
    Refused(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Failure::Down(e) | Failure::Refused(e) => f.write_str(e),
        }
    }
}

impl From<String> for Failure {
    fn from(e: String) -> Failure {
        Failure::Down(e)
    }
}

/// Whether an HTTP answer refuses the request for good: a client error, except a timeout, a
/// rate limit or bad credentials or permissions, which retrying can get past once fixed.
pub fn refuses(status: hyper::StatusCode) -> bool {
    status.is_client_error() && !matches!(status.as_u16(), 401 | 403 | 408 | 429)
}

/// Refusals of the record at the head of a queue after which it is set aside. With the backoff
/// between attempts, they span at least 1.5 s.
pub const PARK_AFTER: u32 = 5;

/// The failed attempts at the record at the head of a queue.
#[derive(Default)]
struct Strikes {
    number: u64,
    attempts: u32,
    refusals: u32,
}

impl Strikes {
    /// Counts a failure to deliver record `number`; true once it is to be set aside.
    fn fail(&mut self, number: u64, failure: &Failure) -> bool {
        if self.number != number {
            *self = Strikes { number, ..Strikes::default() };
        }
        self.attempts += 1;
        self.refusals += matches!(failure, Failure::Refused(_)) as u32;
        self.refusals >= PARK_AFTER
    }
}

struct Hook {
    hook: Webhook,
    conn: Option<Sender>,
}

impl Sink for Hook {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        let r = post(&mut self.conn, &self.hook, record).await;
        if r.is_err() {
            self.conn = None;
        }
        r
    }
}

/// A Kafka topic's partition 0.
struct Kafka {
    brokers: Vec<String>,
    topic: String,
    tls: bool,
    sasl: Option<SaslConfig>,
    client: Option<PartitionClient>,
}

impl Sink for Kafka {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        let send = async {
            if self.client.is_none() {
                // Without a deadline the client retries a broker that is down for ever.
                let backoff = BackoffConfig { deadline: Some(Duration::from_secs(10)), ..Default::default() };
                let mut builder = ClientBuilder::new(self.brokers.clone()).client_id("objelith").backoff_config(backoff);
                if self.tls {
                    builder = builder.tls_config(tls::client_config()?);
                }
                if let Some(sasl) = &self.sasl {
                    builder = builder.sasl_config(sasl.clone());
                }
                let client = builder.build().await.map_err(|e| e.to_string())?;
                self.client = Some(client.partition_client(self.topic.clone(), 0, UnknownTopicHandling::Retry).await.map_err(|e| e.to_string())?);
            }
            let record = Record { key: None, value: Some(record), headers: BTreeMap::new(), timestamp: rskafka::chrono::DateTime::from_timestamp_millis(crate::s3::unix_ms()).unwrap_or_default() };
            let client = self.client.as_ref().expect("connected above");
            client.produce(vec![record], Compression::NoCompression).await.map(drop).map_err(|e| e.to_string())
        };
        let r = tokio::time::timeout(Duration::from_secs(15), send).await.map_err(|_| "no answer within 15 s".to_owned()).and_then(|r| r);
        if r.is_err() {
            self.client = None;
        }
        Ok(r?)
    }
}

/// A NATS subject, through the core protocol: a record counts as sent once the server answers the
/// PING after it, as it handles a connection's messages in order. With JetStream, once the stream
/// answers on `inbox` that it stored the record; the record's hash is its `Nats-Msg-Id`, so a
/// stream drops a record sent again within its duplicate window.
struct Nats {
    address: String,
    subject: String,
    connect: String,
    tls: bool,
    inbox: Option<String>,
    /// Reads are buffered; writes pass straight through.
    conn: Option<BufReader<Box<dyn tls::Io>>>,
}

impl Sink for Nats {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        let send = async {
            let mut line = String::new();
            if self.conn.is_none() {
                // The server sends INFO in the clear, then waits for the client to start TLS.
                let mut tcp = BufReader::new(TcpStream::connect(&self.address).await.map_err(|e| e.to_string())?);
                tcp.read_line(&mut line).await.map_err(|e| e.to_string())?;
                let info: serde_json::Value = line.strip_prefix("INFO ").and_then(|i| serde_json::from_str(i).ok()).ok_or_else(|| format!("not a NATS server: {}", line.trim_end()))?;
                if !tcp.buffer().is_empty() {
                    return Err("the server sent more than INFO before CONNECT".to_owned());
                }
                let tcp = tcp.into_inner();
                let io: Box<dyn tls::Io> = if self.tls || info["tls_required"] == true {
                    let host = self.address.rsplit_once(':').map_or(self.address.as_str(), |(h, _)| h.trim_matches(['[', ']']));
                    tls::upgrade(host, tcp).await.map_err(|e| format!("TLS: {e}"))?
                } else {
                    Box::new(tcp)
                };
                let mut conn = BufReader::new(io);
                conn.write_all(format!("CONNECT {}\r\n", self.connect).as_bytes()).await.map_err(|e| e.to_string())?;
                if let Some(inbox) = &self.inbox {
                    conn.write_all(format!("SUB {inbox} 1\r\n").as_bytes()).await.map_err(|e| e.to_string())?;
                }
                self.conn = Some(conn);
            }
            let c = self.conn.as_mut().expect("connected above");
            let mut msg = match &self.inbox {
                None => format!("PUB {} {}\r\n", self.subject, record.len()).into_bytes(),
                Some(inbox) => {
                    let id = hex::encode(&<sha2::Sha256 as sha2::Digest>::digest(&record)[..16]);
                    let headers = format!("NATS/1.0\r\nNats-Msg-Id: {id}\r\n\r\n");
                    format!("HPUB {} {inbox} {} {}\r\n{headers}", self.subject, headers.len(), headers.len() + record.len()).into_bytes()
                }
            };
            msg.extend_from_slice(&record);
            msg.extend_from_slice(if self.inbox.is_some() { b"\r\n" } else { b"\r\nPING\r\n" });
            c.write_all(&msg).await.map_err(|e| e.to_string())?;
            c.flush().await.map_err(|e| e.to_string())?;
            loop {
                line.clear();
                if c.read_line(&mut line).await.map_err(|e| e.to_string())? == 0 {
                    return Err("the server closed the connection".to_owned());
                }
                let words: Vec<&str> = line.split_whitespace().collect();
                match words[..] {
                    // JetStream's answer: {"stream", "seq"} or {"error"}. A timeout drops the
                    // connection (below), so none of this can answer an earlier record.
                    ["MSG", _, _, len] | ["HMSG", _, _, _, len] => {
                        let mut body = vec![0; len.parse::<usize>().map_err(|_| format!("bad message size: {}", line.trim_end()))? + 2];
                        c.read_exact(&mut body).await.map_err(|e| e.to_string())?;
                        let body = String::from_utf8_lossy(&body[..body.len() - 2]);
                        if words[0] == "HMSG" {
                            return Err(match body.lines().next() {
                                Some(status) if status.starts_with("NATS/1.0 503") => format!("no JetStream stream takes subject {}", self.subject),
                                status => format!("JetStream answered {}", status.unwrap_or_default()),
                            });
                        }
                        let ack: serde_json::Value = serde_json::from_str(&body).map_err(|_| format!("JetStream answered {body}"))?;
                        return match ack.get("error") {
                            Some(e) => Err(format!("JetStream: {}", e["description"].as_str().unwrap_or(&e.to_string()))),
                            None => Ok(()),
                        };
                    }
                    _ => {}
                }
                match line.trim_end() {
                    "PONG" => return Ok(()),
                    "PING" => c.write_all(b"PONG\r\n").await.map_err(|e| e.to_string())?,
                    l if l.starts_with("-ERR") => return Err(l.to_owned()),
                    _ => {} // +OK, or INFO about the cluster
                }
            }
        };
        let r = tokio::time::timeout(Duration::from_secs(10), send).await.map_err(|_| "no answer within 10 s".to_owned()).and_then(|r| r);
        if r.is_err() {
            self.conn = None;
        }
        Ok(r?)
    }
}

/// Sends the records queued under `arn` to `sink`, in order, for as long as the server runs.
pub async fn deliver(store: Store, arn: String, mut sink: impl Sink) {
    let mut backoff = Duration::from_millis(100);
    let mut strikes = Strikes::default();
    loop {
        // In a cluster the leader delivers; a change of leader may deliver a batch twice.
        if !store.leads() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let a = arn.clone();
        let s = store.clone();
        let batch = match tokio::task::spawn_blocking(move || s.queued_events(&a, 64)).await.expect("event read panicked") {
            Ok(b) => b,
            Err(e) => {
                warn!("cannot read queued events for {arn}: {e:?}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        if batch.is_empty() {
            // Polls an idle queue; wake on enqueue if this latency matters.
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        let (numbers, bodies): (Vec<u64>, Vec<Vec<u8>>) = batch.into_iter().unzip();
        let (done, failure) = sink.send_many(bodies).await;
        let (sent, mut failed, mut park) = (done.checked_sub(1).map(|i| numbers[i]), false, None);
        match failure {
            Some(e) if strikes.fail(numbers[done], &e) => park = Some((numbers[done], e)),
            Some(e) => {
                warn!("{arn}: {e}; retrying in {backoff:?}");
                failed = true;
            }
            None => {}
        }
        if let Some(upto) = sent {
            backoff = Duration::from_millis(100);
            if let Err(e) = store.events_sent(&arn, upto).await {
                warn!("cannot remove delivered events for {arn}: {e:?}");
            }
        }
        if let Some((n, e)) = park {
            warn!("{arn}: setting record {n} aside after {} attempts: {e}", strikes.attempts);
            if let Err(err) = store.park_event(&arn, n, strikes.attempts, e.to_string()).await {
                warn!("cannot set record {n} of {arn} aside: {err:?}");
                failed = true;
            }
            backoff = Duration::from_millis(100);
        }
        // Each attempt at a failing record waits out the backoff, even after progress, so
        // its refusals span time.
        if failed {
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }
}

pub type Sender = hyper::client::conn::http1::SendRequest<Full<Bytes>>;

pub async fn post(conn: &mut Option<Sender>, hook: &Webhook, body: Vec<u8>) -> Result<(), Failure> {
    let send = async {
        if let Some(s) = conn
            && s.ready().await.is_err()
        {
            *conn = None;
        }
        let authority = hook.uri.authority().expect("checked at startup");
        if conn.is_none() {
            let tls = hook.uri.scheme_str() == Some("https");
            let port = authority.port_u16().unwrap_or(if tls { 443 } else { 80 });
            let stream = tls::connect(authority.host(), port, tls).await.map_err(|e| e.to_string())?;
            let (sender, c) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
            // A broken connection also fails the request in flight, which reports it.
            tokio::spawn(async move { drop(c.await) });
            *conn = Some(sender);
        }
        let mut req = Request::builder()
            .method(Method::POST)
            .uri(hook.uri.path_and_query().map_or("/", |p| p.as_str()))
            .header(header::HOST, authority.as_str())
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(t) = &hook.token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        let req = req.body(Full::new(Bytes::from(body))).map_err(|e| e.to_string())?;
        let res = conn.as_mut().expect("connected above").send_request(req).await.map_err(|e| e.to_string())?;
        let status = res.status();
        // Read the body so the connection can be reused.
        res.into_body().collect().await.map_err(|e| e.to_string())?;
        match status {
            s if s.is_success() => Ok(()),
            s if refuses(s) => Err(Failure::Refused(format!("answered {s}"))),
            s => Err(Failure::Down(format!("answered {s}"))),
        }
    };
    tokio::time::timeout(Duration::from_secs(10), send).await.map_err(|_| Failure::Down("no answer within 10 s".to_owned()))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_repeated_refusals_set_a_record_aside() {
        use hyper::StatusCode;
        assert!(refuses(StatusCode::BAD_REQUEST) && refuses(StatusCode::NOT_FOUND) && refuses(StatusCode::PAYLOAD_TOO_LARGE));
        for s in [StatusCode::OK, StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN, StatusCode::REQUEST_TIMEOUT, StatusCode::TOO_MANY_REQUESTS, StatusCode::INTERNAL_SERVER_ERROR, StatusCode::SERVICE_UNAVAILABLE] {
            assert!(!refuses(s), "{s} refused");
        }

        let (down, refused) = (Failure::Down("down".into()), Failure::Refused("no".into()));
        let mut s = Strikes::default();
        for _ in 0..100 {
            assert!(!s.fail(7, &down), "a target that is down set a record aside");
        }
        for _ in 1..PARK_AFTER {
            assert!(!s.fail(7, &refused), "set aside before {PARK_AFTER} refusals");
        }
        assert!(!s.fail(8, &refused), "another record inherited the count");
        for _ in 2..PARK_AFTER {
            assert!(!s.fail(8, &refused));
        }
        assert!(!s.fail(8, &down));
        assert!(s.fail(8, &refused));
        assert_eq!(s.attempts, PARK_AFTER + 1);
    }

    #[test]
    fn record_keys_decode() {
        let rules = [Rule { id: "r".into(), arn: "a".into(), events: vec!["s3:ObjectCreated:*".into()], prefix: String::new(), suffix: String::new() }];
        let origin = Origin { request_id: "R".into(), ip: None, principal: "u".into(), replica: false };
        let ev = Event { name: "s3:ObjectCreated:Put", key: "dir/a b+c", created: None, version_id: None, seq: 1 };
        assert_eq!(record_key(&records(&rules, "bkt", "o", &origin, &ev, 0)[0].1).as_deref(), Some("bkt/dir/a b+c"));
        assert_eq!(record_key(b"not json"), None);
    }

    #[test]
    fn records_keep_the_key_order_of_a_json_map() {
        let rules = [Rule { id: "r".into(), arn: "a".into(), events: vec!["s3:ObjectCreated:*".into()], prefix: String::new(), suffix: String::new() }];
        let origin = Origin { request_id: "R".into(), ip: Some([10, 0, 0, 1].into()), principal: "u".into(), replica: false };
        for (created, version_id) in [(Some((5, "e")), Some("v")), (None, None)] {
            let ev = Event { name: "s3:ObjectCreated:Put", key: "k", created, version_id, seq: 1 };
            let record = records(&rules, "bkt", "o", &origin, &ev, 0).remove(0).1;
            let as_map: serde_json::Value = serde_json::from_slice(&record).unwrap();
            assert_eq!(String::from_utf8(serde_json::to_vec(&as_map).unwrap()).unwrap(), String::from_utf8(record).unwrap());
        }
    }

    #[test]
    fn parses_matches_and_renders() {
        let targets = Targets(Arc::new(BTreeMap::from([("arn:objelith:sqs::1:webhook".to_owned(), Target::Webhook(Webhook { uri: Uri::from_static("http://h/"), token: None }))])));
        let xml = "<NotificationConfiguration><QueueConfiguration><Queue>arn:objelith:sqs::1:webhook</Queue><Event>s3:ObjectCreated:*</Event>\
                   <Filter><S3Key><FilterRule><Name>Prefix</Name><Value>img/</Value></FilterRule></S3Key></Filter></QueueConfiguration></NotificationConfiguration>";
        let rules = parse(xml, &targets, || "gen".to_owned()).unwrap();
        assert_eq!(rules, vec![Rule { id: "gen".into(), arn: "arn:objelith:sqs::1:webhook".into(), events: vec!["s3:ObjectCreated:*".into()], prefix: "img/".into(), suffix: String::new() }]);
        assert_eq!(parse(&render(&rules), &targets, || unreachable!()).unwrap(), rules);
        assert!(parse(&xml.replace("::1:", "::2:"), &targets, || "gen".to_owned()).is_err());
        assert!(parse(&xml.replace("Created:*", "Created:Nope"), &targets, || "gen".to_owned()).is_err());

        let origin = Origin { request_id: "R".into(), ip: None, principal: "u".into(), replica: false };
        let ev = |name, key| Event { name, key, created: Some((5, "e")), version_id: None, seq: 1 };
        assert!(records(&rules, "b", "o", &origin, &ev("s3:ObjectRemoved:Delete", "img/a"), 0).is_empty());
        assert!(records(&rules, "b", "o", &origin, &ev("s3:ObjectCreated:Put", "doc/a"), 0).is_empty());
        let out = records(&rules, "b", "o", &origin, &ev("s3:ObjectCreated:Copy", "img/a b+c"), 0);
        let v: serde_json::Value = serde_json::from_slice(&out[0].1).unwrap();
        assert_eq!(v["Records"][0]["eventName"], "ObjectCreated:Copy");
        assert_eq!(v["Records"][0]["s3"]["object"]["key"], "img/a+b%2Bc");
        assert_eq!(v["Records"][0]["s3"]["object"]["size"], 5);
    }
}
