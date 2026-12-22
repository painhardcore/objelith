//! Event targets reached over a broker's own protocol: MQTT 3.1.1, Redis, PostgreSQL and AMQP
//! 0-9-1, each configured as `OBJELITH_NOTIFY_<KIND>_<FIELD>_<ID>` (the fields are in
//! `settings::KINDS`) with ARN `arn:objelith:sqs::<ID>:<kind>`. A record counts as sent only once the broker confirms it:
//! an MQTT PUBACK (or, at QoS 0, the PINGRESP after it), a Redis reply, PostgreSQL's
//! ReadyForQuery after the statement, an AMQP publisher confirm. A batch of records goes out
//! without waiting between them, and is confirmed as a whole; a batch that fails goes on one
//! record at a time. Every target asks for no idle timeout; a reused connection that fails anyway
//! is replaced and the record sent again at once.

use std::fmt::Display;
use std::num::NonZeroU32;
use std::time::Duration;

use aws_lc_rs::{digest, hmac, pbkdf2};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::md5::Md5;
use crate::notify::{Failure, Sink};
use crate::tls;

#[derive(Clone, Debug)]
pub struct Common {
    pub address: String,
    tls: bool,
    user: Option<String>,
    password: Option<String>,
}

/// How Redis and PostgreSQL keep records: every record in order, or the latest record of each
/// object, removed when the object is.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Format {
    Access,
    Namespace,
}

#[derive(Clone, Debug)]
pub enum Broker {
    Mqtt { c: Common, topic: String, qos: u8 },
    Redis { c: Common, key: String, format: Format },
    Postgres { c: Common, database: String, table: String, format: Format },
    Amqp { c: Common, vhost: String, exchange: String, exchange_type: Option<String>, routing_key: String },
}

impl Broker {
    /// The broker `name`, an `..._ADDRESS_<ID>` setting, configures, with its ARN; None for
    /// another setting.
    pub fn from_vars(get: &impl Fn(&str) -> Option<String>, name: &str) -> Option<Result<(String, Broker), String>> {
        let (kind, id) = ["mqtt", "redis", "postgres", "amqp"].into_iter().find_map(|kind| name.strip_prefix(&format!("OBJELITH_NOTIFY_{}_ADDRESS_", kind.to_uppercase())).map(|id| (kind, id)))?;
        let setting = |field: &str| format!("OBJELITH_NOTIFY_{}_{field}_{id}", kind.to_uppercase());
        let opt = |field: &str| get(&setting(field)).filter(|v| !v.is_empty());
        let need = |field: &str| opt(field).ok_or_else(|| format!("{} is not set", setting(field)));
        let parse = || -> Result<Broker, String> {
            let address = need("ADDRESS")?;
            if !address.contains(':') {
                return Err(format!("{}: expected host:port", setting("ADDRESS")));
            }
            let tls = match opt("TLS").as_deref() {
                None | Some("off") => false,
                Some("on") => true,
                Some(v) => return Err(format!("{} must be on or off, not {v}", setting("TLS"))),
            };
            let c = Common { address, tls, user: opt("USERNAME"), password: opt("PASSWORD") };
            let format = || match opt("FORMAT").as_deref() {
                None | Some("access") => Ok(Format::Access),
                Some("namespace") => Ok(Format::Namespace),
                Some(v) => Err(format!("{} must be access or namespace, not {v}", setting("FORMAT"))),
            };
            Ok(match kind {
                "mqtt" => {
                    let qos = match opt("QOS").as_deref() {
                        None | Some("1") => 1,
                        Some("0") => 0,
                        Some(v) => return Err(format!("{} must be 0 or 1, not {v}", setting("QOS"))),
                    };
                    let topic = need("TOPIC")?;
                    if topic.contains(['+', '#']) {
                        return Err(format!("{}: wildcards are for subscribing", setting("TOPIC")));
                    }
                    Broker::Mqtt { c, topic, qos }
                }
                "redis" => Broker::Redis { c, key: need("KEY")?, format: format()? },
                "postgres" => {
                    let table = need("TABLE")?;
                    let ident = |s: &str| s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
                    if !table.split('.').all(ident) || table.split('.').count() > 2 {
                        return Err(format!("{}: a table name, or schema.table, of letters, digits and _", setting("TABLE")));
                    }
                    Broker::Postgres { database: opt("DATABASE").or(c.user.clone()).ok_or_else(|| format!("{} is not set", setting("DATABASE")))?, c, table, format: format()? }
                }
                _ => Broker::Amqp { c, vhost: opt("VHOST").unwrap_or_else(|| "/".into()), exchange: opt("EXCHANGE").unwrap_or_default(), exchange_type: opt("EXCHANGE_TYPE"), routing_key: opt("ROUTING_KEY").unwrap_or_default() },
            })
        };
        Some(parse().map(|b| (format!("arn:objelith:sqs::{id}:{kind}"), b)))
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Broker::Mqtt { .. } => "mqtt",
            Broker::Redis { .. } => "redis",
            Broker::Postgres { .. } => "postgres",
            Broker::Amqp { .. } => "amqp",
        }
    }

    pub fn place(&self) -> String {
        match self {
            Broker::Mqtt { c, topic, .. } => format!("{} topic {topic}", c.address),
            Broker::Redis { c, key, .. } => format!("{} key {key}", c.address),
            Broker::Postgres { c, database, table, .. } => format!("{} table {database}.{table}", c.address),
            Broker::Amqp { c, exchange, routing_key, .. } => format!("{} exchange {} routing key {routing_key}", c.address, if exchange.is_empty() { "(default)" } else { exchange }),
        }
    }

    pub fn sink(self) -> Pooled {
        Pooled { broker: self, conn: None }
    }
}

trait Context<T> {
    fn ctx(self, what: &str) -> Result<T, String>;
}

impl<T, E: Display> Context<T> for Result<T, E> {
    fn ctx(self, what: &str) -> Result<T, String> {
        self.map_err(|e| format!("{what}: {e}"))
    }
}

type Io = BufReader<Box<dyn tls::Io>>;

fn host(address: &str) -> &str {
    address.rsplit_once(':').map_or(address, |(h, _)| h.trim_matches(['[', ']']))
}

async fn dial(c: &Common) -> Result<TcpStream, String> {
    TcpStream::connect(&c.address).await.ctx(&c.address)
}

async fn wrap(c: &Common, tcp: TcpStream, tls: bool) -> Result<Io, String> {
    Ok(BufReader::new(if tls { tls::upgrade(host(&c.address), tcp).await.ctx("TLS")? } else { Box::new(tcp) as Box<dyn tls::Io> }))
}

async fn send(io: &mut Io, bytes: &[u8]) -> Result<(), String> {
    io.write_all(bytes).await.ctx("write")?;
    io.flush().await.ctx("write")
}

async fn exact(io: &mut Io, n: usize) -> Result<Vec<u8>, String> {
    let mut b = vec![0; n];
    io.read_exact(&mut b).await.ctx("read")?;
    Ok(b)
}

pub enum Conn {
    Mqtt(Io, u16),
    Redis(Io),
    Postgres(Io),
    Amqp { io: Io, frame_max: usize, tag: u64 },
}

/// A broker's [`Sink`]: one connection, opened when needed and replaced after a failure.
pub struct Pooled {
    broker: Broker,
    conn: Option<Conn>,
}

impl Pooled {
    async fn attempt(&mut self, records: &[Vec<u8>], done: &mut usize) -> Result<(), String> {
        let go = async {
            if self.conn.is_none() {
                self.conn = Some(connect(&self.broker).await?);
            }
            publish(&self.broker, self.conn.as_mut().expect("connected above"), records, done).await
        };
        let r = tokio::time::timeout(Duration::from_secs(10), go).await.unwrap_or_else(|_| Err("no answer within 10 s".into()));
        if r.is_err() {
            self.conn = None;
        }
        r
    }
}

impl Sink for Pooled {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        let reused = self.conn.is_some();
        let records = [record];
        match self.attempt(&records, &mut 0).await {
            Err(_) if reused => self.attempt(&records, &mut 0).await,
            r => r,
        }
        .map_err(Failure::Down)
    }

    async fn send_many(&mut self, records: Vec<Vec<u8>>) -> (usize, Option<Failure>) {
        let mut done = 0;
        if self.attempt(&records, &mut done).await.is_ok() {
            return (records.len(), None);
        }
        let n = records.len();
        for r in records.into_iter().skip(done) {
            if let Err(e) = self.send(r).await {
                return (done, Some(e));
            }
            done += 1;
        }
        (n, None)
    }
}

async fn connect(b: &Broker) -> Result<Conn, String> {
    match b {
        Broker::Mqtt { c, .. } => mqtt_connect(c).await,
        Broker::Redis { c, .. } => {
            let mut io = wrap(c, dial(c).await?, c.tls).await?;
            if let Some(p) = &c.password {
                let mut auth = vec!["AUTH"];
                auth.extend(c.user.as_deref());
                auth.push(p);
                send(&mut io, &resp(&auth)).await?;
                redis_reply(&mut io).await.ctx("AUTH")?;
            }
            Ok(Conn::Redis(io))
        }
        Broker::Postgres { c, database, table, format } => {
            let mut io = pg_connect(c, database).await?;
            let columns = match format {
                Format::Access => "event_time TIMESTAMPTZ NOT NULL, event_data JSONB",
                Format::Namespace => "key TEXT PRIMARY KEY, value JSONB",
            };
            pg_query(&mut io, &format!("CREATE TABLE IF NOT EXISTS {table} ({columns})"), &[]).await?;
            Ok(Conn::Postgres(io))
        }
        Broker::Amqp { c, vhost, exchange, exchange_type, routing_key } => amqp_connect(c, vhost, exchange, exchange_type.as_deref(), routing_key).await,
    }
}

fn object_of(record: &[u8]) -> Result<(String, bool), String> {
    let key = crate::notify::record_key(record).ok_or("a record without a bucket and key")?;
    let v: serde_json::Value = serde_json::from_slice(record).ctx("record")?;
    Ok((key, v["Records"][0]["eventName"].as_str().is_some_and(|e| e.starts_with("ObjectRemoved"))))
}

async fn publish(b: &Broker, conn: &mut Conn, records: &[Vec<u8>], done: &mut usize) -> Result<(), String> {
    let mut out = Vec::new();
    match (b, conn) {
        (Broker::Mqtt { topic, qos, .. }, Conn::Mqtt(io, next)) => {
            let mut ids = Vec::with_capacity(records.len());
            for r in records {
                ids.push(*next);
                mqtt_publish(&mut out, next, topic, *qos, r);
            }
            if *qos == 0 {
                // The broker answers a PINGREQ after handling the PUBLISHes before it.
                out.extend_from_slice(&[0xc0, 0]);
            }
            send(io, &out).await?;
            while *done < records.len() {
                if *qos == 1 && *done > 0 && io.buffer().is_empty() {
                    // Mosquitto holds small replies, by default, until its last one is ACKed;
                    // a PINGREQ carries that ACK rather than waiting for a delayed one.
                    send(io, &[0xc0, 0]).await?;
                }
                match mqtt_read(io).await? {
                    (0x40, b) if *qos == 1 && b == ids[*done].to_be_bytes() => *done += 1,
                    (0xd0, _) if *qos == 0 => *done = records.len(),
                    _ => {}
                }
            }
        }
        (Broker::Redis { key, format, .. }, Conn::Redis(io)) => {
            for r in records {
                out.extend(match format {
                    Format::Access => resp(&[b"RPUSH".as_slice(), key.as_bytes(), r]),
                    Format::Namespace => match object_of(r)? {
                        (object, true) => resp(&[b"HDEL".as_slice(), key.as_bytes(), object.as_bytes()]),
                        (object, false) => resp(&[b"HSET".as_slice(), key.as_bytes(), object.as_bytes(), r]),
                    },
                });
            }
            send(io, &out).await?;
            while *done < records.len() {
                redis_reply(io).await?;
                *done += 1;
            }
        }
        (Broker::Postgres { table, format, .. }, Conn::Postgres(io)) => {
            for r in records {
                let record = std::str::from_utf8(r).ctx("record")?;
                out.extend(match format {
                    Format::Access => {
                        let v: serde_json::Value = serde_json::from_str(record).ctx("record")?;
                        let time = v["Records"][0]["eventTime"].as_str().unwrap_or_default();
                        pg_statement(&format!("INSERT INTO {table} (event_time, event_data) VALUES ($1, $2)"), &[time, record])
                    }
                    Format::Namespace => match object_of(r)? {
                        (object, true) => pg_statement(&format!("DELETE FROM {table} WHERE key = $1"), &[&object]),
                        (object, false) => pg_statement(&format!("INSERT INTO {table} (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), &[&object, record]),
                    },
                });
            }
            // One Sync: the batch commits as one implicit transaction, or not at all.
            out.extend(pg_msg(b'S', b""));
            send(io, &out).await?;
            pg_ready(io).await?;
            *done = records.len();
        }
        (Broker::Amqp { exchange, routing_key, .. }, Conn::Amqp { io, frame_max, tag }) => {
            for r in records {
                amqp_publish(&mut out, *frame_max, exchange, routing_key, r);
            }
            let first = *tag + 1;
            *tag += records.len() as u64;
            send(io, &out).await?;
            amqp_confirms(io, first, records.len(), done).await?;
        }
        _ => unreachable!("a broker's connection is of its kind"),
    }
    Ok(())
}

fn mqtt_str(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s);
}

fn mqtt_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut n = body.len();
    loop {
        let byte = (n % 128) as u8;
        n /= 128;
        out.push(if n > 0 { byte | 0x80 } else { byte });
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

async fn mqtt_read(io: &mut Io) -> Result<(u8, Vec<u8>), String> {
    let first = io.read_u8().await.ctx("read")?;
    let (mut n, mut shift) = (0usize, 0);
    loop {
        let b = io.read_u8().await.ctx("read")?;
        n |= usize::from(b & 0x7f) << shift;
        shift += 7;
        if b & 0x80 == 0 {
            break;
        }
        if shift > 21 {
            return Err("not an MQTT packet".into());
        }
    }
    Ok((first, exact(io, n).await?))
}

async fn mqtt_connect(c: &Common) -> Result<Conn, String> {
    let mut io = wrap(c, dial(c).await?, c.tls).await?;
    let mut body = Vec::new();
    mqtt_str(&mut body, b"MQTT");
    body.push(4);
    // A clean session, and no keep-alive, so an idle connection stays open.
    body.push(0x02 | if c.user.is_some() { 0x80 } else { 0 } | if c.password.is_some() { 0x40 } else { 0 });
    body.extend_from_slice(&0u16.to_be_bytes());
    mqtt_str(&mut body, format!("objelith-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]).as_bytes());
    for v in [&c.user, &c.password].into_iter().flatten() {
        mqtt_str(&mut body, v.as_bytes());
    }
    send(&mut io, &mqtt_packet(0x10, &body)).await?;
    match mqtt_read(&mut io).await? {
        (0x20, b) if b.get(1) == Some(&0) => Ok(Conn::Mqtt(io, 1)),
        (0x20, b) => Err(match b.get(1) {
            Some(1) => "the broker does not speak MQTT 3.1.1",
            Some(2) => "the broker refused the client id",
            Some(3) => "the broker is unavailable",
            Some(4) => "bad user name or password",
            Some(5) => "not authorized",
            _ => "the broker refused the connection",
        }
        .into()),
        (t, _) => Err(format!("expected CONNACK, got packet type {}", t >> 4)),
    }
}

fn mqtt_publish(out: &mut Vec<u8>, next: &mut u16, topic: &str, qos: u8, record: &[u8]) {
    let id = *next;
    *next = next.checked_add(1).unwrap_or(1);
    let mut body = Vec::with_capacity(topic.len() + record.len() + 4);
    mqtt_str(&mut body, topic.as_bytes());
    if qos == 1 {
        body.extend_from_slice(&id.to_be_bytes());
    }
    body.extend_from_slice(record);
    out.extend(mqtt_packet(0x30 | qos << 1, &body));
}

fn resp<A: AsRef<[u8]>>(args: &[A]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        let a = a.as_ref();
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

async fn redis_reply(io: &mut Io) -> Result<(), String> {
    let mut pending = 1i64;
    let mut line = String::new();
    while pending > 0 {
        pending -= 1;
        line.clear();
        if io.read_line(&mut line).await.ctx("read")? == 0 {
            return Err("the server closed the connection".into());
        }
        let line = line.trim_end();
        let n = || line[1..].parse::<i64>().map_err(|_| format!("not a Redis reply: {line}"));
        match line.as_bytes().first() {
            Some(b'-') => return Err(line[1..].to_owned()),
            Some(b'+' | b':') => {}
            Some(b'$') if n()? >= 0 => drop(exact(io, n()? as usize + 2).await?),
            Some(b'$') => {}
            Some(b'*') => pending += n()?.max(0),
            _ => return Err(format!("not a Redis reply: {line}")),
        }
    }
    Ok(())
}

fn pg_msg(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn pg_read(io: &mut Io) -> Result<(u8, Vec<u8>), String> {
    let kind = io.read_u8().await.ctx("read")?;
    let len = io.read_i32().await.ctx("read")?;
    let len = usize::try_from(len - 4).map_err(|_| "not a PostgreSQL message")?;
    Ok((kind, exact(io, len).await?))
}

fn pg_error(body: &[u8]) -> String {
    let field = |t: u8| body.split(|b| *b == 0).find(|f| f.first() == Some(&t)).map(|f| String::from_utf8_lossy(&f[1..]).into_owned()).unwrap_or_default();
    format!("{} {}: {}", field(b'S'), field(b'C'), field(b'M'))
}

async fn pg_connect(c: &Common, database: &str) -> Result<Io, String> {
    let mut tcp = dial(c).await?;
    if c.tls {
        tcp.write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]).await.ctx("write")?;
        if tcp.read_u8().await.ctx("read")? != b'S' {
            return Err("the server does not offer TLS".into());
        }
    }
    let mut io = wrap(c, tcp, c.tls).await?;
    let user = c.user.as_deref().ok_or("PostgreSQL needs a user name")?;
    let mut startup = 196_608i32.to_be_bytes().to_vec();
    for (k, v) in [("user", user), ("database", database), ("application_name", "objelith")] {
        startup.extend_from_slice(format!("{k}\0{v}\0").as_bytes());
    }
    startup.push(0);
    let mut msg = (startup.len() as i32 + 4).to_be_bytes().to_vec();
    msg.extend_from_slice(&startup);
    send(&mut io, &msg).await?;
    let password = || c.password.as_deref().ok_or("the server asks for a password");
    let mut scram = None;
    loop {
        let (kind, body) = pg_read(&mut io).await?;
        match kind {
            b'E' => return Err(pg_error(&body)),
            b'Z' => return Ok(io),
            b'R' => {
                let code = i32::from_be_bytes(body.get(..4).ok_or("short message")?.try_into().expect("4 bytes"));
                let rest = &body[4..];
                let reply = match code {
                    0 => continue,
                    3 => pg_msg(b'p', format!("{}\0", password()?).as_bytes()),
                    5 => {
                        let inner = crate::hex::encode(Md5::digest(format!("{}{user}", password()?)));
                        let outer = crate::hex::encode(Md5::digest([inner.as_bytes(), rest].concat()));
                        pg_msg(b'p', format!("md5{outer}\0").as_bytes())
                    }
                    10 => {
                        if !rest.split(|b| *b == 0).any(|m| m == b"SCRAM-SHA-256") {
                            return Err("the server offers no SASL mechanism but SCRAM-SHA-256 with channel binding, which is not supported".into());
                        }
                        let nonce = B64.encode(uuid::Uuid::new_v4().as_bytes());
                        let first = format!("n=,r={nonce}");
                        let mut body = b"SCRAM-SHA-256\0".to_vec();
                        body.extend_from_slice(&((first.len() + 3) as i32).to_be_bytes());
                        body.extend_from_slice(format!("n,,{first}").as_bytes());
                        scram = Some((nonce, first, None));
                        pg_msg(b'p', &body)
                    }
                    11 => {
                        let (nonce, first, signature) = scram.as_mut().ok_or("SASL out of order")?;
                        let server_first = std::str::from_utf8(rest).ctx("SASL")?;
                        let last = scram_final(&SCRAM_SHA_256, password()?, nonce, first, server_first)?;
                        *signature = Some(last.server_signature);
                        pg_msg(b'p', last.message.as_bytes())
                    }
                    12 => {
                        let expected = scram.as_ref().and_then(|s| s.2.as_ref()).ok_or("SASL out of order")?;
                        if std::str::from_utf8(rest).ctx("SASL")? != format!("v={expected}") {
                            return Err("the server did not prove it knows the password".into());
                        }
                        continue;
                    }
                    c => return Err(format!("unsupported authentication method {c}")),
                };
                send(&mut io, &reply).await?;
            }
            _ => {} // ParameterStatus, BackendKeyData, notices
        }
    }
}

pub struct ScramHash {
    pbkdf2: pbkdf2::Algorithm,
    hmac: hmac::Algorithm,
    digest: &'static digest::Algorithm,
}

/// More rounds than any server asks for, and than a delivery should wait for.
const MAX_ROUNDS: u32 = 1_000_000;

pub static SCRAM_SHA_256: ScramHash = ScramHash { pbkdf2: pbkdf2::PBKDF2_HMAC_SHA256, hmac: hmac::HMAC_SHA256, digest: &digest::SHA256 };
pub static SCRAM_SHA_512: ScramHash = ScramHash { pbkdf2: pbkdf2::PBKDF2_HMAC_SHA512, hmac: hmac::HMAC_SHA512, digest: &digest::SHA512 };

pub struct ScramFinal {
    pub message: String,
    /// The server's answer must carry this one.
    pub server_signature: String,
}

/// The client's last step of a SCRAM login.
pub fn scram_final(hash: &ScramHash, password: &str, nonce: &str, client_first: &str, server_first: &str) -> Result<ScramFinal, String> {
    let attr = |k: &str| server_first.split(',').find_map(|a| a.strip_prefix(k)).ok_or(format!("SASL: no {k} in {server_first}"));
    let server_nonce = attr("r=")?;
    if !server_nonce.starts_with(nonce) {
        return Err("SASL: the server's nonce does not extend ours".into());
    }
    let salt = B64.decode(attr("s=")?).ctx("SASL salt")?;
    let rounds: NonZeroU32 = attr("i=")?.parse().ctx("SASL iterations")?;
    if rounds.get() > MAX_ROUNDS {
        return Err(format!("SASL: {rounds} iterations are more than {MAX_ROUNDS}"));
    }
    let mut salted = vec![0; hash.digest.output_len()];
    pbkdf2::derive(hash.pbkdf2, rounds, &salt, password.as_bytes(), &mut salted);
    let mac = |key: &[u8], msg: &[u8]| hmac::sign(&hmac::Key::new(hash.hmac, key), msg);
    let client_key = mac(&salted, b"Client Key");
    let stored = digest::digest(hash.digest, client_key.as_ref());
    let without_proof = format!("c=biws,r={server_nonce}");
    let auth = format!("{client_first},{server_first},{without_proof}");
    let signature = mac(stored.as_ref(), auth.as_bytes());
    let proof: Vec<u8> = client_key.as_ref().iter().zip(signature.as_ref()).map(|(k, s)| k ^ s).collect();
    let server_sig = mac(mac(&salted, b"Server Key").as_ref(), auth.as_bytes());
    Ok(ScramFinal { message: format!("{without_proof},p={}", B64.encode(proof)), server_signature: B64.encode(server_sig) })
}

/// Runs `sql` with text `params` through the extended protocol, and waits for it to finish.
async fn pg_query(io: &mut Io, sql: &str, params: &[&str]) -> Result<(), String> {
    send(io, &[pg_statement(sql, params), pg_msg(b'S', b"")].concat()).await?;
    pg_ready(io).await
}

fn pg_statement(sql: &str, params: &[&str]) -> Vec<u8> {
    let mut parse = format!("\0{sql}\0").into_bytes();
    parse.extend_from_slice(&0i16.to_be_bytes());
    let mut bind = b"\0\0".to_vec();
    bind.extend_from_slice(&0i16.to_be_bytes());
    bind.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        bind.extend_from_slice(&(p.len() as i32).to_be_bytes());
        bind.extend_from_slice(p.as_bytes());
    }
    bind.extend_from_slice(&0i16.to_be_bytes());
    [pg_msg(b'P', &parse), pg_msg(b'B', &bind), pg_msg(b'E', b"\0\0\0\0\0")].concat()
}

async fn pg_ready(io: &mut Io) -> Result<(), String> {
    let mut error = None;
    loop {
        match pg_read(io).await? {
            (b'E', body) => error = error.or(Some(pg_error(&body))),
            (b'Z', _) => return error.map_or(Ok(()), Err),
            _ => {}
        }
    }
}

fn short(out: &mut Vec<u8>, s: &str) {
    out.push(s.len().min(255) as u8);
    out.extend_from_slice(&s.as_bytes()[..s.len().min(255)]);
}

fn long(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_be_bytes());
    out.extend_from_slice(b);
}

fn frame(kind: u8, channel: u16, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&channel.to_be_bytes());
    long(&mut out, payload);
    out.push(0xce);
    out
}

fn method(channel: u16, class: u16, id: u16, args: &[u8]) -> Vec<u8> {
    frame(1, channel, &[&class.to_be_bytes()[..], &id.to_be_bytes(), args].concat())
}

async fn amqp_frame(io: &mut Io) -> Result<(u8, Vec<u8>), String> {
    let kind = io.read_u8().await.ctx("read")?;
    let _channel = io.read_u16().await.ctx("read")?;
    let size = io.read_u32().await.ctx("read")? as usize;
    let payload = exact(io, size).await?;
    if io.read_u8().await.ctx("read")? != 0xce {
        return Err("not an AMQP frame".into());
    }
    Ok((kind, payload))
}

fn amqp_close(args: &[u8]) -> String {
    let code = args.get(..2).map_or(0, |c| u16::from_be_bytes([c[0], c[1]]));
    let len = args.get(2).copied().unwrap_or(0) as usize;
    format!("{code} {}", String::from_utf8_lossy(args.get(3..3 + len).unwrap_or_default()))
}

/// Waits for method `class`.`id`, and returns its arguments; a Close from the server is an error.
async fn amqp_expect(io: &mut Io, class: u16, id: u16) -> Result<Vec<u8>, String> {
    loop {
        let (kind, p) = amqp_frame(io).await?;
        if kind != 1 || p.len() < 4 {
            continue;
        }
        let (c, m) = (u16::from_be_bytes([p[0], p[1]]), u16::from_be_bytes([p[2], p[3]]));
        match (c, m) {
            (10, 50) | (20, 40) => return Err(amqp_close(&p[4..])),
            _ if (c, m) == (class, id) => return Ok(p[4..].to_vec()),
            _ => {}
        }
    }
}

async fn amqp_connect(c: &Common, vhost: &str, exchange: &str, exchange_type: Option<&str>, routing_key: &str) -> Result<Conn, String> {
    let mut io = wrap(c, dial(c).await?, c.tls).await?;
    send(&mut io, b"AMQP\x00\x00\x09\x01").await?;
    amqp_expect(&mut io, 10, 10).await?;
    let mut props = Vec::new();
    short(&mut props, "product");
    props.push(b'S');
    long(&mut props, b"objelith");
    let mut start_ok = Vec::new();
    long(&mut start_ok, &props);
    short(&mut start_ok, "PLAIN");
    long(&mut start_ok, format!("\0{}\0{}", c.user.as_deref().unwrap_or("guest"), c.password.as_deref().unwrap_or("guest")).as_bytes());
    short(&mut start_ok, "en_US");
    send(&mut io, &method(0, 10, 11, &start_ok)).await?;
    let tune = amqp_expect(&mut io, 10, 30).await.map_err(|e| format!("login: {e}"))?;
    let tune = tune.get(..6).ok_or("the broker sent a short Tune")?;
    let channel_max = u16::from_be_bytes([tune[0], tune[1]]);
    let frame_max = match u32::from_be_bytes(tune[2..6].try_into().expect("4 bytes")) {
        0 => 131_072,
        f => f.max(4096), // the least the protocol allows
    };
    // No heartbeats, so an idle connection stays open.
    let tune_ok = [&channel_max.to_be_bytes()[..], &frame_max.to_be_bytes(), &0u16.to_be_bytes()].concat();
    send(&mut io, &method(0, 10, 31, &tune_ok)).await?;
    let mut open = Vec::new();
    short(&mut open, vhost);
    open.extend_from_slice(&[0, 0]);
    send(&mut io, &method(0, 10, 40, &open)).await?;
    amqp_expect(&mut io, 10, 41).await.map_err(|e| format!("vhost {vhost}: {e}"))?;
    send(&mut io, &method(1, 20, 10, &[0])).await?;
    amqp_expect(&mut io, 20, 11).await?;
    send(&mut io, &method(1, 85, 10, &[0])).await?;
    amqp_expect(&mut io, 85, 11).await.map_err(|e| format!("publisher confirms: {e}"))?;
    // A durable exchange of the type given, or with the default exchange a durable queue for
    // the routing key, so records are not dropped for want of one.
    let mut declare = 0u16.to_be_bytes().to_vec();
    let what = match (exchange, exchange_type) {
        ("", _) => {
            short(&mut declare, routing_key);
            declare.push(0b10);
            Some((50, format!("queue {routing_key}")))
        }
        (_, Some(t)) => {
            short(&mut declare, exchange);
            short(&mut declare, t);
            declare.push(0b10);
            Some((40, format!("exchange {exchange}")))
        }
        (_, None) => None,
    };
    if let Some((class, what)) = what {
        long(&mut declare, b"");
        send(&mut io, &method(1, class, 10, &declare)).await?;
        amqp_expect(&mut io, class, 11).await.map_err(|e| format!("declaring {what}: {e}"))?;
    }
    Ok(Conn::Amqp { io, frame_max: frame_max as usize, tag: 0 })
}

fn amqp_publish(out: &mut Vec<u8>, frame_max: usize, exchange: &str, routing_key: &str, record: &[u8]) {
    let mut args = 0u16.to_be_bytes().to_vec();
    short(&mut args, exchange);
    short(&mut args, routing_key);
    // Mandatory: a record no queue takes comes back, instead of vanishing.
    args.push(1);
    out.extend(method(1, 60, 40, &args));
    let mut header = [&60u16.to_be_bytes()[..], &0u16.to_be_bytes(), &(record.len() as u64).to_be_bytes(), &0x9000u16.to_be_bytes()].concat();
    short(&mut header, "application/json");
    header.push(2);
    out.extend(frame(2, 1, &header));
    for chunk in record.chunks(frame_max - 8) {
        out.extend(frame(3, 1, chunk));
    }
}

/// A returned record fails the rest: a return does not say which it was.
async fn amqp_confirms(io: &mut Io, first: u64, n: usize, done: &mut usize) -> Result<(), String> {
    let mut acked = vec![false; n];
    while *done < n {
        let (kind, p) = amqp_frame(io).await?;
        if kind != 1 || p.len() < 4 {
            continue;
        }
        let args = &p[4..];
        match (u16::from_be_bytes([p[0], p[1]]), u16::from_be_bytes([p[2], p[3]])) {
            (60, 50) => return Err(format!("no queue took the record: {}", amqp_close(args))),
            (60, 80) => {
                let tag = args.get(..8).map_or(0, |t| u64::from_be_bytes(t.try_into().expect("8 bytes")));
                let multiple = args.get(8).is_some_and(|b| b & 1 == 1);
                let upto = tag.saturating_sub(first).saturating_add(1).min(n as u64) as usize;
                if tag < first {
                    continue;
                } else if multiple {
                    acked[..upto].fill(true);
                } else {
                    acked[upto - 1] = true;
                }
                while *done < n && acked[*done] {
                    *done += 1;
                }
            }
            (60, 120) => return Err("the broker refused the record".into()),
            (10, 50) | (20, 40) => return Err(amqp_close(args)),
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scram_matches_rfc_7677() {
        let last = scram_final(&SCRAM_SHA_256, "pencil", "rOprNGfwEbeRWgbNEkqO", "n=user,r=rOprNGfwEbeRWgbNEkqO", "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096").unwrap();
        assert_eq!(last.message, "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
        assert_eq!(last.server_signature, "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
        // From Python's hashlib, for the same exchange.
        let last = scram_final(&SCRAM_SHA_512, "pencil", "rOprNGfwEbeRWgbNEkqO", "n=user,r=rOprNGfwEbeRWgbNEkqO", "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096").unwrap();
        assert!(last.message.ends_with(",p=gMGXRcevScNtxZ6/8lQYpGtnsNAc3mGcmNomv+xnoOMw+3R2xNJdMNnzMlTN8PPC6wdp6dybEmDYXYTxwnYPJQ=="), "{}", last.message);
        assert_eq!(last.server_signature, "ZQnYEgWQMFmmsM8aQMF0nDDCy/AgCzkwk8CmMZYcMg0vSVlKDanekLtifDSeVGT4+5ZxXnJq199RVG2rR7N7Zw==");
        for bad in ["r=n,s=W22Z", "r=n,s=W22Z,i=0", "r=n,s=W22Z,i=4000000000", "r=n,s=!,i=1", "s=W22Z,i=1", ""] {
            assert!(scram_final(&SCRAM_SHA_256, "pencil", "n", "n=user,r=n", bad).is_err(), "{bad}");
        }
        assert!(scram_final(&SCRAM_SHA_256, "pencil", "other", "n=user,r=other", "r=rOpr,s=W22Z,i=1").is_err(), "a nonce that does not extend ours");
    }

    #[test]
    fn mqtt_lengths_take_one_to_three_bytes() {
        assert_eq!(&mqtt_packet(0x30, &[0; 127])[..2], [0x30, 127]);
        assert_eq!(&mqtt_packet(0x30, &[0; 128])[..3], [0x30, 0x80, 1]);
        assert_eq!(&mqtt_packet(0x30, &[0; 16_384])[..4], [0x30, 0x80, 0x80, 1]);
    }

    #[test]
    fn brokers_parse_from_settings() {
        let vars: std::collections::BTreeMap<&str, &str> =
            [("OBJELITH_NOTIFY_POSTGRES_ADDRESS_PG", "db:5432"), ("OBJELITH_NOTIFY_POSTGRES_TABLE_PG", "public.events"), ("OBJELITH_NOTIFY_POSTGRES_USERNAME_PG", "app"), ("OBJELITH_NOTIFY_MQTT_ADDRESS_M", "m:1883")].into();
        let get = |n: &str| vars.get(n).map(|v| v.to_string());
        let (arn, b) = Broker::from_vars(&get, "OBJELITH_NOTIFY_POSTGRES_ADDRESS_PG").unwrap().unwrap();
        assert_eq!((arn.as_str(), b.place()), ("arn:objelith:sqs::PG:postgres", "db:5432 table app.public.events".into()), "the database defaults to the user's");
        assert!(Broker::from_vars(&get, "OBJELITH_NOTIFY_MQTT_ADDRESS_M").unwrap().unwrap_err().contains("TOPIC"));
        assert!(Broker::from_vars(&get, "OBJELITH_NOTIFY_NATS_ADDRESS_N").is_none());
    }
}
