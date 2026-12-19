//! A Kafka producer for one partition: what event notifications need of the protocol. It finds
//! the leader of the topic's partition 0, logs in, and sends records in batches that every
//! in-sync replica has before the broker answers.
//!
//! Request versions are fixed: each is understood by every broker from Kafka 1.0 to 4.x, and by
//! Redpanda. Errors are not retried here, except on a connection the broker closed while it was
//! idle: the delivery loop in [`crate::notify`] retries with a backoff, and looks the leader up
//! again.

use std::time::Duration;

use bytes::Buf;
use crc_fast::CrcAlgorithm;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::notify::{Failure, Sink};
use crate::targets::{SCRAM_SHA_256, SCRAM_SHA_512, ScramHash, scram_final};
use crate::tls;

// API keys and the versions spoken.
const PRODUCE: (i16, i16) = (0, 3);
const METADATA: (i16, i16) = (3, 4);
const SASL_HANDSHAKE: (i16, i16) = (17, 1);
const SASL_AUTHENTICATE: (i16, i16) = (36, 0);

const MESSAGE_TOO_LARGE: i16 = 10;
/// Larger answers than a topic's metadata can be are not Kafka's.
const MAX_ANSWER: usize = 16 << 20;

#[derive(Clone)]
pub struct Config {
    pub brokers: Vec<String>,
    pub topic: String,
    pub tls: bool,
    pub sasl: Option<Sasl>,
}

#[derive(Clone)]
pub struct Sasl {
    pub mechanism: Mechanism,
    pub user: String,
    pub password: String,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Mechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl Mechanism {
    pub fn parse(name: &str) -> Option<Mechanism> {
        [Mechanism::Plain, Mechanism::ScramSha256, Mechanism::ScramSha512].into_iter().find(|m| m.name() == name)
    }

    fn name(self) -> &'static str {
        match self {
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    fn scram(self) -> Option<&'static ScramHash> {
        match self {
            Mechanism::Plain => None,
            Mechanism::ScramSha256 => Some(&SCRAM_SHA_256),
            Mechanism::ScramSha512 => Some(&SCRAM_SHA_512),
        }
    }
}

pub struct Kafka {
    config: Config,
    leader: Option<Conn>,
}

/// Why a batch was not stored.
enum Error {
    /// The connection failed: it may have been closed while idle.
    Broken(String),
    /// The broker's error code.
    Answered(i16),
}

impl From<String> for Error {
    fn from(e: String) -> Error {
        Error::Broken(e)
    }
}

impl Kafka {
    pub fn new(config: Config) -> Kafka {
        Kafka { config, leader: None }
    }

    async fn produce(&mut self, records: &[Vec<u8>]) -> Result<(), Error> {
        let batch = batch(records, crate::s3::unix_ms());
        loop {
            let reused = self.leader.is_some();
            let mut conn = match self.leader.take() {
                Some(c) => c,
                None => find_leader(&self.config).await?,
            };
            match conn.produce(&self.config.topic, &batch).await {
                Err(Error::Broken(_)) if reused => {}
                r => {
                    // After an error the partition may have another leader.
                    if matches!(r, Ok(()) | Err(Error::Answered(MESSAGE_TOO_LARGE))) {
                        self.leader = Some(conn);
                    }
                    return r;
                }
            }
        }
    }
}

impl Sink for Kafka {
    async fn send(&mut self, record: Vec<u8>) -> Result<(), Failure> {
        self.send_many(vec![record]).await.1.map_or(Ok(()), Err)
    }

    /// Sends the records as one batch, which the broker stores whole or not at all; as smaller
    /// ones where the broker's limit on a batch asks for it.
    async fn send_many(&mut self, records: Vec<Vec<u8>>) -> (usize, Option<Failure>) {
        let (mut sent, mut size) = (0, records.len());
        while sent < records.len() {
            let next = &records[sent..records.len().min(sent + size)];
            match tokio::time::timeout(Duration::from_secs(15), self.produce(next)).await {
                Ok(Ok(())) => sent += next.len(),
                Ok(Err(Error::Answered(MESSAGE_TOO_LARGE))) if next.len() > 1 => size = next.len() / 2,
                Ok(Err(Error::Answered(code))) => return (sent, Some(Failure::Down(describe(code)))),
                Ok(Err(Error::Broken(e))) => return (sent, Some(Failure::Down(e))),
                Err(_) => {
                    self.leader = None;
                    return (sent, Some(Failure::Down("no answer within 15 s".into())));
                }
            }
        }
        (sent, None)
    }
}

/// Connects to the leader of partition 0, as the first broker to answer names it.
async fn find_leader(config: &Config) -> Result<Conn, String> {
    let mut errors = Vec::new();
    for broker in &config.brokers {
        let ask = async {
            let mut conn = Conn::open(config, broker).await?;
            let leader = conn.leader(&config.topic).await?;
            if leader == *broker { Ok(conn) } else { Conn::open(config, &leader).await }
        };
        match tokio::time::timeout(Duration::from_secs(5), ask).await {
            Ok(Ok(conn)) => return Ok(conn),
            Ok(Err(e)) => errors.push(format!("{broker}: {e}")),
            Err(_) => errors.push(format!("{broker}: no answer within 5 s")),
        }
    }
    Err(errors.join("; "))
}

fn describe(code: i16) -> String {
    let name = match code {
        3 => "the topic or its partition 0 does not exist",
        5 | 6 => "the partition has no leader, or a new one",
        7 => "the in-sync replicas did not answer in time",
        MESSAGE_TOO_LARGE => "the record is larger than the topic takes",
        19 | 20 => "too few replicas are in sync",
        29 => "the user may not write to the topic",
        33 => "the broker does not offer this SASL mechanism",
        35 => "the broker does not speak this version of the protocol",
        58 => "SASL authentication failed",
        _ => return format!("Kafka error {code}"),
    };
    format!("{name} (Kafka error {code})")
}

struct Conn {
    io: Box<dyn tls::Io>,
    /// The number the next request carries, and its answer repeats.
    next: i32,
}

impl Conn {
    async fn open(config: &Config, broker: &str) -> Result<Conn, String> {
        let (host, port) = broker.rsplit_once(':').and_then(|(h, p)| Some((h.trim_matches(['[', ']']), p.parse().ok()?))).ok_or("expected host:port")?;
        let io = tls::connect(host, port, config.tls).await.map_err(|e| e.to_string())?;
        let mut conn = Conn { io, next: 0 };
        if let Some(sasl) = &config.sasl {
            conn.login(sasl).await?;
        }
        Ok(conn)
    }

    async fn call(&mut self, (api, version): (i16, i16), body: &[u8]) -> Result<Answer, String> {
        let id = self.next;
        self.next = id.wrapping_add(1);
        let mut msg = Vec::with_capacity(body.len() + 32);
        msg.extend_from_slice(&[0; 4]);
        msg.extend_from_slice(&api.to_be_bytes());
        msg.extend_from_slice(&version.to_be_bytes());
        msg.extend_from_slice(&id.to_be_bytes());
        put_str(&mut msg, "objelith");
        msg.extend_from_slice(body);
        let len = (msg.len() - 4) as i32;
        msg[..4].copy_from_slice(&len.to_be_bytes());
        let io = async {
            self.io.write_all(&msg).await?;
            self.io.flush().await?;
            let len = self.io.read_u32().await? as usize;
            if len > MAX_ANSWER {
                return Err(std::io::Error::other(format!("an answer of {len} bytes: not a Kafka broker?")));
            }
            let mut answer = vec![0; len];
            self.io.read_exact(&mut answer).await?;
            Ok(answer)
        };
        let mut answer = Answer(io.await.map_err(|e| e.to_string())?.into());
        if answer.i32()? != id {
            return Err("the broker answered another request".into());
        }
        Ok(answer)
    }

    async fn login(&mut self, sasl: &Sasl) -> Result<(), String> {
        let mut body = Vec::new();
        put_str(&mut body, sasl.mechanism.name());
        match self.call(SASL_HANDSHAKE, &body).await?.i16()? {
            0 => {}
            code => return Err(describe(code)),
        }
        let Some(hash) = sasl.mechanism.scram() else {
            return self.authenticate(format!("\0{}\0{}", sasl.user, sasl.password).as_bytes()).await.map(drop);
        };
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let first = format!("n={},r={nonce}", sasl.user.replace('=', "=3D").replace(',', "=2C"));
        let server_first = self.authenticate(format!("n,,{first}").as_bytes()).await?;
        let (last, signature) = scram_final(hash, &sasl.password, &nonce, &first, &server_first)?;
        if self.authenticate(last.as_bytes()).await? != format!("v={signature}") {
            return Err("the broker did not prove it knows the password".into());
        }
        Ok(())
    }

    /// One step of the login; the broker's answer to it.
    async fn authenticate(&mut self, data: &[u8]) -> Result<String, String> {
        let mut body = Vec::new();
        put_bytes(&mut body, data);
        let mut a = self.call(SASL_AUTHENTICATE, &body).await?;
        let (code, message) = (a.i16()?, a.str()?);
        match code {
            0 => String::from_utf8(a.bytes()?.to_vec()).map_err(|_| "SASL: the broker's answer is not text".into()),
            code => Err(format!("{}: {message}", describe(code))),
        }
    }

    /// The `host:port` of the leader of the topic's partition 0.
    async fn leader(&mut self, topic: &str) -> Result<String, String> {
        let mut body = 1i32.to_be_bytes().to_vec();
        put_str(&mut body, topic);
        body.push(1); // Create the topic, if the broker does that.
        let a = self.call(METADATA, &body).await?;
        leader_of(a)?.map_err(describe)
    }

    async fn produce(&mut self, topic: &str, batch: &[u8]) -> Result<(), Error> {
        let mut body = Vec::with_capacity(batch.len() + topic.len() + 32);
        body.extend_from_slice(&(-1i16).to_be_bytes()); // no transaction
        body.extend_from_slice(&(-1i16).to_be_bytes()); // every in-sync replica acknowledges
        body.extend_from_slice(&30_000i32.to_be_bytes());
        body.extend_from_slice(&1i32.to_be_bytes());
        put_str(&mut body, topic);
        body.extend_from_slice(&1i32.to_be_bytes());
        body.extend_from_slice(&0i32.to_be_bytes()); // partition 0
        put_bytes(&mut body, batch);
        stored(self.call(PRODUCE, &body).await?)
    }
}

/// Whether the answer to a batch is that partition 0 stored it.
fn stored(mut a: Answer) -> Result<(), Error> {
    if a.i32()? != 1 {
        return Err(Error::Broken("the broker's answer is not about the topic".into()));
    }
    a.str()?;
    if (a.i32()?, a.i32()?) != (1, 0) {
        return Err(Error::Broken("the broker's answer is not about partition 0".into()));
    }
    match a.i16()? {
        0 => Ok(()),
        code => Err(Error::Answered(code)),
    }
}

/// For fuzzing: whether a broker's answer of this kind is a good one.
#[cfg(any(test, fuzzing))]
pub fn accepts(kind: u8, answer: &[u8]) -> bool {
    let a = Answer(bytes::Bytes::copy_from_slice(answer));
    match kind {
        0 => leader_of(a).is_ok_and(|l| l.is_ok()),
        1 => stored(a).is_ok(),
        _ => std::str::from_utf8(answer).is_ok_and(|s| scram_final(&SCRAM_SHA_256, "password", "nonce", "n=user,r=nonce", s).is_ok()),
    }
}

/// Partition 0's leader in an answer about one topic, or the broker's error code.
fn leader_of(mut a: Answer) -> Result<Result<String, i16>, String> {
    a.i32()?; // throttled for
    let mut brokers = Vec::new();
    for _ in 0..a.i32()? {
        brokers.push((a.i32()?, a.str()?, a.i32()?));
        a.str()?; // rack
    }
    a.str()?; // cluster id
    a.i32()?; // controller
    if a.i32()? != 1 {
        return Err("the broker's answer is not about the topic".into());
    }
    let code = a.i16()?;
    a.str()?;
    a.take(1)?; // whether it is internal
    if code != 0 {
        return Ok(Err(code));
    }
    for _ in 0..a.i32()? {
        let (code, index, leader) = (a.i16()?, a.i32()?, a.i32()?);
        for _ in 0..2 {
            let n = a.len()?; // replicas, then those in sync
            a.take(n.saturating_mul(4))?;
        }
        if index == 0 {
            return Ok(match brokers.iter().find(|b| b.0 == leader) {
                Some((_, host, port)) => Ok(format!("{host}:{port}")),
                None => Err(if code == 0 { 5 } else { code }),
            });
        }
    }
    Ok(Err(3))
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
    out.extend_from_slice(b);
}

/// A zigzag varint, as records hold their numbers.
fn put_varint(out: &mut Vec<u8>, n: i64) {
    let mut n = (n << 1 ^ n >> 63) as u64;
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// A record batch (format 2) of values without keys or headers, all stamped `now`.
fn batch(records: &[Vec<u8>], now: i64) -> Vec<u8> {
    let count = records.len() as i32;
    let mut out = Vec::with_capacity(64 + records.iter().map(|r| r.len() + 24).sum::<usize>());
    out.extend_from_slice(&0i64.to_be_bytes()); // base offset
    out.extend_from_slice(&[0; 4]); // length of what follows, set below
    out.extend_from_slice(&(-1i32).to_be_bytes()); // leader epoch
    out.push(2);
    out.extend_from_slice(&[0; 4]); // CRC of what follows, set below
    out.extend_from_slice(&0i16.to_be_bytes()); // uncompressed
    out.extend_from_slice(&(count - 1).to_be_bytes());
    out.extend_from_slice(&now.to_be_bytes());
    out.extend_from_slice(&now.to_be_bytes());
    out.extend_from_slice(&[0xff; 8 + 2 + 4]); // no producer id, epoch or sequence
    out.extend_from_slice(&count.to_be_bytes());
    let mut head = Vec::with_capacity(16);
    for (i, value) in records.iter().enumerate() {
        head.clear();
        head.extend_from_slice(&[0, 0]); // attributes, and the time since `now`
        put_varint(&mut head, i as i64);
        put_varint(&mut head, -1); // no key
        put_varint(&mut head, value.len() as i64);
        put_varint(&mut out, (head.len() + value.len() + 1) as i64);
        out.extend_from_slice(&head);
        out.extend_from_slice(value);
        out.push(0); // no headers
    }
    let len = (out.len() - 12) as i32;
    out[8..12].copy_from_slice(&len.to_be_bytes());
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &out[21..]) as u32;
    out[17..21].copy_from_slice(&crc.to_be_bytes());
    out
}

/// What is left to read of a broker's answer.
struct Answer(bytes::Bytes);

impl Answer {
    fn take(&mut self, n: usize) -> Result<bytes::Bytes, String> {
        if n > self.0.len() {
            return Err("the broker's answer is cut short".into());
        }
        Ok(self.0.split_to(n))
    }

    fn i16(&mut self) -> Result<i16, String> {
        Ok(self.take(2)?.get_i16())
    }

    fn i32(&mut self) -> Result<i32, String> {
        Ok(self.take(4)?.get_i32())
    }

    /// A length; null counts as 0.
    fn len(&mut self) -> Result<usize, String> {
        Ok(self.i32()?.max(0) as usize)
    }

    /// Null counts as empty.
    fn str(&mut self) -> Result<String, String> {
        let n = self.i16()?.max(0) as usize;
        Ok(String::from_utf8_lossy(&self.take(n)?).into_owned())
    }

    fn bytes(&mut self) -> Result<bytes::Bytes, String> {
        let n = self.len()?;
        self.take(n)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    /// A batch's records, read as a broker reads them, all checks included.
    fn unbatch(b: &[u8]) -> Vec<Vec<u8>> {
        fn varint(b: &mut &[u8]) -> i64 {
            let (mut n, mut shift) = (0u64, 0);
            loop {
                let byte = b[0];
                *b = &b[1..];
                n |= u64::from(byte & 0x7f) << shift;
                shift += 7;
                if byte & 0x80 == 0 {
                    return (n >> 1) as i64 ^ -((n & 1) as i64);
                }
            }
        }
        let int = |at: usize| i32::from_be_bytes(b[at..at + 4].try_into().unwrap());
        assert_eq!((b[..8].to_vec(), int(8) as usize, b[16]), (vec![0; 8], b.len() - 12, 2));
        assert_eq!(int(17) as u32, crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &b[21..]) as u32);
        assert_eq!((b[21..23].to_vec(), int(23) + 1), (vec![0; 2], int(57)));
        assert_eq!(b[27..35], b[35..43], "every record has the batch's time");
        let (mut rest, mut out) = (&b[61..], Vec::new());
        while !rest.is_empty() {
            let len = varint(&mut rest) as usize;
            let mut record = &rest[..len];
            rest = &rest[len..];
            assert_eq!(record[..2], [0, 0]);
            record = &record[2..];
            assert_eq!((varint(&mut record), varint(&mut record)), (out.len() as i64, -1));
            let n = varint(&mut record) as usize;
            assert_eq!((record.len(), record[n]), (n + 1, 0));
            out.push(record[..n].to_vec());
        }
        assert_eq!(out.len(), int(57) as usize);
        out
    }

    #[test]
    fn fuzz_batches() {
        crate::fuzz::run("fuzz_batches", 200, |rng| {
            let records: Vec<Vec<u8>> = (0..1 + rng.below(130)).map(|_| {
                let max = if rng.chance(20) { 100_000 } else { 300 };
                rng.data(max)
            }).collect();
            assert_eq!(unbatch(&batch(&records, rng.next() as i64)), records);
        });
    }

    /// A broker that leads partition 0 of any topic. `code` answers a batch of so many records;
    /// None closes the connection instead.
    struct Broker {
        address: String,
        /// The batches it stored, and the users who logged in.
        stored: Arc<Mutex<Vec<Vec<Vec<u8>>>>>,
        logins: Arc<Mutex<Vec<String>>>,
    }

    async fn broker(code: impl Fn(usize) -> Option<i16> + Send + Sync + 'static) -> Broker {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let b = Broker { address: format!("127.0.0.1:{port}"), stored: Arc::default(), logins: Arc::default() };
        let (stored, logins, code) = (b.stored.clone(), b.logins.clone(), Arc::new(code));
        tokio::spawn(async move {
            while let Ok((io, _)) = listener.accept().await {
                tokio::spawn(answer(io, port, stored.clone(), logins.clone(), code.clone()));
            }
        });
        b
    }

    async fn answer(mut io: TcpStream, port: u16, stored: Arc<Mutex<Vec<Vec<Vec<u8>>>>>, logins: Arc<Mutex<Vec<String>>>, code: Arc<impl Fn(usize) -> Option<i16>>) {
        while let Ok(len) = io.read_u32().await {
            let mut msg = vec![0; len as usize];
            io.read_exact(&mut msg).await.unwrap();
            let mut q = Answer(msg.into());
            let (api, id) = ((q.i16().unwrap(), q.i16().unwrap()), q.i32().unwrap());
            assert_eq!(q.str().unwrap(), "objelith");
            let mut a = id.to_be_bytes().to_vec();
            match api {
                SASL_HANDSHAKE => a.extend_from_slice(&if q.str().unwrap() == "PLAIN" { 0i16 } else { 33 }.to_be_bytes()),
                SASL_AUTHENTICATE => {
                    let login = String::from_utf8(q.bytes().unwrap().to_vec()).unwrap();
                    let good = login.ends_with("\0right");
                    a.extend_from_slice(&if good { 0i16 } else { 58 }.to_be_bytes());
                    put_str(&mut a, if good { "" } else { "Invalid username or password" });
                    put_bytes(&mut a, b"");
                    logins.lock().unwrap().push(login);
                }
                METADATA => {
                    assert_eq!((q.i32().unwrap(), q.str().unwrap().as_str(), q.0.len()), (1, "t", 1));
                    a.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 9]);
                    put_str(&mut a, "127.0.0.1");
                    a.extend_from_slice(&i32::from(port).to_be_bytes());
                    a.extend_from_slice(&[0xff; 4]); // no rack, no cluster id
                    a.extend_from_slice(&[0, 0, 0, 9, 0, 0, 0, 1, 0, 0]);
                    put_str(&mut a, "t");
                    a.extend_from_slice(&[0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0]);
                }
                PRODUCE => {
                    assert_eq!((q.i16().unwrap(), q.i16().unwrap(), q.i32().unwrap()), (-1, -1, 30_000));
                    assert_eq!((q.i32().unwrap(), q.str().unwrap().as_str(), q.i32().unwrap(), q.i32().unwrap()), (1, "t", 1, 0));
                    let records = unbatch(&q.bytes().unwrap());
                    let Some(code) = code(records.len()) else { return };
                    if code == 0 {
                        stored.lock().unwrap().push(records);
                    }
                    a.extend_from_slice(&1i32.to_be_bytes());
                    put_str(&mut a, "t");
                    a.extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 0]);
                    a.extend_from_slice(&code.to_be_bytes());
                    a.extend_from_slice(&[0; 20]);
                }
                other => panic!("request {other:?}"),
            }
            io.write_all(&(a.len() as u32).to_be_bytes()).await.unwrap();
            io.write_all(&a).await.unwrap();
        }
    }

    fn sink(brokers: &[&str], sasl: Option<Sasl>) -> Kafka {
        Kafka::new(Config { brokers: brokers.iter().map(|b| b.to_string()).collect(), topic: "t".into(), tls: false, sasl })
    }

    fn records(n: usize) -> Vec<Vec<u8>> {
        (0..n).map(|i| format!("record {i}").into_bytes()).collect()
    }

    #[tokio::test]
    async fn records_go_as_one_batch_past_a_broker_that_is_down() {
        let b = broker(|_| Some(0)).await;
        let mut k = sink(&["127.0.0.1:1", "no-port", &b.address], None);
        let (sent, failure) = k.send_many(records(64)).await;
        assert!((sent, failure.is_none()) == (64, true));
        assert_eq!(*b.stored.lock().unwrap(), [records(64)]);
        let Some(e) = sink(&["127.0.0.1:1", "no-port"], None).send_many(records(1)).await.1 else { panic!("sent to no broker") };
        assert!(e.to_string().contains("127.0.0.1:1: ") && e.to_string().contains("no-port: expected host:port"), "{e}");
    }

    #[tokio::test]
    async fn batches_shrink_to_what_the_broker_takes() {
        let b = broker(|n| Some(if n > 3 { MESSAGE_TOO_LARGE } else { 0 })).await;
        assert!(sink(&[&b.address], None).send_many(records(10)).await.1.is_none());
        let stored = b.stored.lock().unwrap().clone();
        assert!(stored.iter().all(|s| s.len() <= 3));
        assert_eq!(stored.concat(), records(10), "in order, each once");
        let none = broker(|_| Some(MESSAGE_TOO_LARGE)).await;
        let (sent, failure) = sink(&[&none.address], None).send_many(records(5)).await;
        assert!(sent == 0 && failure.unwrap().to_string().contains("larger than the topic takes"));
    }

    #[tokio::test]
    async fn a_refusal_says_why_and_keeps_what_was_sent() {
        let answers = std::sync::atomic::AtomicUsize::new(0);
        // Too large as one, then the first half stored and the second refused.
        let b = broker(move |_| Some([MESSAGE_TOO_LARGE, 0, 29][answers.fetch_add(1, std::sync::atomic::Ordering::SeqCst).min(2)])).await;
        let (sent, failure) = sink(&[&b.address], None).send_many(records(4)).await;
        assert!(sent == 2 && matches!(failure, Some(Failure::Down(e)) if e.contains("may not write")));
        assert_eq!(*b.stored.lock().unwrap(), [records(2)]);
    }

    #[tokio::test]
    async fn a_connection_closed_while_idle_is_replaced_but_not_for_ever() {
        let answers = std::sync::atomic::AtomicUsize::new(0);
        let b = broker(move |_| (answers.fetch_add(1, std::sync::atomic::Ordering::SeqCst) != 1).then_some(0)).await;
        let mut k = sink(&[&b.address], None);
        assert!(k.send(b"first".to_vec()).await.is_ok());
        assert!(k.send(b"second".to_vec()).await.is_ok(), "sent again on a new connection");
        assert_eq!(b.stored.lock().unwrap().concat(), [b"first".to_vec(), b"second".to_vec()]);
        let closes = broker(|_| None).await;
        assert!(matches!(sink(&[&closes.address], None).send(b"x".to_vec()).await, Err(Failure::Down(_))));
    }

    #[tokio::test]
    async fn logins() {
        let b = broker(|_| Some(0)).await;
        let login = |mechanism, password: &str| sink(&[&b.address], Some(Sasl { mechanism, user: "alice".into(), password: password.into() }));
        assert!(login(Mechanism::Plain, "right").send(b"x".to_vec()).await.is_ok());
        assert_eq!(b.logins.lock().unwrap()[0], "\0alice\0right");
        let refused = login(Mechanism::Plain, "wrong").send(b"x".to_vec()).await.unwrap_err().to_string();
        assert!(refused.contains("SASL authentication failed (Kafka error 58): Invalid username or password"), "{refused}");
        let refused = login(Mechanism::ScramSha512, "right").send(b"x".to_vec()).await.unwrap_err().to_string();
        assert!(refused.contains("does not offer this SASL mechanism"), "{refused}");
    }

    #[test]
    fn varints_are_zigzag() {
        let v = |n| {
            let mut out = Vec::new();
            put_varint(&mut out, n);
            out
        };
        assert_eq!((v(0), v(-1), v(1), v(-64), v(64), v(300)), (vec![0], vec![1], vec![2], vec![127], vec![0x80, 1], vec![0xd8, 4]));
    }

    #[test]
    fn a_batch_frames_its_records() {
        let b = batch(&[b"one".to_vec(), vec![b'x'; 100]], 1_700_000_000_000);
        assert_eq!(i32::from_be_bytes(b[8..12].try_into().unwrap()) as usize, b.len() - 12);
        assert_eq!(b[16], 2);
        assert_eq!(u32::from_be_bytes(b[17..21].try_into().unwrap()), crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &b[21..]) as u32);
        assert_eq!(b[57..61], 2i32.to_be_bytes());
        assert_eq!(b[61..71], [18, 0, 0, 0, 1, 6, b'o', b'n', b'e', 0]);
        assert_eq!(b[71..78], [0xd6, 1, 0, 0, 2, 1, 0xc8]);
    }

    #[test]
    fn the_leader_is_read_from_the_metadata_and_cut_answers_are_errors() {
        let answer = |topic_error: i16, leader: i32| {
            let mut a = vec![0; 4];
            a.extend_from_slice(&2i32.to_be_bytes());
            for (id, host) in [(1i32, "a"), (2, "b.example")] {
                a.extend_from_slice(&id.to_be_bytes());
                put_str(&mut a, host);
                a.extend_from_slice(&9092i32.to_be_bytes());
                a.extend_from_slice(&(-1i16).to_be_bytes());
            }
            put_str(&mut a, "cluster");
            a.extend_from_slice(&1i32.to_be_bytes());
            a.extend_from_slice(&1i32.to_be_bytes());
            a.extend_from_slice(&topic_error.to_be_bytes());
            put_str(&mut a, "t");
            a.push(0);
            a.extend_from_slice(&1i32.to_be_bytes());
            a.extend_from_slice(&0i16.to_be_bytes());
            a.extend_from_slice(&0i32.to_be_bytes());
            a.extend_from_slice(&leader.to_be_bytes());
            for _ in 0..2 {
                a.extend_from_slice(&1i32.to_be_bytes());
                a.extend_from_slice(&leader.to_be_bytes());
            }
            a
        };
        let read = |a: &[u8]| leader_of(Answer(bytes::Bytes::copy_from_slice(a)));
        assert_eq!(read(&answer(0, 2)), Ok(Ok("b.example:9092".into())));
        assert_eq!(read(&answer(0, -1)), Ok(Err(5)));
        assert_eq!(read(&answer(3, 2)), Ok(Err(3)));
        let whole = answer(0, 2);
        for n in 0..whole.len() {
            assert!(read(&whole[..n]).is_err(), "{n} bytes");
        }
    }
}
