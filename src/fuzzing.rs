//! Entry points for fuzzing what objelith parses from outside. `cargo fuzz` runs them (fuzz/),
//! and so does `fuzz_parsers` below, on mutations of the inputs in fuzz/seeds/. None may panic or
//! hang, whatever the input. Each says whether the input was accepted, so the seeds can be
//! checked to be valid.

use std::{
    collections::VecDeque,
    pin::Pin,
    sync::LazyLock,
    task::{Context, Poll},
};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{HeaderMap, body::Frame};

use crate::{compress, s3, targets};

/// Configuration documents, each parsed by every XML parser; `parser` names the one that
/// accepted it, or any.
pub fn xml(data: &[u8], parser: Option<&str>) -> bool {
    let Ok(s) = std::str::from_utf8(data) else { return false };
    static CONFIGURED: LazyLock<(crate::notify::Targets, crate::replicate::Remotes)> = LazyLock::new(|| {
        let vars: crate::settings::Vars = [
            ("OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_1", "http://h/"),
            ("OBJELITH_REMOTE_ENDPOINT_R1", "http://h:1"),
            ("OBJELITH_REMOTE_ACCESS_KEY_R1", "a"),
            ("OBJELITH_REMOTE_SECRET_KEY_R1", "s"),
            ("OBJELITH_TIER_COLD", "arn:objelith:s3::R1:cold"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        (crate::notify::Targets::from_vars(&vars).expect("a webhook"), crate::replicate::Remotes::from_vars(&vars).expect("a remote"))
    });
    let (targets, remotes) = &*CONFIGURED;
    let deleted = || s3::xml_tags(s, "Object").iter().map(|o| s3::xml_tags(o, "Key").first().map(|k| s3::xml_unescape(k))).all(|k| matches!(k, Some(Ok(_))));
    let parsers: [(&str, &dyn Fn() -> bool); 15] = [
        ("website", &|| crate::website::parse(s).is_ok()),
        ("cors", &|| crate::cors::parse(s).is_ok()),
        ("acl", &|| crate::access::parse(s).is_ok()),
        ("public-access-block", &|| crate::policy::PublicBlock::parse(s).is_ok()),
        ("lifecycle", &|| crate::lifecycle::parse(s, || "id".into(), &remotes.tiers).is_ok()),
        ("notification", &|| crate::notify::parse(s, targets, || "id".into()).is_ok()),
        ("replication", &|| crate::replicate::parse(s, remotes).is_ok()),
        ("inventory", &|| crate::inventory::parse(s, "id").is_ok()),
        ("logging", &|| crate::logging::parse(s, 0).is_ok()),
        ("tagging", &|| s3::parse_tagging(s, 10).is_ok()),
        ("encryption", &|| s3::parse_encryption(s).is_ok()),
        ("select", &|| crate::select::parse_request(s).is_ok()),
        ("ownership", &|| crate::store::Ownership::parse(s).is_ok()),
        ("complete-multipart", &|| s3::chosen_parts(s, |_| None).is_ok()),
        ("delete-objects", &deleted),
    ];
    let mut accepted = false;
    for (name, parse) in parsers {
        let ok = parse();
        accepted |= ok && parser.is_none_or(|p| p == name);
    }
    accepted
}

/// A bucket policy and an identity policy.
pub fn policy(data: &[u8]) -> bool {
    let Ok(s) = std::str::from_utf8(data) else { return false };
    let bucket = crate::policy::parse(s, "bucket").is_ok();
    crate::policy::parse_new_identity(s).is_ok() || bucket
}

/// A Range header against an object of the size in the first 8 bytes. A range it gives lies
/// inside the object.
pub fn range(data: &[u8]) -> bool {
    let Some((size, rest)) = data.split_first_chunk::<8>() else { return false };
    let size = u64::from_le_bytes(*size);
    let Ok(s) = std::str::from_utf8(rest) else { return false };
    match s3::parse_range(s, size) {
        Ok(Some((start, end))) => {
            assert!(start < end && end <= size, "{s:?} on {size} bytes gave {start}..{end}");
            true
        }
        _ => false,
    }
}

/// A browser POST upload: its Content-Type on the first line, then the body.
pub fn post(data: &[u8]) -> bool {
    let Some(nl) = data.iter().position(|&b| b == b'\n') else { return false };
    let Ok(content_type) = std::str::from_utf8(&data[..nl]) else { return false };
    crate::post::parse(content_type, Bytes::copy_from_slice(&data[nl + 1..])).is_ok()
}

/// An S3 Select expression.
pub fn sql(data: &[u8]) -> bool {
    std::str::from_utf8(data).is_ok_and(|s| crate::select::parse_sql(s).is_ok())
}

/// A query string.
pub fn query(data: &[u8]) -> bool {
    std::str::from_utf8(data).is_ok_and(|s| !crate::auth::decode_query(s).is_empty())
}

/// An unsigned aws-chunked upload with a CRC32 trailer, in frames of the size the first byte
/// gives. The bytes it yields are no more than it was sent.
pub fn chunked(data: &[u8]) -> bool {
    let Some((&size, body)) = data.split_first() else { return false };
    let frames: VecDeque<Bytes> = body.chunks(usize::from(size).max(1)).map(Bytes::copy_from_slice).collect();
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-trailer", "x-amz-checksum-crc32".parse().expect("a header value"));
    let Ok(mut payload) = crate::auth::Payload::new(InMemory(frames).map_err(|never| match never {}).boxed_unsync(), crate::auth::Mode::UnsignedTrailer, &headers) else { return false };
    static RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| tokio::runtime::Builder::new_current_thread().enable_time().build().expect("a runtime"));
    RT.block_on(async {
        let mut got = 0;
        loop {
            match payload.next().await {
                Ok(Some(b)) => got += b.len(),
                Ok(None) => {
                    assert!(got <= body.len(), "{got} bytes out of a body of {}", body.len());
                    return true;
                }
                Err(_) => return false,
            }
        }
    })
}

const SHORT_FRAME: usize = 3032;

/// A compressed blob's frame table and frames.
pub fn frames(data: &[u8]) -> bool {
    let read = |at: u64, n: usize| match data.get(at as usize..(at as usize).saturating_add(n)) {
        Some(b) => Ok(Bytes::copy_from_slice(b)),
        None => Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "past the end")),
    };
    let Ok(frames) = compress::Frames::load(data.len() as u64, read) else { return false };
    // Each frame as a whole one and as a short last one, whatever became of those before it.
    (0..frames.count()).flat_map(|i| [compress::FRAME, SHORT_FRAME].map(|plain| frames.frame(i, plain, read).is_ok())).filter(|ok| *ok).count() > 0
}

/// A stored or sent record of each kind.
pub fn records(data: &[u8]) -> bool {
    use crate::codec::decode;
    [
        decode::<crate::store::ObjectMeta>(data).is_ok(),
        decode::<crate::store::Op>(data).is_ok(),
        decode::<crate::raft::Entry>(data).is_ok(),
        decode::<crate::raft::Msg>(data).is_ok(),
        decode::<crate::batch::Job>(data).is_ok(),
        decode::<crate::replicate::Job>(data).is_ok(),
    ]
    .contains(&true)
}

/// A Parquet file, read as S3 Select reads one.
pub fn parquet(data: &[u8]) -> bool {
    let read = || -> Result<(), crate::parquet::Error> {
        let size = data.len() as u64;
        let len = crate::parquet::footer_len(data.get(data.len().saturating_sub(8)..).unwrap_or_default())?;
        let start = usize::try_from(size.checked_sub(8 + len).ok_or(crate::parquet::Error::Invalid("short".into()))?).expect("within data");
        let file = crate::parquet::footer(&data[start..data.len() - 8], size)?;
        for g in 0..file.groups() {
            file.group(g, data, 0)?.rows().for_each(drop);
        }
        Ok(())
    };
    read().is_ok()
}

pub fn hex(data: &[u8]) -> bool {
    let Ok(s) = std::str::from_utf8(data) else { return false };
    let decoded = crate::hex::decode(s);
    assert_eq!(decoded.is_some(), s.len() % 2 == 0 && s.bytes().all(|b| b.is_ascii_hexdigit()), "{s:?}");
    decoded.is_some_and(|d| {
        assert_eq!(crate::hex::encode(d), s.to_ascii_lowercase());
        true
    })
}

/// What a Kafka broker answers. The first byte says to what.
pub fn kafka(data: &[u8]) -> bool {
    let Some((kind, answer)) = data.split_first() else { return false };
    let bytes = Bytes::copy_from_slice(answer);
    match kind {
        0 => crate::kafka::names_leader(bytes),
        1 => crate::kafka::says_stored(bytes),
        _ => std::str::from_utf8(answer).is_ok_and(|s| targets::scram_final(&targets::SCRAM_SHA_256, "password", "nonce", "n=user,r=nonce", s).is_ok()),
    }
}

pub fn elf(data: &[u8]) -> bool {
    crate::profile::symbols(data).is_some_and(|s| !s.is_empty())
}

/// The server keeps its files from one input to the next.
#[cfg(fuzzing)]
pub fn sftp(data: &[u8]) -> bool {
    use crate::sftp::harness;
    static SERVER: LazyLock<(tokio::runtime::Runtime, std::sync::Arc<s3::State>)> = LazyLock::new(|| {
        let dir = std::env::temp_dir().join("objelith-fuzz-sftp");
        let _ = std::fs::remove_dir_all(&dir);
        (tokio::runtime::Runtime::new().expect("a runtime"), harness::server(&dir))
    });
    let (rt, st) = &*SERVER;
    !rt.block_on(harness::session(st, data)).is_empty()
}

struct InMemory(VecDeque<Bytes>);

impl hyper::body::Body for InMemory {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, std::convert::Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|b| Ok(Frame::data(b))))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{fs, path::Path};

    use super::*;

    type Target = fn(&[u8]) -> bool;
    /// All but `sftp`, which needs a server: see `sftp::tests`.
    const TARGETS: [(&str, Target); 12] = [
        ("xml", |d| xml(d, None)),
        ("policy", policy),
        ("range", range),
        ("post", post),
        ("sql", sql),
        ("query", query),
        ("chunked", chunked),
        ("frames", frames),
        ("parquet", parquet),
        ("hex", hex),
        ("kafka", kafka),
        ("elf", elf),
    ];

    /// fuzz/seeds/<target>/*: (file stem, bytes).
    pub(crate) fn seeds(target: &str) -> Vec<(String, Vec<u8>)> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds").join(target);
        let mut out: Vec<_> = fs::read_dir(&dir).map(|d| d.map(|e| e.unwrap().path()).collect::<Vec<_>>()).unwrap_or_default().into_iter().map(|p| (p.file_stem().unwrap().to_string_lossy().into_owned(), fs::read(&p).unwrap())).collect();
        out.sort();
        out
    }

    #[test]
    fn seeds_are_accepted() {
        for (target, run) in TARGETS {
            let seeds = seeds(target);
            assert!(!seeds.is_empty() || target == "frames", "no seeds for {target}");
            for (name, data) in seeds {
                let ok = if target == "xml" { xml(&data, Some(&name)) } else { run(&data) };
                assert!(ok, "fuzz/seeds/{target}/{name} is not accepted");
            }
        }
    }

    /// Mutations of the seeds, and of valid records and compressed blobs, through every
    /// target.
    #[test]
    fn fuzz_parsers() {
        let mut corpus: Vec<(Target, Vec<Vec<u8>>)> = TARGETS.iter().map(|&(t, run)| (run, seeds(t).into_iter().map(|s| s.1).collect())).collect();
        let (mut c, mut blob) = (compress::Compressor::default(), Vec::new());
        c.push(&[7; SHORT_FRAME - 32], &mut blob);
        c.push(b"text that does not compress well", &mut blob);
        c.finish(&mut blob);
        assert!(frames(&blob));
        corpus.push((frames, vec![blob]));
        let meta = crate::store::ObjectMeta::new(1, vec![]);
        corpus.push((records, vec![crate::codec::encode(&meta)]));
        let words: &[&[u8]] = &[b"<", b"</", b">", b"/>", b"&", b"&#x", b"&#", b";", b"\"", b"'", b"=", b"-", b",", b"*", b"\r\n", b"0", b"\xc3\xa9", b"\xe2\x82\xac", b"\xf0\x9f\x98\x80", b"\0"];
        crate::fuzz::run("fuzz_parsers", 300, |rng| {
            for (run, seeds) in corpus.iter().filter(|c| !c.1.is_empty()) {
                let seed = &seeds[rng.below(seeds.len())];
                run(&rng.mutate(seed, words));
            }
        });
    }
}
