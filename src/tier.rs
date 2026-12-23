//! Tiering: lifecycle transitions move a version's body to a storage class that is a bucket on a
//! remote S3 server (see `replicate` for configuring remotes and tiers). The version's metadata
//! stays local; reads are proxied to the remote copy, and deleting the version queues the copy's
//! deletion.

use base64::Engine;
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, StatusCode, header};

use crate::{
    import::{self, Conn},
    notify::{self, Failure},
    s3::{self, Body, S3Error, State},
    store::{Tags, Tiered},
};

/// The most S3 takes in one PUT, and the least a part of a larger object is given.
const MAX_PUT: u64 = 5 << 30;
const PART: u64 = 128 << 20;

/// The parts of an object of `size` bytes: at most 10,000, S3's limit.
fn part_lens(size: u64) -> Vec<u64> {
    let part = PART.max(size.div_ceil(10_000));
    (0..size.div_ceil(part)).map(|i| part.min(size - i * part)).collect()
}

pub async fn transition(st: &State, bucket: &str, key: &str, seq: u64, tags: &Tags, class: &str) -> Result<(), Failure> {
    let remotes = st.remotes();
    let (remote, tier_bucket) = remotes.tiers.get(class).ok_or_else(|| format!("storage class {class} is not configured"))?;
    let server = &remotes.servers[remote];
    let (b, k, store) = (bucket.to_owned(), key.to_owned(), st.store.clone());
    let meta = match tokio::task::spawn_blocking(move || store.version_by_seq(&b, &k, seq)).await.map_err(|e| e.to_string())?.map_err(|e| e.message)? {
        Some(meta) if meta.tierable() && meta.tags == *tags => meta,
        _ => return Ok(()),
    };
    let remote_key = format!("{bucket}/{}", uuid::Uuid::new_v4().simple());
    let mut conn = Conn::new(server);
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_LENGTH, meta.size.into());
    // The local copy goes only once the remote one is known whole: a single-part version's MD5
    // is its ETag, which the remote checks as Content-MD5; a multipart one's is computed as it
    // streams and checked against the ETag the remote answers, where that is an MD5.
    if let Some(md5) = crate::hex::decode(&meta.etag) {
        headers.insert("content-md5", base64::engine::general_purpose::STANDARD.encode(md5).parse().expect("base64 is a valid header value"));
    }
    let put = async {
        if meta.size > MAX_PUT {
            return crate::replicate::upload_parts(st, &mut conn, (tier_bucket, &remote_key), &meta, &part_lens(meta.size), Default::default(), None).await;
        }
        let (body, sum) = import::summed(s3::stream_blobs(st.store.clone(), meta.blobs().to_vec(), 0, meta.size, None));
        let res = conn.send(Method::PUT, tier_bucket, &remote_key, &[], headers, body).await?;
        sum.check(res.headers())?;
        import::body_text(res).await.map(drop)
    };
    // A crash between this upload and the commit below leaves the copy orphaned on the tier.
    put.await.map_err(|e| {
        let msg = format!("copying {bucket}/{key} to {tier_bucket}/{remote_key}: {e}");
        if import::status_of(e.as_ref()).is_some_and(notify::refuses) { Failure::Refused(msg) } else { Failure::Down(msg) }
    })?;
    let tiered = Tiered { class: class.to_owned(), remote: remote.clone(), bucket: tier_bucket.clone(), key: remote_key, parts: meta.part_lens() };
    let garbage = st.store.transition(bucket, key, meta.seq, tiered).await.map_err(|e| e.message)?;
    st.store.remove_blobs(&garbage);
    Ok(())
}

// A new connection per read; pool them per remote if tiered reads get hot.
pub async fn read(remotes: &crate::replicate::Remotes, t: &Tiered, start: u64, end: u64) -> Result<Body, S3Error> {
    let unavailable = |e: String| S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", format!("storage class {} cannot be read: {e}", t.class));
    let server = remotes.servers.get(&t.remote).cloned().ok_or_else(|| unavailable(format!("remote {} is not configured", t.remote)))?;
    let mut h = HeaderMap::new();
    h.insert(header::RANGE, format!("bytes={start}-{}", end - 1).parse().expect("a valid range header"));
    let res = Conn::new(&server).send(Method::GET, &t.bucket, &t.key, &[], h, import::empty()).await.map_err(|e| unavailable(e.to_string()))?;
    // Exactly the bytes asked for, or a server that ignored the range would send the wrong ones.
    let get = |name| res.headers().get(name).and_then(|v| v.to_str().ok());
    let len = get(header::CONTENT_LENGTH).and_then(|l| l.parse::<u64>().ok());
    let exact = match res.status() {
        StatusCode::PARTIAL_CONTENT => get(header::CONTENT_RANGE).is_some_and(|r| r.starts_with(&format!("bytes {start}-{}/", end - 1))),
        // The whole object is the range when it starts at 0 and is as long.
        StatusCode::OK => start == 0,
        _ => false,
    };
    if !exact || len != Some(end - start) {
        return Err(unavailable(format!("the tier answered {} with {len:?} bytes for bytes {start}-{}", res.status(), end - 1)));
    }
    Ok(crate::s3::Body::boxed(res.into_body().map_err(std::io::Error::other).boxed_unsync()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_objects_go_in_parts_s3_takes() {
        for size in [MAX_PUT + 1, 10_000 * PART + 1, 48 << 40] {
            let lens = part_lens(size);
            assert!(lens.len() <= 10_000 && lens.iter().all(|l| (1..=MAX_PUT).contains(l)));
            assert_eq!(lens.iter().sum::<u64>(), size);
        }
    }
}
