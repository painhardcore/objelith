//! Tiering: lifecycle transitions move a version's body to a storage class that is a bucket on a
//! remote S3 server (see `replicate` for configuring remotes and tiers). The version's metadata
//! stays local; reads are proxied to the remote copy, and deleting the version queues the copy's
//! deletion.

use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, StatusCode, header};

use crate::{
    import::{self, Conn},
    s3::{self, Body, S3Error, State},
    store::{Tiered, VersionRef},
};

pub async fn transition(st: &State, bucket: &str, key: &str, version: VersionRef, class: &str) -> Result<(), String> {
    let (remote, tier_bucket) = st.remotes.tiers.get(class).ok_or_else(|| format!("storage class {class} is not configured"))?;
    let server = &st.remotes.servers[remote];
    let (b, k, store) = (bucket.to_owned(), key.to_owned(), st.store.clone());
    let meta = match tokio::task::spawn_blocking(move || store.get(&b, &k, Some(version), false)).await.map_err(|e| e.to_string())? {
        Ok((meta, _, _)) if meta.tierable() => meta,
        // Deleted or moved since the scan.
        _ => return Ok(()),
    };
    let remote_key = format!("{bucket}/{}", uuid::Uuid::new_v4().simple());
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_LENGTH, meta.size.into());
    let body = s3::stream_blobs(st.store.clone(), meta.blobs().to_vec(), 0, meta.size, None);
    let put = async {
        let res = Conn::new(server).send(Method::PUT, tier_bucket, &remote_key, &[], headers, body).await?;
        import::body_text(res).await
    };
    // A crash between this upload and the commit below leaves the copy orphaned on the tier.
    put.await.map_err(|e| format!("copying {bucket}/{key} to {tier_bucket}/{remote_key}: {e}"))?;
    let tiered = Tiered { class: class.to_owned(), remote: remote.clone(), bucket: tier_bucket.clone(), key: remote_key, parts: meta.part_lens() };
    let garbage = st.store.transition(bucket, key, meta.seq, tiered).await.map_err(|e| e.message)?;
    st.store.remove_blobs(&garbage);
    Ok(())
}

// A new connection per read; pool them per remote if tiered reads get hot.
pub async fn read(st: &State, t: &Tiered, start: u64, end: u64) -> Result<Body, S3Error> {
    let unavailable = |e: String| S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", format!("storage class {} cannot be read: {e}", t.class));
    let server = st.remotes.servers.get(&t.remote).ok_or_else(|| unavailable(format!("remote {} is not configured", t.remote)))?;
    let mut h = HeaderMap::new();
    h.insert(header::RANGE, format!("bytes={start}-{}", end - 1).parse().expect("a valid range header"));
    let res = Conn::new(server).send(Method::GET, &t.bucket, &t.key, &[], h, import::empty()).await.map_err(|e| unavailable(e.to_string()))?;
    Ok(res.into_body().map_err(std::io::Error::other).boxed_unsync())
}
