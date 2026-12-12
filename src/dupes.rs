//! An estimate of duplicate data: object versions with the same ETag and size, which almost
//! surely hold the same bytes, counted over every bucket. Only unencrypted versions stored as
//! blobs count: smaller ones live inline in segments, tiered ones elsewhere, and encrypted ones
//! differ on disk whatever their content. A multipart upload's ETag depends on its parts, so the
//! same bytes uploaded in other parts are told apart unless the estimate is exact: then multipart
//! versions that share their size with another version are read, and their content's MD5, which
//! is what a single-part upload's ETag is, stands for their ETag.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use http_body_util::BodyExt;
use md5::{Digest, Md5};
use serde_json::{Value, json};

use crate::s3::{S3Error, State};
use crate::store::{Data, ObjectMeta, Store, VersionEntry, VersionRef};

const MAX_DISTINCT: usize = 10_000_000;
const EXAMPLES: usize = 5;

/// Content MD5s by bucket, key and version id.
pub type Md5s = HashMap<(String, String, String), String>;

fn counted(meta: &ObjectMeta) -> bool {
    matches!(meta.data, Data::Blobs(_)) && meta.sse.is_none()
}

/// The content MD5s of the multipart versions that share their size with another version, and
/// the bytes read to get them.
pub async fn md5s(st: &State) -> Result<(Md5s, u64), S3Error> {
    let store = st.store.clone();
    let candidates = tokio::task::spawn_blocking(move || {
        let mut sizes: HashMap<u64, u32> = HashMap::new();
        each_object_version(&store, |_, _, meta| {
            if counted(meta) {
                *sizes.entry(meta.size).or_default() += 1;
            }
        })?;
        let mut found = Vec::new();
        each_object_version(&store, |bucket, key, meta| {
            if counted(meta) && meta.etag.contains('-') && sizes.get(&meta.size).is_some_and(|n| *n > 1) {
                found.push((bucket.to_owned(), key.to_owned(), meta.clone()));
            }
        })?;
        Ok::<_, S3Error>(found)
    })
    .await
    .map_err(|e| S3Error::internal(e.to_string()))??;
    // Half the cores hash, so serving requests keeps the rest.
    let in_flight = std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).max(1));
    let (mut out, mut read, mut hashing) = (Md5s::new(), 0, tokio::task::JoinSet::new());
    let mut done = |r: Result<Result<((String, String, String), String, u64), S3Error>, tokio::task::JoinError>| {
        let (id, md5, size) = r.map_err(|e| S3Error::internal(e.to_string()))??;
        out.insert(id, md5);
        read += size;
        Ok::<_, S3Error>(())
    };
    for (bucket, key, meta) in candidates {
        if hashing.len() >= in_flight {
            done(hashing.join_next().await.expect("hashing is running"))?;
        }
        let mut body = crate::s3::stream_blobs(st.store.clone(), meta.blobs().to_vec(), 0, meta.size, None);
        hashing.spawn(async move {
            let mut md5 = Md5::new();
            while let Some(frame) = body.frame().await {
                if let Ok(data) = frame.map_err(|e| S3Error::internal(format!("reading {bucket}/{key}: {e}")))?.into_data() {
                    md5.update(&data);
                }
            }
            Ok(((bucket, key, meta.version_id()), hex::encode(md5.finalize()), meta.size))
        });
    }
    while let Some(r) = hashing.join_next().await {
        done(r)?;
    }
    Ok((out, read))
}

/// Scans every version twice: once to count, once to name examples of the `top` groups that
/// would save the most. The ETags of the versions in `md5s` are replaced by those MD5s. Blocking.
pub fn estimate(store: &Store, top: usize, md5s: &Md5s) -> Result<Value, S3Error> {
    let content = |bucket: &str, key: &str, meta: &ObjectMeta| {
        let md5 = if md5s.is_empty() { None } else { md5s.get(&(bucket.to_owned(), key.to_owned(), meta.version_id())) };
        let mut h = std::hash::DefaultHasher::new();
        (md5.unwrap_or(&meta.etag), meta.size).hash(&mut h);
        h.finish()
    };
    let mut groups: HashMap<u64, (u64, u64)> = HashMap::new();
    let (mut versions, mut bytes, mut skipped, mut skipped_bytes, mut partial) = (0u64, 0u64, 0u64, 0u64, false);
    each_object_version(store, |bucket, key, meta| {
        if !counted(meta) {
            skipped += 1;
            skipped_bytes += meta.size;
            return;
        }
        versions += 1;
        bytes += meta.size;
        let id = content(bucket, key, meta);
        if let Some(g) = groups.get_mut(&id) {
            g.0 += 1;
        } else if groups.len() < MAX_DISTINCT {
            groups.insert(id, (1, meta.size));
        } else {
            partial = true;
        }
    })?;
    let mut dupes: Vec<(u64, u64, u64)> = groups.into_iter().filter(|(_, (n, _))| *n > 1).map(|(id, (n, size))| (id, n, size)).collect();
    let duplicate_bytes: u64 = dupes.iter().map(|(_, n, size)| (n - 1) * size).sum();
    let duplicate_versions: u64 = dupes.iter().map(|(_, n, _)| n - 1).sum();
    let groups_found = dupes.len();
    dupes.sort_unstable_by_key(|(_, n, size)| std::cmp::Reverse((n - 1) * size));
    dupes.truncate(top);
    let mut examples: HashMap<u64, Vec<Value>> = dupes.iter().map(|(id, ..)| (*id, Vec::new())).collect();
    if !examples.is_empty() {
        each_object_version(store, |bucket, key, meta| {
            if counted(meta)
                && let Some(list) = examples.get_mut(&content(bucket, key, meta))
                && list.len() < EXAMPLES
            {
                list.push(json!({"bucket": bucket, "key": key, "version_id": meta.version_id()}));
            }
        })?;
    }
    let largest: Vec<Value> = dupes
        .iter()
        .map(|(id, n, size)| json!({"copies": n, "size": size, "saving": (n - 1) * size, "examples": examples.remove(id).unwrap_or_default()}))
        .collect();
    Ok(json!({
        "versions": versions,
        "bytes": bytes,
        "duplicate_versions": duplicate_versions,
        "duplicate_bytes": duplicate_bytes,
        "groups": groups_found,
        "largest": largest,
        "not_counted": {"versions": skipped, "bytes": skipped_bytes},
        "partial": partial,
    }))
}

fn each_object_version(store: &Store, mut f: impl FnMut(&str, &str, &ObjectMeta)) -> Result<(), S3Error> {
    for (bucket, ..) in store.list_buckets()? {
        let (mut key_marker, mut version_marker) = (String::new(), None);
        loop {
            let page = match store.list_versions(&bucket, "", None, &key_marker, version_marker, 1000) {
                Ok(p) => p,
                Err(e) if e.code == "NoSuchBucket" => break,
                Err(e) => return Err(e),
            };
            for e in &page.entries {
                if let VersionEntry::Version { key, meta, .. } = e
                    && !meta.delete_marker
                {
                    f(&bucket, key, meta);
                }
            }
            match page.entries.last() {
                Some(VersionEntry::Version { key, meta, .. }) if page.truncated => {
                    key_marker = key.clone();
                    version_marker = VersionRef::parse(&meta.version_id());
                }
                _ => break,
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{Blob, Expect};

    #[tokio::test(flavor = "multi_thread")]
    async fn counts_versions_with_the_same_content() {
        let dir = std::env::temp_dir().join(format!("objelith-dupes-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(std::sync::Arc::new(crate::erasure::Disks::open(vec![dir.clone()], None).unwrap()), 1 << 20).unwrap();
        for b in ["one", "two"] {
            store.create_bucket(b, false, "o", None, None).await.unwrap();
        }
        let put = |bucket: &'static str, key: &'static str, etag: &str, size: u64| {
            let seq = store.next_seq();
            let data = Data::Blobs(vec![Blob { id: u128::from(seq), len: size, stored: size, compressed: false }]);
            store.put(bucket, key, ObjectMeta { etag: etag.into(), size, data, ..ObjectMeta::new(seq, vec![]) }, None, Expect::default())
        };
        for (bucket, key) in [("one", "a"), ("one", "b"), ("two", "c")] {
            put(bucket, key, "big", 1000).await.unwrap();
        }
        put("two", "d", "small", 10).await.unwrap();
        put("two", "e", "small", 10).await.unwrap();
        put("two", "f", "other", 10).await.unwrap();
        use md5::{Digest, Md5};
        let inline = ObjectMeta { etag: hex::encode(Md5::digest(b"x")), size: 1, ..ObjectMeta::new(store.next_seq(), vec![]) };
        store.put("two", "g", inline, Some(b"x"), Expect::default()).await.unwrap();
        let r = estimate(&store, 1, &Md5s::new()).unwrap();
        assert_eq!((r["versions"].as_u64(), r["bytes"].as_u64()), (Some(6), Some(3030)));
        assert_eq!((r["duplicate_versions"].as_u64(), r["duplicate_bytes"].as_u64(), r["groups"].as_u64()), (Some(3), Some(2010), Some(2)));
        assert_eq!(r["not_counted"]["versions"], 1, "stored inline");
        assert_eq!(r["largest"].as_array().unwrap().len(), 1);
        assert_eq!(r["largest"][0]["saving"], 2000);
        let keys: Vec<&str> = r["largest"][0]["examples"].as_array().unwrap().iter().map(|e| e["key"].as_str().unwrap()).collect();
        assert_eq!(keys, ["a", "b", "c"]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
