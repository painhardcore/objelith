---
title: Quotas and usage
description: Cap how much a bucket can store, and see what each bucket holds.
---

## Usage

objelith keeps a running count of the bytes and object versions in each bucket, so reading it
costs nothing:

```sh
mc mb local/team-a
head -c 600000 /dev/urandom > data.bin
mc cp data.bin local/team-a/data.bin
objelith admin usage | jq '.[] | select(.bucket == "team-a")'
```

```json
{
  "bucket": "team-a",
  "bytes": 600000,
  "objects": 1,
  "quota": null,
  "versioning": "Unversioned",
  "public": false,
  ...
}
```

Each entry also says whether the bucket has Object Lock, default encryption, replication,
lifecycle rules, event rules and rate limits. `public` is true when anonymous users can read the
bucket.

- `bytes` counts every version, old ones included, at their original size. Compression and
  erasure-coding parity do not change it.
- `objects` counts versions and delete markers.

For disk space rather than bucket contents, use `objelith admin pools`. With a metrics token set,
`/_metrics` also reports `objelith_bucket_usage_bytes` and `objelith_bucket_objects` per bucket.
See [Monitoring](../../run/monitoring/).

## Quotas

A quota caps how many bytes a bucket may hold. Use it to give each team or tenant a budget, or to
stop a runaway job from filling your disks.

```sh
objelith admin quota team-a 1000000
s3 -T data.bin http://localhost:9000/team-a/second.bin   # fails: 400 QuotaExceeded
objelith admin quota team-a none
```

- The quota is in bytes and counts what `usage` counts, old versions included.
- objelith checks the size a request declares before it reads the body, and checks again when it
  commits the write, so parallel uploads cannot overshoot.
- Parts of an unfinished multipart upload take disk space, but count toward neither usage nor the
  quota until the upload completes. A [lifecycle rule](../../manage/lifecycle/) with
  `AbortIncompleteMultipartUpload` removes abandoned ones.
- Overwriting an object in an unversioned bucket frees the old copy, so an overwrite that fits
  succeeds even when the bucket is full.
- A refused write gets `400 QuotaExceeded`. This error code is not part of Amazon S3.

The console sets quotas on the bucket's settings page. `mc quota` uses MinIO's admin API and does
not work with objelith.
