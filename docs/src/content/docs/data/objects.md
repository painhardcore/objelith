---
title: Buckets and objects
description: Bucket names, object metadata, tags, checksums, conditional writes, multipart uploads, compression and the limits that apply.
---

Buckets and objects work as in Amazon S3. This page covers what objelith stores with each
object, the checks it makes, and where it differs from S3.

The examples use the `s3` curl helper from [Connect an application](../../start/connect/#curl)
and the `local` alias for `mc`. A line marked `# fails` shows a request the server refuses.

## Buckets

```sh
s3 -X PUT http://localhost:9000/photos
mc ls local
```

A bucket name has 3 to 63 characters: lowercase letters, digits, `.` and `-`. It starts and ends
with a letter or digit and does not look like an IP address. An underscore is never valid, which
is why objelith's own paths, such as `/_health` and `/_admin/`, start with one.

```sh
s3 -X PUT http://localhost:9000/My_Photos   # fails: 400 InvalidBucketName
```

Bucket names are unique on the server. A bucket must be empty before you delete it.
`mc rb --force local/photos` deletes the objects first.

## Objects and metadata

```sh
echo 'hello from objelith' > hello.txt
s3 -T hello.txt -H 'Content-Type: text/plain' -H 'x-amz-meta-camera: x100v' http://localhost:9000/photos/hello.txt
s3 -I http://localhost:9000/photos/hello.txt
```

objelith stores the body, the `x-amz-meta-*` headers, and `Content-Type`, `Content-Encoding`,
`Content-Disposition`, `Content-Language`, `Cache-Control` and `Expires`. It returns them on
every GET and HEAD. Other request headers are not stored.

A key is at most 1024 bytes. A listing returns at most 1000 keys per page.

The ETag of an object is the MD5 of its body. For a multipart upload it is the MD5 of the parts'
MD5s, followed by `-` and the number of parts, as in S3.

## Tags

Tags are key-value pairs on an object or a bucket. Lifecycle rules, policies and batch jobs can
select objects by tag.

```sh
s3 -T hello.txt -H 'x-amz-tagging: team=web&stage=draft' http://localhost:9000/photos/tagged.txt
mc tag list local/photos/tagged.txt
mc tag set local/photos/tagged.txt 'team=web&stage=final'
```

An object has at most 10 tags and a bucket at most 50. A tag key has 1 to 128 characters and a
value at most 256.

## Checksums

Send a checksum with an upload and objelith checks the body against it before it stores
anything. A mismatch is refused with `400 BadDigest`. objelith accepts `Content-MD5` and one of
`x-amz-checksum-crc32`, `-crc32c`, `-crc64nvme`, `-sha1` or `-sha256`.

```sh
sum=$(openssl dgst -sha256 -binary hello.txt | base64)
s3 -T hello.txt -H "x-amz-checksum-sha256: $sum" http://localhost:9000/photos/summed.txt
s3 -I -H 'x-amz-checksum-mode: ENABLED' http://localhost:9000/photos/summed.txt
s3 -T hello.txt -H 'x-amz-checksum-sha256: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=' http://localhost:9000/photos/bad.txt   # fails: 400 BadDigest
```

A copy keeps the source's checksum. To get another kind, name it in `x-amz-checksum-algorithm`.

A GET or HEAD returns the stored checksum when it asks for it with `x-amz-checksum-mode:
ENABLED` and has no `Range` header. Separately, every block on disk carries a CRC32C that
objelith checks on each read. See [Self-healing](../../run/healing/).

## Conditional writes

Conditions make a write safe when several clients touch the same key. objelith checks them in
the same transaction as the write, so two clients cannot both win.

- `If-None-Match: *` writes only if the key does not exist. Use it to create a lock file or to
  never overwrite an upload.
- `If-Match: <etag>` writes only if the current object still has that ETag. Use it to update a
  file you read before, without losing someone else's change.

```sh
s3 -T hello.txt -H 'If-None-Match: *' http://localhost:9000/photos/lock.txt
s3 -T hello.txt -H 'If-None-Match: *' http://localhost:9000/photos/lock.txt   # fails: 412 PreconditionFailed
```

PutObject, CopyObject, CompleteMultipartUpload and a DELETE of a version accept `If-Match` and
`If-None-Match`. GET and HEAD accept `If-Match`, `If-None-Match`, `If-Modified-Since` and
`If-Unmodified-Since`.

## Multipart uploads

Clients split large files into parts, upload the parts in parallel, and retry only the parts that
fail. The aws CLI, `mc` and the SDKs' transfer managers do this on their own above a size
threshold.

```sh
head -c 70000000 /dev/urandom > big.bin
mc cp big.bin local/photos/big.bin
mc stat local/photos/big.bin
```

| Limit | Value |
|---|---|
| Part numbers | 1 to 10,000 |
| Part size | at least 5 MiB, except the last part |
| Largest part or object | no limit of its own: disk space and quotas apply |

objelith does not copy parts when an upload completes: the object points at the parts as they
were stored. An upload nobody completes keeps its parts until you abort it, or until a
[lifecycle rule](../../manage/lifecycle/) with `AbortIncompleteMultipartUpload` removes it.
Deleting a bucket aborts its uploads.

## Compression

objelith compresses objects with LZ4 when they are likely to shrink. There is no setting: it
decides for each object as it is written. An object is compressed when all of these hold:

- it is larger than 128 KiB;
- it is not encrypted, because compressing before encrypting would reveal something about the
  content;
- its `Content-Type` is `text/*`, `*+json`, `*+xml`, `application/json`, `x-ndjson`, `xml`,
  `javascript`, `yaml`, `x-yaml`, `sql` or `csv`, or its key ends in `.txt`, `.log`, `.csv`,
  `.tsv`, `.json`, `.ndjson`, `.jsonl`, `.xml`, `.html`, `.htm`, `.md`, `.yaml`, `.yml`, `.sql`,
  `.js`, `.css` or `.svg`.

Clients never see it. Sizes, ETags, checksums, range reads, usage and quotas all use the
uncompressed bytes. `objelith admin inspect <bucket> <key>` shows `"compressed": true` for a
compressed object.

## Not supported

These S3 bucket features answer `501 NotImplemented`: transfer acceleration, analytics and metrics
configurations, intelligent tiering and Requester Pays.

For a request that lists every bucket, anonymous callers get an empty list.
