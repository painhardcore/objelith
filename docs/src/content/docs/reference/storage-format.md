---
title: Storage format
---

objelith's storage format is version 1, and it is frozen. Every later release opens disks
written at version 1 and serves their data. Each disk's `meta.redb` keeps the version under
`format`, and objelith won't start on a disk whose version it doesn't know.

## What a disk holds

```
<disk>/format.json        the disk's pool, as JSON: set id, disk count, parity, the disk's place
<disk>/meta.redb          all metadata, in a redb database
<disk>/segments/<id>.seg  the metadata log, which also holds small object bodies
<disk>/blobs/<xx>/<id>    one shard of a large object or multipart part; <id> is 32 hex
                          digits and <xx> is its low byte
<disk>/raft/              cluster nodes only, on the node's first local disk
<disk>/last-scrub         when the last scrub ended, in Unix milliseconds
```

Every local disk holds the same metadata and segments, and a different shard of each blob.

### meta.redb

| Table | Key | Value |
|---|---|---|
| `meta` | name | u64 for `format`, `seq`, `checkpoint_seg`, `checkpoint_offset`, `ops`, `events`, `drain-<pool tag>` |
| `buckets` | bucket | `BucketMeta` |
| `objects` | (bucket, key) | `ObjectMeta` of the newest version |
| `versions` | (bucket, key, u64::MAX - seq) | `ObjectMeta` of an older version |
| `segments` | segment id | u64, the bytes in it that versions still use |
| `uploads` | upload id | `Upload` |
| `upload_keys` | (bucket, key, upload id) | () |
| `parts` | (upload id, part number) | `Part` |
| `events` | (target ARN, number) | a queued event record as JSON, or a replication job |
| `parked_events` | (target ARN, number) | `Parked` |
| `iam_users` | user id | `IamUser` |
| `iam_policies` | policy name | the policy document as the client sent it |
| `iam_groups` | group name | `IamGroup` |
| `settings` | setting name, such as `OBJELITH_REMOTE_ENDPOINT_<ID>` | its value: remotes, tiers, event targets and general settings added through the admin API; `OBJELITH_SITE`, the remote site replication mirrors to, and `OBJELITH_SITE_SYNCED`, the users, policies and groups both sites last agreed on |
| `usage` | bucket | (bytes, versions) |
| `websites` | bucket | website configuration |
| `upload_initiators` | upload id | user id |
| `ownership` | bucket | `Ownership` |
| `logging` | bucket | `Logging` |

Values named by a Rust type use the encoding described in [Encoding](#encoding).

### Segment records

A `.seg` file is a sequence of records. Numbers are little-endian.

```
magic u32 ("OBJ2") | crc u32 | version u64 | body_len u32 | op_len u32 |
bucket_len u16 | key_len u16 | bucket | key | body | op
```

- `crc` is the CRC32C of everything after it.
- `op` is the encoded metadata change, a `store::Op`.
- `body` is a small object's body of up to 128 KiB, or empty.

Each process start opens a new segment, so a torn record can only be the last one in its file.

### Blob shards

objelith cuts a blob into 1 MiB blocks and splits each block into K data shards and M parity
shards with Reed-Solomon. Blob ids are 128 bits.

- The top 16 bits are the pool's tag. The tag is the first 2 bytes of HMAC-SHA256 with the key
  "objelith pool" over the pool's set id from `format.json`.
- Shard `i` lives on disk `(i + (id mod 2^64) mod N) mod N` of the pool.

A shard file holds, for each block in order:

1. the shard's bytes, `ceil(block length / K)` rounded up to a multiple of 64;
2. their CRC32C as a little-endian u32.

The last block may be shorter. With one disk K is 1 and M is 0, so the shard is the blob.

### raft/

| File | Contents |
|---|---|
| `log` | records of a u32 length, a u32 CRC32C and an encoded `raft::Entry`, little-endian: at least the last entry this node applied and those after it |
| `hard` | an encoded `raft::HardState` |
| `voters` | the voting nodes' addresses, one per line |
| `snapshot/` | `meta.redb` and `segments/`, laid out as above |

## Encoding

Table values, ops, Raft entries and messages, and replication jobs all go through `codec.rs`.
It writes MessagePack and stores each struct as an array of its fields. An array starts with
its length, so a reader knows when an older record ends early and fills the missing fields with
their defaults. That length is the reason objelith uses MessagePack. Under postcard, the
previous encoding, a new field broke every stored record, which is why `websites`, `ownership`,
`logging` and `upload_initiators` are separate tables.

Fixed-size headers are little-endian. `format.json` is JSON.

## Changing the format

Most changes need no new version. These rules are also in `codec.rs`.

- Add a field only at the end of a struct, with `#[serde(default)]`. Records written before
  the field existed decode with the default.
- Never remove, reorder or retype a field. Stop using it instead.
- Add an enum variant anywhere. The encoding stores variants by name, so never rename one.
- Mark byte strings `#[serde(with = "serde_bytes")]` or make them `serde_bytes::ByteBuf`.
  Otherwise each byte over 127 takes two.
- Add a table whenever you need one. `open` creates every table, so an older disk gets it empty.

Anything else needs a new version, a new shard layout or a retyped field for example. That
change must:

1. bump `FORMAT_VERSION` in `store.rs`;
2. upgrade older disks in `store::open` before anything reads them, or keep reading both
   layouts;
3. pass `scripts/upgrade-test.sh` against the last release.

## Upgrade test

`scripts/upgrade-test.sh [ref]` writes data with an older build and checks that the current
build reads it back the same.

1. It builds `ref` in a temporary git worktree. Without `ref` it builds the commit that froze
   the format.
2. With that build it writes to 4 disks:
   - small, erasure-coded and SSE-S3 objects, with user metadata, tags and checksums;
   - versions and a delete marker;
   - a multipart object with CRC32 checksums, and an upload it leaves open;
   - a bucket policy, lifecycle rules, bucket tags and CORS;
   - an object under object lock, and an IAM user.
3. It records what the S3 and admin APIs return for all of it, restarts the disks with the
   current build and compares.
4. It finishes the open upload, writes a new version, restarts again and reads both back.

Run it before each release with the previous release's tag as `ref`.
