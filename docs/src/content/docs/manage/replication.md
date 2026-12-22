---
title: Bucket replication
description: Copy every new object version from a bucket to a bucket on another S3 server, in order, and catch up after outages.
---

Bucket replication copies each new version written to a bucket to a bucket on another server.
Use it to keep a disaster-recovery copy in another building, to feed a copy on Amazon S3 or
MinIO, or to keep two sites in sync both ways.

The other server can be another objelith or any S3 server. To mirror every bucket, user and
policy between two objelith servers, use [site replication](../site-replication/) instead.

## How it works

When objelith accepts a write, it records a copy job in the same transaction, before it answers
the client. A worker on the leader node sends the jobs to the remote server in order. If the
remote is down, the jobs wait and are retried with backoff, through restarts and crashes, until
the remote accepts them. Replication is asynchronous: the client does not wait for the copy.

A copy keeps the object's metadata and tags. A multipart object is copied part by part with the
same part sizes, so it gets the same ETag on the remote.

## Set it up

This example copies the `photos` bucket to the `photos-copy` bucket on a server called `backup`.
Both servers use the same root keys here, so the `s3` helper and the admin CLI work on both.

On `backup`, create the bucket and a user that the source server will write with:

```sh
s3 -X PUT http://backup:9000/photos-copy
OBJELITH_ENDPOINT=http://backup:9000 objelith admin user-add replicator replicator-key replicator-secret-123 readwrite
```

On the source, add `backup` as a remote server. The change reaches every node without a restart:

```sh
objelith admin connection-add remote BACKUP endpoint=http://backup:9000 access_key=replicator-key secret_key=replicator-secret-123
```

Replication needs versioning on the source bucket. Turn it on and add a rule. The destination is
written as `arn:objelith:s3::<remote>:<bucket>`:

```sh
mc mb local/photos
mc version enable local/photos
s3 -X PUT -d '<ReplicationConfiguration><Role>none</Role><Rule><ID>all</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>arn:objelith:s3::BACKUP:photos-copy</Bucket></Destination></Rule></ReplicationConfiguration>' 'http://localhost:9000/photos?replication'
```

Write something and read it on `backup`:

```sh
echo 'replicate me' > note.txt
mc cp note.txt local/photos/note.txt
sleep 2
s3 http://backup:9000/photos-copy/note.txt
```

## Rules

A rule has an `ID`, a `Status`, an optional key prefix in `Filter`, and a `Destination`. The first
enabled rule whose prefix matches a key decides where it goes.

| Element | Meaning |
|---|---|
| `DeleteMarkerReplication` | `Enabled` sends delete markers too. Without it, deletes stay on the source. |
| `ExistingObjectReplication` | `Enabled` also queues the current version of each key that already exists when you add the rule. |

objelith replicates new versions and, if enabled, delete markers. Deleting a specific version is
not replicated, so a replica keeps versions you purge on the source. Tag-only changes are not
replicated either. A copy keeps the original's `Last-Modified` time.

## Two ways

To replicate in both directions, set up each server as the other's remote, with a rule on each
side. objelith marks the writes it makes as replicas and never sends a replica back, so changes
do not bounce between the servers. When both sides write the same key, the newest write wins on
both, as with [site replication](../site-replication/).

## When the remote fails

| The remote | What happens |
|---|---|
| is down, times out, or answers `5xx`, `401`, `403`, `408` or `429` | The job waits at the head of the queue and is retried forever, with backoff up to 30 seconds. |
| refuses the job with another `4xx`, such as `NoSuchBucket`, five times | The job is set aside so the jobs behind it can go on. |
| never gets the object, because too few of its shards are left on the source | The same. |

`objelith admin queue` shows the jobs waiting per remote and the ones set aside, with the error
that stopped them:

```sh
objelith admin queue
```

After you fix the cause, send the set-aside jobs again, or drop them:

```bash
objelith admin queue-retry                     # every job set aside
objelith admin queue-retry arn:objelith:s3::BACKUP
objelith admin queue-drop arn:objelith:s3::BACKUP 42
```

Jobs sent again go to the end of their queue. The console's Queue page shows the same.

## Limits

- The source bucket needs versioning, and versioning cannot be suspended while it has rules.
- Rules filter by prefix only. A rule with a `Tag` filter is refused.
- `Priority`, `Role` and the destination `StorageClass` are accepted and ignored.
- Objects encrypted with a customer key (SSE-C) are not replicated. objelith decrypts objects
  encrypted with SSE-S3 or SSE-KMS and sends them without encryption headers, so the destination
  applies its own default encryption.
- objelith does not set the `x-amz-replication-status` header. Watch `objelith admin queue` or the
  `objelith_events_queued` and `objelith_events_parked` metrics instead.
- Create the destination bucket yourself. objelith does not create it. Turn on versioning there
  too if the copy should keep every version: in an unversioned destination each copy replaces
  the last one, and a replicated delete marker deletes the object.
