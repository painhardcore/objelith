---
title: Logs and auditing
description: Record every request for audits, write S3 server access logs, and follow requests, object changes and server messages live.
---

objelith has five ways to see what happens. Pick by what you need:

| Need | Use |
|---|---|
| a record of every request, kept for audits | the audit log, to a webhook or a bucket |
| S3 server access logs per bucket, for tools that read AWS's format | access logging |
| to watch requests now, while you debug | `objelith admin trace` |
| to watch objects being created and removed | `objelith admin watch` |
| the server's own messages | `objelith admin logs`, or standard error |

## Audit log

The audit log has one JSON record for every S3 request: who made it, what it touched, the
answer, and how long it took. Send it to a webhook, a bucket, or both.

### To a bucket

```sh
mc mb local/audit
objelith admin set OBJELITH_AUDIT_BUCKET audit
```

The setting applies after a restart. Each node then writes the records it gathered every
`OBJELITH_AUDIT_BUCKET_SECS` (60 by default), or sooner once 1 MiB has gathered, as JSON lines
under keys like `2026/12/14/08/2026-12-14T084700Z-<id>.ndjson`, dated in UTC. Give the bucket
[lifecycle rules](../../manage/lifecycle/) to decide how long records are kept, and
[Object Lock](../../data/object-lock/) to stop anyone from changing them. The console's
**Audit** page searches the records in this bucket.

### To a webhook

```bash
OBJELITH_AUDIT_WEBHOOK_ENDPOINT=https://siem.example.com/objelith \
OBJELITH_AUDIT_WEBHOOK_AUTH_TOKEN=secret-token \
objelith /data
```

objelith posts the records as a JSON array of up to 100, at least once a second, with the token
as a bearer token.

### The record

```json
{"time":"2026-12-14T08:47:02.362Z","api":"CreateBucket","method":"PUT","bucket":"photos","object":"","status":200,"accessKey":"admin","principal":"objelith","remoteIP":"127.0.0.1","requestID":"C21D4FDB00000000","requestBytes":0,"responseBytes":0,"complete":true,"timeToResponseMs":1.256328,"timeToLastByteMs":1.271078,"userAgent":"MinIO (linux; amd64) minio-go/v7.4.1 mc/RELEASE.2026-12-07T07-00-00Z"}
```

`accessKey` is the key the request names, and `principal` the user its signature proved, if
any. `complete` is false when the response body did not go out whole, because the client left
or a read failed.

Delivery is best effort, so that auditing never slows a request: while a webhook or the bucket
is slow or down, records wait in memory, up to 10,000 for each. Records beyond that are dropped
and counted in `objelith_audit_dropped_total`. A crash loses the records waiting. A normal stop
writes those for the bucket first.

## Access logs

S3 server access logging writes a line in AWS's format for each request to a bucket, into
another bucket. Use it when a tool expects AWS access logs, or to give a bucket's owner its own
logs.

The target bucket's policy must let the logging service write, as on AWS. The source account is
`objelith`:

```sh
mc mb local/photos
mc mb local/logs
s3 -X PUT -d '{"Statement":[{"Effect":"Allow","Principal":{"Service":"logging.s3.amazonaws.com"},"Action":"s3:PutObject","Resource":"arn:aws:s3:::logs/photos/*","Condition":{"ArnLike":{"aws:SourceArn":"arn:aws:s3:::photos"},"StringEquals":{"aws:SourceAccount":"objelith"}}}]}' 'http://localhost:9000/logs?policy'
s3 -X PUT -d '<BucketLoggingStatus><LoggingEnabled><TargetBucket>logs</TargetBucket><TargetPrefix>photos/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>' 'http://localhost:9000/photos?logging'
```

Without that policy, the logging request fails with `403`. Each node then writes a log object
every `OBJELITH_ACCESS_LOG_SECS` (300 by default), or sooner once 1 MiB has gathered, named as
AWS names them, such as `photos/2026-12-14-08-47-05-5C3E1D2A7B9F0E41`. A line looks like:

```text
objelith photos [14/Dec/2026:08:47:03 +0000] 127.0.0.1 objelith C21D4FDB00000006 REST.GET.LOCATION - "GET /photos/?location= HTTP/1.1" 200 - 127 - 0 0 "-" "MinIO (linux; amd64) minio-go/v7.4.1 mc/RELEASE.2026-12-07T07-00-00Z" - - SigV4 - AuthHeader localhost:9000 - - -
```

Delivery is best effort, as on AWS. Records the target refuses, and records beyond 64 MiB
waiting, are dropped and counted in `objelith_access_log_dropped_total`.

## Follow requests live

`objelith admin trace` prints every request the cluster answers, as JSON lines in the audit
record's format, until you stop it:

```bash
objelith admin trace | jq -c 'select(.status >= 400) | {api, bucket, object, status, accessKey}'
```

Requests another node answered carry its address in `node`. It records nothing when no one is
watching, and costs nothing then. The console's **Trace** page
shows the same stream.

## Watch object changes

`objelith admin watch [bucket]` prints each version created or removed, in the cluster or in one
bucket. Unlike [event notifications](../../manage/events/), it includes lifecycle expirations
and needs no setup:

```bash
objelith admin watch photos
```

## Server messages

objelith writes its messages to standard error, with problems marked `warning:`. Under systemd
or Docker, read them with `journalctl` or `docker logs`. `objelith admin logs` shows each node's
last 1,000 messages and then new ones, from the whole cluster, as JSON lines. So does the
console's **Logs** page.
