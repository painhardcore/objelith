---
title: Event notifications
description: Send a record to a webhook, Kafka, NATS, MQTT, Redis, PostgreSQL or AMQP each time an object is written, deleted or read.
---

A bucket can send a record each time an object is created, deleted or read. Use events to start
a pipeline when a file lands in `incoming/`, to keep a search index or a database table in step
with a bucket, or to feed an audit stream.

## How delivery works

objelith writes the record into its metadata in the same transaction as the change, before it
answers the client. A worker per target then sends records in order until the target accepts
them. Records survive restarts, crashes and target outages, so delivery is at least once: a
record is never lost, and after a failure or a change of leader it may arrive twice. Make your
consumer tolerate duplicates, for example by keying on `sequencer` or the request id.

Records for reads are the exception: objelith gathers them for up to 100 ms before it queues
them, and a crash loses the ones not queued yet.

## Send events to a webhook

Add a target. The change reaches every node without a restart:

```sh
objelith admin connection-add webhook HOOK endpoint=http://localhost:9500/events auth_token=hook-token-123
```

The target's ARN is `arn:objelith:sqs::HOOK:webhook`. objelith POSTs each record to the endpoint
as JSON with `Authorization: Bearer hook-token-123`, and counts any `2xx` answer as delivered.

Add a rule to a bucket. This one sends uploads and deletes of `.jpg` files under `incoming/`:

```sh
mc mb local/photos
mc event add local/photos arn:objelith:sqs::HOOK:webhook --event put,delete --prefix incoming/ --suffix .jpg
mc event ls local/photos
```

With curl, the same rule is a `PutBucketNotificationConfiguration` request. It replaces the
bucket's whole configuration:

```sh
s3 -X PUT -d '<NotificationConfiguration><QueueConfiguration><Id>jpegs</Id><Queue>arn:objelith:sqs::HOOK:webhook</Queue><Event>s3:ObjectCreated:*</Event><Event>s3:ObjectRemoved:*</Event><Filter><S3Key><FilterRule><Name>prefix</Name><Value>incoming/</Value></FilterRule><FilterRule><Name>suffix</Name><Value>.jpg</Value></FilterRule></S3Key></Filter></QueueConfiguration></NotificationConfiguration>' 'http://localhost:9000/photos?notification'
```

## The record

Each message holds one record, in the S3 format:

```json
{
  "Records": [
    {
      "eventVersion": "2.1",
      "eventSource": "objelith:s3",
      "awsRegion": "us-east-1",
      "eventTime": "2026-12-14T04:16:09.339Z",
      "eventName": "ObjectCreated:Put",
      "userIdentity": { "principalId": "objelith" },
      "requestParameters": { "sourceIPAddress": "127.0.0.1" },
      "responseElements": { "x-amz-request-id": "8A4831470000000F" },
      "s3": {
        "s3SchemaVersion": "1.0",
        "configurationId": "1bada5fafe7e4513a85619d451f9042b",
        "bucket": {
          "name": "photos",
          "arn": "arn:aws:s3:::photos",
          "ownerIdentity": { "principalId": "objelith" }
        },
        "object": {
          "key": "incoming/cat.jpg",
          "size": 4,
          "eTag": "c670894d1e54b37043389993178e07ef",
          "sequencer": "0000000000000001"
        }
      }
    }
  ]
}
```

`size` and `eTag` are only in records for created objects. `versionId` is there when the bucket
has versioning. Keys are URL-encoded, with `+` for a space. `awsRegion` is always `us-east-1`.

## Events

| Event | When |
|---|---|
| `s3:ObjectCreated:Put`, `:Post`, `:Copy`, `:CompleteMultipartUpload` | An object or version is written. |
| `s3:ObjectRemoved:Delete` | An object or a version is deleted. |
| `s3:ObjectRemoved:DeleteMarkerCreated` | A delete in a versioned bucket adds a delete marker. |
| `s3:ObjectAccessed:Get`, `:Head` | An object is read. |

`s3:ObjectCreated:*`, `s3:ObjectRemoved:*` and `s3:ObjectAccessed:*` match a whole group. A
DeleteObjects request sends one record per key. A rule filters keys by `prefix` and `suffix`. When
two rules match one change, each sends its own record.

Lifecycle expirations, tag changes and ACL changes send no records.
`objelith admin watch` shows every change, expirations included. See
[Logs and auditing](../../run/logs/).

## Targets

| Kind | Fields for `connection-add` | Delivery |
|---|---|---|
| `webhook` | `endpoint`, `auth_token` | HTTP POST. 10 second timeout. |
| `kafka` | `brokers`, `topic`, `tls`, `sasl_username`, `sasl_password`, `sasl_mechanism` | Partition 0, which keeps the order. |
| `nats` | `address`, `subject`, `tls`, `token`, `username`, `password`, `jetstream` | With `jetstream=on`, waits for the stream's acknowledgement and stores a repeated record once. |
| `mqtt` | `address`, `topic`, `qos`, `tls`, `username`, `password` | MQTT 3.1.1, QoS 0 or 1. |
| `redis` | `address`, `key`, `format`, `tls`, `username`, `password` | `format=access` appends to a list. `format=namespace` keeps the latest record per object. |
| `postgres` | `address`, `database`, `table`, `format`, `tls`, `username`, `password` | Creates the table if it is missing. `format` as for Redis. |
| `amqp` | `address`, `vhost`, `exchange`, `exchange_type`, `routing_key`, `tls`, `username`, `password` | AMQP 0-9-1 with publisher confirms. |

For example:

```bash
objelith admin connection-add kafka K1 brokers=kafka1:9092,kafka2:9092 topic=objects
objelith admin connection-add nats N1 address=nats:4222 subject=objects.events jetstream=on
```

`connection-add` for an existing target keeps the fields you leave out, and `field=` clears one.
`objelith admin connection-rm webhook HOOK` removes a target, and `objelith admin config` lists
them with their secrets hidden.

Targets can also come from the environment, as `OBJELITH_NOTIFY_<KIND>_<FIELD>_<ID>`, such as
`OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_HOOK`. The admin API cannot change those. TLS connections
trust the system's CAs and `OBJELITH_TLS_CA`.

## When a target fails

| The target | What happens |
|---|---|
| is down, times out, or answers `5xx`, `401`, `403`, `408` or `429` | The record waits at the head of the queue and is retried forever, with backoff up to 30 seconds. Records behind it wait too. |
| is a webhook that refuses a record with another `4xx`, five times | The record is set aside, so the records behind it can go on. |

Waiting records take disk space, and nothing limits how many wait: watch the queue's length
with `objelith_events_queued`.

Brokers never set records aside: their errors usually mean a setup problem, which retrying
outlasts once fixed. `objelith admin queue` shows the waiting and set-aside records with the last
error. `queue-retry` sends set-aside records again and `queue-drop` deletes them. See
[replication](../replication/#when-the-remote-fails) for the commands.

## Limits

- objelith accepts `QueueConfiguration` only. `TopicConfiguration` and
  `CloudFunctionConfiguration` are refused.
- A rule must name a target that exists, and events outside the table above are refused.
