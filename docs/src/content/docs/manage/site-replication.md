---
title: Site replication
description: Mirror every bucket, object, user, policy and group between two objelith servers, in both directions.
---

Site replication keeps two objelith servers, such as two data centers, in step. Every bucket and
every object version written on one site is copied to the other, and so are users, policies and
groups. Clients can use either site. If one site is lost, the other has the data and the same
users and keys.

When both sites write the same key before they hear from each other, the newest write wins on both.
The other write stays an older version on the site that took it, and is not copied. Copies keep the
time of the original, so keep the clocks of both sites in step, for example with NTP.

It builds on [bucket replication](../replication/): the same queue, the same ordering, and the
same retries when the other site is down.

## Set it up

This example pairs `site-a` and `site-b`. Each site needs the other as a remote server, reached
with the other site's root keys. Both sites use the same root keys here.

On `site-a`:

```sh
objelith admin connection-add remote SITEB endpoint=http://site-b:9000 access_key=admin secret_key=change-me-please
objelith admin site-set SITEB
```

On `site-b`, the same in the other direction:

```sh
OBJELITH_ENDPOINT=http://site-b:9000 objelith admin connection-add remote SITEA endpoint=http://site-a:9000 access_key=admin secret_key=change-me-please
OBJELITH_ENDPOINT=http://site-b:9000 objelith admin site-set SITEA
```

`site-set` queues a copy of the current version of every key that already exists, and prints how
many it queued. From then on, writes on either site reach the other:

```sh
mc mb local/photos
echo 'from site a' > a.txt
mc cp a.txt local/photos/a.txt
objelith admin user-add ana ana-key ana-secret-123 readonly
sleep 3
s3 http://site-b:9000/photos/a.txt
```

`objelith admin site` shows the state of the pairing:

```sh
objelith admin site
```

```json
{"site":"SITEB","host":"site-b:9000","users_synced":true,"buckets":1,"waiting":0,"parked":0,"last_sync":"2026-12-14T04:15:08.871Z","error":null}
```

## What is mirrored

| Mirrored | Not mirrored |
|---|---|
| Creating a bucket, with versioning on | Deleting a bucket |
| Every object version written, and delete markers | Deleting a specific version, and lifecycle expirations |
| Users with their keys, policies, groups | The root keys: each site keeps its own |
| | Bucket settings such as policies, lifecycle rules, CORS, encryption, quotas and event rules |
| | Remote servers, tiers, event targets and `admin set` settings |

When both sites change users or policies at the same time, the sites merge the changes, so users
added on each site end up on both. A site refuses users whose id or access key it already has from
its environment or [users file](../../security/iam/#users-from-a-file): nothing more is merged until
you rename one of them, and `objelith admin site` shows the error. Objects encrypted with a customer key (SSE-C) are not copied.

## Versioning

Site replication turns versioning on for every bucket, and creates new buckets with versioning
on, so that a delete on one site can be undone on the other. While it is on, versioning cannot be
suspended.

## Catch up and stop

If a site was restored from a backup, or you dropped jobs from the queue, queue the current
version of every key again, delete markers included. A version that is no newer than the other
site's is left out, so this is safe while clients write to both sites:

```sh
objelith admin site-resync
```

To stop, run `site-off` on each site. Buckets keep versioning on.

```sh
objelith admin site-off
```

Jobs that the other site refuses are set aside and shown by `objelith admin queue`, as for
[bucket replication](../replication/#when-the-remote-fails).
