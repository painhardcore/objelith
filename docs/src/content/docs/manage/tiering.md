---
title: Tiering
description: Move cold object versions to a bucket on another S3 server with lifecycle rules, and keep reading them as before.
---

Tiering moves the data of old or rarely read objects to a bucket on another S3 server, such as a
large, slow objelith or a cloud bucket, and frees space on your fast disks. Clients notice
nothing: listings, metadata and reads work as before, and objelith fetches the data from the tier
when someone reads it.

## How it works

A tier is a storage class name, such as `COLD`, that points at a bucket on a remote server. A
[lifecycle rule](../lifecycle/) with a `Transition` names the tier and when to move versions
there. When a version is due, the leader node uploads it to the tier bucket under
`<source bucket>/<id>`, checks the upload, and only then drops the local copy. An object over
5 GiB goes up in parts. The metadata stays local.

A read of a tiered version, ranges included, is passed on to the remote. Deleting the version
deletes the remote copy too.

## Set it up

This example moves versions under `archive/` to the `cold` bucket on a server called `cold`, one
day after they were written. Both servers use the same root keys here.

Create the tier bucket on the remote server. objelith does not create it:

```sh
s3 -X PUT http://cold:9000/cold
```

On your server, add the remote and the tier. Both changes reach every node without a restart:

```sh
objelith admin connection-add remote COLDSRV endpoint=http://cold:9000 access_key=admin secret_key=change-me-please
objelith admin connection-add tier COLD arn=arn:objelith:s3::COLDSRV:cold
```

Add the rule:

```sh
mc mb local/media
mc ilm rule add --prefix archive/ --transition-days 1 --transition-tier COLD local/media
```

After the transition, a HEAD shows the tier as the storage class:

```text
x-amz-storage-class: COLD
```

You can also set remotes and tiers in the environment, where the admin API cannot change them:

```bash
OBJELITH_REMOTE_ENDPOINT_COLDSRV=http://cold:9000
OBJELITH_REMOTE_ACCESS_KEY_COLDSRV=admin
OBJELITH_REMOTE_SECRET_KEY_COLDSRV=change-me-please
OBJELITH_TIER_COLD=arn:objelith:s3::COLDSRV:cold
```

`objelith admin config` lists the remotes and tiers, where each was set, and hides their secrets.

## What moves

A version moves when a rule's `Transition` or `NoncurrentVersionTransition` matches it and it is:

- larger than 128 KiB, because smaller objects live with the metadata;
- not encrypted, because the tier would receive the plain data;
- not a delete marker, and not tiered already.

## When the tier is down

Local objects are not affected. A read of a tiered version answers `503 ServiceUnavailable` until
the tier is back, and transitions wait for the next lifecycle run.

## Limits

- There is no restore step and no read cache: every read of a tiered version goes to the remote.
- objelith cannot move a version back to local disks.
- Copying a tiered version with CopyObject is refused with `403 InvalidObjectState`. Download it
  and upload it again.
- A tier name cannot be `STANDARD`. Rules that name a tier that does not exist are refused.
- `connection-rm remote` is refused while a tier uses that remote. Remove the tier first.
