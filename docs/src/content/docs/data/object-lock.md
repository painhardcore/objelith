---
title: Object Lock
description: Make object versions impossible to delete or overwrite until a date, or while a legal hold is on.
---

Object Lock protects object versions from deletion. A locked version cannot be deleted, and its
lock cannot be shortened, until its retention date passes. Use it for backups that ransomware
must not be able to wipe, for records you must keep for a number of years, and for data under
legal hold.

## How it works

Object Lock is a bucket setting, and it needs versioning. Each version can carry two independent
locks:

- **Retention**: a mode and a date. Until the date, nobody can delete the version.
  - In **governance** mode, a user with the `s3:BypassGovernanceRetention` permission can still
    delete the version or shorten its retention, by sending `x-amz-bypass-governance-retention:
    true`. The root user has every permission.
  - In **compliance** mode, nobody can, root included. Retention can only be extended.
- **Legal hold**: on or off, with no date. While it is on, the version cannot be deleted.

A plain DELETE still works on a locked object: it adds a delete marker, which hides the object,
and the locked version stays. A bucket can also set a default retention that applies to each new
version that asks for none.

## Create a bucket with Object Lock

```sh
mc mb --with-lock local/backups
mc retention set --default governance 30d local/backups
mc retention info --default local/backups
```

Object Lock is turned on when you create the bucket, or later with `PutObjectLockConfiguration`
on a bucket with versioning enabled. Once on, it cannot be turned off, and versioning cannot be
suspended.

## Lock a version

```sh
echo 'nightly dump' > dump.sql
mc cp dump.sql local/backups/dump.sql
mc retention info local/backups/dump.sql
mc legalhold set local/backups/dump.sql
mc legalhold info local/backups/dump.sql
```

The upload got the bucket's default retention of 30 days. Deleting that version by id is
refused:

```sh
v=$(mc stat --json local/backups/dump.sql | jq -r .versionID)
s3 -X DELETE "http://localhost:9000/backups/dump.sql?versionId=$v"   # fails: 403 AccessDenied
```

With curl, set retention while you upload with `x-amz-object-lock-mode` and
`x-amz-object-lock-retain-until-date`, sent together:

```sh
until=$(date -u -d '+1 day' +%Y-%m-%dT%H:%M:%SZ)
s3 -T dump.sql -H 'x-amz-object-lock-mode: COMPLIANCE' -H "x-amz-object-lock-retain-until-date: $until" http://localhost:9000/backups/kept.sql
```

## Permissions

Setting a lock needs its own permission on top of `s3:PutObject`, as in S3:

| To | The user needs |
|---|---|
| Upload with retention headers, or change retention | `s3:PutObjectRetention` |
| Set or clear a legal hold | `s3:PutObjectLegalHold` |
| Shorten governance retention or delete through it | `s3:BypassGovernanceRetention` |

## Limits

- Default retention is a whole number of days, up to 36500, or of years, up to 100. A year counts
  as 365 days.
- A retention date must be in the future.
- Retention headers and legal holds are refused on a bucket without Object Lock:
  `400 InvalidRequest`.
- A bucket with Object Lock cannot have [versioning exclusions](../versioning/#leave-scratch-paths-out).
- Changing the mode of a version whose retention has not passed counts as shortening it, so
  moving from governance to compliance needs the bypass header. In Amazon S3 it does not.
