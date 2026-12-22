---
title: Lifecycle rules
description: Delete objects, old versions, delete markers and abandoned uploads on a schedule, or move them to another storage tier.
---

Lifecycle rules remove data you no longer need, on a schedule, without a cron job of your own.
Typical rules:

- delete everything under `logs/` 30 days after it was written;
- keep the 3 most recent old versions of each object and delete older ones after 7 days;
- remove delete markers once nothing is left behind them;
- abort multipart uploads that nobody finished within a day;
- move objects older than 90 days to a cheaper server. See [Tiering](../tiering/).

## Add rules

```sh
mc mb local/app
mc version enable local/app
mc ilm rule add --prefix logs/ --expire-days 30 local/app
mc ilm rule add --noncurrent-expire-days 7 --noncurrent-expire-newer 3 local/app
mc ilm rule add --expire-delete-marker local/app
mc ilm rule ls local/app
```

Rules use the S3 lifecycle format, so any S3 client can set them. With curl, send the whole
configuration. A new configuration replaces the old one:

```sh
cat > lifecycle.xml <<'EOF'
<LifecycleConfiguration>
  <Rule>
    <ID>logs</ID>
    <Filter><Prefix>logs/</Prefix></Filter>
    <Status>Enabled</Status>
    <Expiration><Days>30</Days></Expiration>
  </Rule>
  <Rule>
    <ID>uploads</ID>
    <Filter><Prefix></Prefix></Filter>
    <Status>Enabled</Status>
    <AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>
  </Rule>
</LifecycleConfiguration>
EOF
s3 -X PUT -T lifecycle.xml 'http://localhost:9000/app?lifecycle'
s3 'http://localhost:9000/app?lifecycle'
```

`mc ilm rule rm --id <id>` removes one rule. `s3 -X DELETE 'http://localhost:9000/app?lifecycle'`
removes them all.

## Actions

| Element | What it removes |
|---|---|
| `Expiration` with `Days` or `Date` | The current version. In a versioned bucket this adds a delete marker, as a DELETE would. |
| `Expiration` with `ExpiredObjectDeleteMarker` | A delete marker with no older versions behind it. |
| `NoncurrentVersionExpiration` | Old versions, a number of days after they stopped being current. `NewerNoncurrentVersions` keeps that many of the newest, and needs `NoncurrentDays` beside it. |
| `AbortIncompleteMultipartUpload` | Multipart uploads not completed within `DaysAfterInitiation`. Its rule, like one with `ExpiredObjectDeleteMarker`, can filter only by prefix. |
| `Transition`, `NoncurrentVersionTransition` | Nothing: they move versions to a [tier](../tiering/). |

objelith also accepts two MinIO extensions:

- `ExpiredObjectAllVersions` inside an `Expiration` with `Days` or `Date`: when the current version
  expires, every version of the key goes, and no delete marker is left.
- `DelMarkerExpiration` with `Days`: once a key's newest version is a delete marker that old, all
  versions of the key go. It takes a prefix filter only.

## Filters

A rule applies to the objects that match all of its filter:

- `Prefix`: keys that start with it;
- `Tag`: objects with that tag, several in an `And`;
- `ObjectSizeGreaterThan` and `ObjectSizeLessThan`: sizes in bytes.

```sh
mc ilm rule add --tags 'stage=draft' --size-gt 1048576 --expire-days 14 local/app
```

## When rules run

The leader node checks every bucket with rules once an hour, and right away when a bucket's rules
change. A day ends at midnight UTC, as in S3: an object written on Monday with a 1-day rule is
removed after midnight between Tuesday and Wednesday. Noncurrent days count from the moment a
newer version replaced the old one.

GET and HEAD responses carry an `x-amz-expiration` header with the date the current version
expires and the rule that will expire it.

## What rules respect

- [Object Lock](../../data/object-lock/): rules never delete a locked version. Expiring a locked
  current version adds a delete marker, as a DELETE would, and the version stays.
- Recent changes: objelith checks each version again just before it deletes it. A version that
  was replaced, retagged or made current in the meantime is left alone.

Expirations do not send [event notifications](../events/) and are not
[replicated](../replication/). Each replica applies its own rules. They do show in
`objelith admin watch`.

For a one-off cleanup, rather than a schedule, use a [batch job](../batch-jobs/).

## Limits

- 1 to 1000 rules per bucket, each with a unique `ID` of at most 255 characters.
- An `Expiration` has `Days` or `Date`, not both. A `Date` must be midnight UTC.
- A `Transition` must name a configured tier, or the rules are refused with `400 InvalidStorageClass`.
