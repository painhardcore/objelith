---
title: Versioning
description: Keep every version of every object, undo overwrites and deletes, and leave scratch paths out.
---

With versioning on, a bucket keeps every version of an object. An overwrite adds a version, and
a delete adds a delete marker that hides the object without removing anything. You can read any
old version, and undo a delete by removing its marker.

Turn it on when people or programs can overwrite or delete data by mistake. Versioning is also
required for [Object Lock](../object-lock/), [replication](../../manage/replication/) and
[site replication](../../manage/site-replication/).

## Turn it on

```sh
mc mb local/docs
mc version enable local/docs
mc version info local/docs
```

With curl, this is the standard `PutBucketVersioning` request:

```sh
s3 -X PUT -d '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>' 'http://localhost:9000/docs?versioning'
```

A bucket starts unversioned. Once on, versioning can be suspended but never turned back off.
While it is suspended, a write replaces the single `null` version of a key and older versions
stay as they were.

## Work with versions

```sh
echo v1 > report.txt; mc cp report.txt local/docs/report.txt
echo v2 > report.txt; mc cp report.txt local/docs/report.txt
mc rm local/docs/report.txt
mc ls --versions local/docs/report.txt
```

The listing shows two versions and a delete marker on top. `mc undo` removes the marker, which
brings the object back:

```sh
mc undo local/docs/report.txt
mc cat local/docs/report.txt
```

To read an older version, pass its id: `s3 'http://localhost:9000/docs/report.txt?versionId=<id>'`.
To delete a version for good, delete it by id. Deleting by id is the only way data leaves a
versioned bucket, apart from [lifecycle rules](../../manage/lifecycle/) and
[batch jobs](../../manage/batch-jobs/).

Old versions count towards the bucket's usage and [quota](../quotas/). A lifecycle rule with
`NoncurrentVersionExpiration` keeps their number in check.

## Leave scratch paths out

Some tools write many temporary keys, such as Spark's `_temporary/` directories, and versions of
them only take space. Excluded prefixes keep versioning on for the bucket but not for keys under
those prefixes. They behave as if versioning were suspended: one `null` version per key.

```sh
s3 -X PUT -d '<VersioningConfiguration><Status>Enabled</Status><ExcludedPrefixes><Prefix>tmp/</Prefix></ExcludedPrefixes><ExcludedPrefixes><Prefix>jobs/*/_temporary/</Prefix></ExcludedPrefixes><ExcludeFolders>true</ExcludeFolders></VersioningConfiguration>' 'http://localhost:9000/docs?versioning'
s3 'http://localhost:9000/docs?versioning'
```

- Up to 10 prefixes. A `*` in a prefix matches any characters.
- `ExcludeFolders` leaves out keys that end in `/`, which tools write as folder markers.
- Each request replaces the list, so a request without `ExcludedPrefixes` clears it.
- Suspending versioning clears the list too: send it again when you turn versioning back on.
- Exclusions need versioning enabled, and a bucket with Object Lock cannot have them.

This is a MinIO extension that the AWS SDKs do not model, so send it with curl, `mc` or the
console.

## Limits

- Versioning cannot be suspended while the bucket has Object Lock, replication rules, or while
  [site replication](../../manage/site-replication/) is on.
- MFA delete is not supported:

```sh
s3 -X PUT -d '<VersioningConfiguration><Status>Enabled</Status><MfaDelete>Enabled</MfaDelete></VersioningConfiguration>' 'http://localhost:9000/docs?versioning'   # fails: 501 NotImplemented
```
