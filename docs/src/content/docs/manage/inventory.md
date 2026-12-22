---
title: Inventory reports
description: Get a daily or weekly list of a bucket's objects as CSV, Parquet or ORC files, ready for DuckDB, Spark or a spreadsheet.
---

An inventory report lists every object in a bucket, or every version, with the fields you choose,
and writes the list as files into another bucket. Use it to audit what is stored and how, to find
large or unencrypted objects, or to load the list into DuckDB, Athena or Spark. Listing a big
bucket with the API page by page is slow; reading a report is not.

## Set up a report

The destination bucket must exist and belong to the same owner:

```sh
mc mb local/photos
mc mb local/reports
echo a > a.txt
mc cp a.txt local/photos/a.txt
s3 -X PUT -d '<InventoryConfiguration><Id>weekly</Id><IsEnabled>true</IsEnabled><Destination><S3BucketDestination><Bucket>arn:aws:s3:::reports</Bucket><Format>CSV</Format><Prefix>inventory</Prefix></S3BucketDestination></Destination><IncludedObjectVersions>Current</IncludedObjectVersions><OptionalFields><Field>Size</Field><Field>LastModifiedDate</Field><Field>ETag</Field><Field>StorageClass</Field></OptionalFields><Schedule><Frequency>Weekly</Frequency></Schedule></InventoryConfiguration>' 'http://localhost:9000/photos?inventory&id=weekly'
```

The first report arrives within a minute, then one each day or week. If a report fails, its
files are removed and the next attempt comes an hour later. To get one now:

```sh
objelith admin inventory-run photos weekly
mc ls -r local/reports
```

```text
inventory/photos/weekly/2026-12-14T04-16Z/manifest.checksum
inventory/photos/weekly/2026-12-14T04-16Z/manifest.json
inventory/photos/weekly/data/2749b502-49a0-4864-8096-75ae52215447.csv.gz
inventory/photos/weekly/hive/dt=2026-12-14-04-16/symlink.txt
```

`s3 'http://localhost:9000/photos?inventory'` lists a bucket's reports, and a DELETE with
`&id=weekly` removes one.

## The files

Each run writes data files and a `manifest.json` that lists them, as S3 does. The manifest has
the format, the column names in `fileSchema`, and each file's key, size and MD5.
`manifest.checksum` is the MD5 of the manifest. The `hive/` folder lets Hive-style tools find
each run's files by date.

| Format | Data files |
|---|---|
| `CSV` | gzipped, no header row, every value quoted, keys URL-encoded as S3 does. Up to 1,000,000 rows per file. |
| `Parquet`, `ORC` | typed columns with snake_case names, such as `last_modified_date`, and keys as they are. Up to 100,000 rows per file. |

The columns are `Bucket` and `Key`, then `VersionId`, `IsLatest` and `IsDeleteMarker` when the
report includes all versions, then the optional fields you asked for, in S3's order:

```text
"photos","a.txt","2","2026-12-14T04:16:58.442Z","STANDARD","60b725f10c9c85c70d97880dfe8191b3"
```

## Options

| Element | Values |
|---|---|
| `Format` | `CSV`, `Parquet` or `ORC` |
| `IncludedObjectVersions` | `Current` or `All` |
| `Frequency` | `Daily` or `Weekly` |
| `Filter/Prefix` | only keys with this prefix |
| `OptionalFields` | `Size`, `LastModifiedDate`, `StorageClass`, `ETag`, `IsMultipartUploaded`, `EncryptionStatus`, `ObjectLockRetainUntilDate`, `ObjectLockMode`, `ObjectLockLegalHoldStatus`, `ChecksumAlgorithm`, `BucketKeyStatus`, `ReplicationStatus`, `IntelligentTieringAccessTier`, `ObjectAccessControlList`, `ObjectOwner` |

`EncryptionStatus` is `NOT-SSE`, `SSE-S3`, `SSE-KMS` or `SSE-C`. `StorageClass` is `STANDARD` or the
name of the [tier](../tiering/) the object moved to. `ReplicationStatus`,
`IntelligentTieringAccessTier`, `ObjectAccessControlList` and `ObjectOwner` are always empty, and
`BucketKeyStatus` is always `DISABLED`.

## Limits

- The destination is written as `arn:aws:s3:::<bucket>`, without a key.
- The `JSON` format and destination `Encryption` are not supported. To encrypt the reports, give
  the destination bucket default encryption.
- The `Id` in the body must match the `id` in the URL.
