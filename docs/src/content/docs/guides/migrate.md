---
title: Migrate from MinIO
description: Copy buckets from MinIO or any S3 server into objelith with every version.
---

`objelith import` copies buckets from another S3 server into a running objelith over the S3
API. It works with MinIO, Silo, another objelith, or any S3 server.

For each object it copies every version in order, delete markers included, with its metadata,
tags, retention, legal hold and encryption mode. Objects uploaded in parts are copied part by
part, so their ETags stay the same and clients that compare ETags see no change. Bucket settings
come across after the objects, so policies, default encryption or default retention don't
change the copies.

## 1. Start objelith

Start objelith next to MinIO, on other disks and another port. See [Install](../../start/install/).

## 2. Copy the buckets

```sh
export OBJELITH_SOURCE_ACCESS_KEY=minio-admin OBJELITH_SOURCE_SECRET_KEY=...
export OBJELITH_ACCESS_KEY=admin OBJELITH_SECRET_KEY=...
objelith import http://minio:9000 http://objelith:9000
```

The source's keys come from `OBJELITH_SOURCE_ACCESS_KEY` and `OBJELITH_SOURCE_SECRET_KEY`, and
objelith's from `OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY`. Name buckets after the two URLs
to copy only those:

```sh
objelith import http://minio:9000 http://objelith:9000 photos backups
```

`OBJELITH_IMPORT_JOBS` sets how many objects are copied at once per bucket, 16 by default.

## 3. Copy what changed, then switch

Run the same command again to copy what was written since. A rerun resumes where the last one
stopped and doesn't duplicate versions. When the source no longer changes, run it once more,
then point your clients at objelith.

## What doesn't come across

Users, policies and their keys live in MinIO's admin API, which objelith doesn't serve. Create
them again with `objelith admin user-add` and `objelith admin policy-add`. Policies use the same AWS
JSON format, so MinIO policy files that only grant `s3:` actions work as they are. See the [admin CLI](../../reference/admin-cli/)
and [Using the mc client](../mc/) for the commands that replace `mc admin`.
