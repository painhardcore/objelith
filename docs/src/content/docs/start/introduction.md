---
title: What objelith is
description: What objelith does, when it fits, and the few ideas you need before you start.
---

objelith is an object store with the Amazon S3 API. It is one program that serves the S3 API, a
web console and an admin API. Code written for Amazon S3 or MinIO works with objelith once you
change the endpoint.

You can run it on a laptop with one disk, or on a rack of servers that keeps your data readable
when disks and whole machines fail. You use the same binary and the same commands either way.

## When objelith fits

- You want S3 storage on your own hardware: a home lab, a CI cache, backups, a private cloud, an
  air-gapped site.
- You run MinIO and want to move to an open-source server with every feature included.
  `objelith import` copies your buckets, with every version, tag and lock.
- You need storage that survives failed disks without RAID. objelith spreads each object over
  your disks with erasure coding and repairs damaged copies on its own.
- You want to run one small program. It keeps its metadata on its own disks and needs no external
  database.

## When it does not fit

- Your clients only use virtual-hosted-style URLs, such as `https://photos.s3.example.com/key`.
  objelith serves path-style URLs, such as `https://s3.example.com/photos/key`. Every AWS SDK can
  use path-style addressing. See [Connect an application](../connect/).
- You need MinIO's admin API, such as `mc admin` or MinIO's Kubernetes operator. objelith has its
  own admin CLI. The [mc guide](../../guides/mc/) maps each `mc admin` command to its objelith
  equivalent.
- You want to run the server natively on Windows or macOS. The server runs on Linux. On other
  systems, run the Docker image.

## Ideas to know first

**Disks.** You start objelith with a list of directories, one per drive. objelith calls each of
them a disk. One disk works. More disks add room and protect you from failures.

**Erasure coding.** With more than one disk, objelith cuts each object into data shards and parity
shards, and puts one shard on each disk. Any parity's worth of disks can fail and every object
stays readable. With 4 disks, objelith uses 2 data and 2 parity shards, so any 2 disks can fail and
you can store 2 disks' worth of data. [Disks and clusters](../../run/cluster/) has the full table.

**Nodes and pools.** A cluster is several servers, called nodes, that share one set of disks.
Each node holds a full copy of the metadata, and any node answers any request. A pool is a group
of disks that objects are spread across. You grow a cluster by adding a pool.

**Buckets, objects and versions.** These work as in Amazon S3. A bucket holds objects by key.
With versioning on, a bucket keeps every older version of an object.

**Users and policies.** The keys you start the server with belong to the root user. Create a user
for each application and give it a policy that allows only what it needs.

## Ports

| Port | What answers |
|---|---|
| 9000 | The S3 API. The admin API (`/_admin/`), metrics (`/_metrics`) and health checks (`/_health`) use this port too. |
| 9001 | The web console. The Docker image turns it on. With the binary, set `OBJELITH_CONSOLE_LISTEN=0.0.0.0:9001`. |

## Where to go next

| You want to | Read |
|---|---|
| Try it on your machine in five minutes | [Quick start](../quick-start/) |
| Point an application or SDK at objelith | [Connect an application](../connect/) |
| Install it on a server | [Install](../install/), then [Disks and clusters](../../run/cluster/) |
| Move off MinIO | [Migrate from MinIO](../../guides/migrate/) |
| Look up a setting | [Configuration](../../reference/configuration/) |
