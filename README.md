# objelith

**Object storage, reengineered.**

objelith is a **fast, S3-compatible object storage server** in a single Rust binary. Run it
on one disk or on a whole cluster. It's an open-source **alternative to MinIO** with no paid tier:
every feature is in this repo.

- **Up to 4x faster than MinIO** on small objects, in a quarter of the memory
- **One binary, zero dependencies.** No JVM, no external database, no sidecars.
- **Cluster-ready.** Erasure coding survives lost disks and nodes. Raft keeps metadata consistent.
- **Built-in web console** for buckets, users, policies and monitoring
- **Your data stays readable.** The storage format is frozen, so every future release reads today's disks.

## Get started in 30 seconds

```sh
docker run -d -p 9000:9000 -p 9001:9001 \
  -e OBJELITH_ACCESS_KEY=admin -e OBJELITH_SECRET_KEY=change-me-please \
  -v objelith-data:/data ghcr.io/painhardcore/objelith
```

S3 API on **:9000**, console on **:9001**. Any S3 SDK, `aws` CLI or `mc` works out of the box.

Need a cluster? `docker compose -f docker/compose.yml up -d` starts three nodes that keep
serving when one goes down.

## Performance

A cluster of four nodes with 2 vCPUs each, measured on objelith 1.2.0. Higher is better.

| | **objelith** | Silo (MinIO fork) | RustFS | Garage |
|---|---:|---:|---:|---:|
| GET 64 KiB (obj/s) | **16,093** | 2,485 | 1,737 | 2,836 |
| PUT 64 KiB (obj/s) | **843** | 391 | 375 | 526 |
| GET 8 MiB (MiB/s) | 900 | **954** | 574 | 643 |
| PUT 8 MiB (MiB/s) | **384** | 286 | 186 | 148 |
| Mixed load (ops/s) | **2,771** | 854 | 850 | 1,519 |

A single server with one CPU core and 1 GiB of RAM, measured on objelith 1.0 with
[warp](https://github.com/minio/warp). Higher is better, except memory.

| | **objelith** | MinIO | RustFS | Garage |
|---|---:|---:|---:|---:|
| GET 64 KiB (obj/s) | **6,336** | 1,399 | 2,431 | 780 |
| PUT 64 KiB (obj/s) | **1,352** | 419 | 428 | 269 |
| GET 8 MiB (MiB/s) | **842** | 570 | 353 | 188 |
| PUT 8 MiB (MiB/s) | **250** | 215 | 139 | 54 |
| Mixed load (ops/s) | **6,316** | 1,606 | 2,472 | 1,772 |
| Idle memory (MiB) | 116 | 476 | 212 | **9** |

[How we measured, and where objelith is behind](https://painhardcore.github.io/objelith/v1.2.0/reference/benchmarks/)

## Everything you need, built in

**Full S3 API.** Versioning, Object Lock, multipart uploads, presigned URLs, CORS, static websites.

**Security.** IAM users, groups and policies. Single sign-on through OpenID Connect.
Encryption with SSE-S3, SSE-C and SSE-KMS backed by HashiCorp Vault. Automatic TLS from Let's Encrypt.

**Data management.** Lifecycle rules, tiering to cheaper storage, bucket and site replication,
inventory reports, quotas.

**Analytics.** S3 Select over CSV, JSON and Parquet. A built-in **Apache Iceberg** catalog.

**Events.** Notifications to webhooks, Kafka, NATS, MQTT, Redis, PostgreSQL and AMQP, delivered at least once.

**Operations.** Prometheus metrics, audit and access logs, one-command diagnostics, SFTP access.

**Easy migration.** `objelith import` copies your buckets from MinIO or any S3 server, every version included.

## Docs

**[painhardcore.github.io/objelith](https://painhardcore.github.io/objelith/)**: install, clusters,
configuration, migration from MinIO, and the docs for every release.

Prefer binaries? Every [release](https://github.com/painhardcore/objelith/releases) ships
archives for Linux amd64 and arm64, with checksums and build provenance.

## License

**Apache 2.0.** Free for any use, commercial included.
