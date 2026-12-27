---
title: Monitoring
description: Health checks for load balancers and orchestrators, Prometheus metrics, disk speed tests, CPU profiles and a diagnostics bundle.
---

## Health checks

Three endpoints answer without signing, on the S3 port:

| Endpoint | `200 ok` when | Use it for |
|---|---|---|
| `/_health/live` | the process answers | a liveness probe: restart the process if it fails |
| `/_health` | the node can take writes: every pool has enough disks online, enough disks hold current metadata, a leader is known and has committed an entry, and the Raft log is not held up by a slow disk | a load balancer or readiness probe |
| `/_health/read` | every pool has enough disks online to read, a leader is known and has committed an entry, and the Raft log is not held up | routing reads to a node that cannot write |

When a check fails, it answers `503` with the reasons, one per line:

```sh
curl -si http://localhost:9000/_health
```

```text
HTTP/1.1 503 Service Unavailable
content-type: text/plain

pool 7c1e has 2 disks online; writes need 3
```

`objelith admin health` runs the same check as `/_health` and exits non-zero on failure, for
scripts and container health checks.

## Metrics

`/_metrics` serves Prometheus metrics in the text format:

```sh
curl -s http://localhost:9000/_metrics | grep -E '^objelith_(disk_online|leader|buckets)'
```

| Metric | |
|---|---|
| `objelith_requests_total` | S3 requests by `api`, `method` and `code` |
| `objelith_unset_settings_total` | requests by `api` that read a bucket or object setting that was never made: 404s above, but not failures |
| `objelith_request_duration_seconds` | histogram of the time to the response head, by `api` |
| `objelith_received_bytes_total`, `objelith_sent_bytes_total` | request and response body bytes |
| `objelith_requests_rate_limited_total`, `objelith_requests_throttled_total` | requests refused by [rate limits](../../security/rate-limits/) and by `OBJELITH_MAX_REQUESTS` |
| `objelith_disk_online` | 1 or 0 for each disk |
| `objelith_data_shards`, `objelith_parity_shards` | each pool's erasure coding |
| `objelith_shards_rebuilt_total`, `objelith_blobs_beyond_repair_total`, `objelith_scrubs_total` | [healing](../healing/) |
| `objelith_leader` | 1 on the node that leads the cluster |
| `objelith_commit_ops_total`, `objelith_commit_batches_total` | metadata changes and the batches that committed them |
| `objelith_events_queued`, `objelith_events_parked` | [event](../../manage/events/) records and [replication](../../manage/replication/) jobs waiting, and set aside |
| `objelith_read_events_dropped_total`, `objelith_audit_dropped_total`, `objelith_access_log_dropped_total` | records dropped because their target fell too far behind |
| `objelith_buckets` | number of buckets |
| `objelith_bucket_usage_bytes`, `objelith_bucket_objects` | per bucket, with the token only |
| `objelith_uptime_seconds`, `objelith_resident_memory_bytes` | the process |

Each node serves its own metrics, so scrape every node.

### Protect metrics with a token

Without a token, anyone who reaches the port can read `/_metrics`, but disks are numbered
instead of named and per-bucket metrics are left out. Set a token to require it and get
everything:

```sh
objelith admin set OBJELITH_METRICS_TOKEN metrics-token-123
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:9000/_metrics
curl -s -H 'Authorization: Bearer metrics-token-123' http://localhost:9000/_metrics | grep '^objelith_disk_online'
```

A Prometheus job for it:

```yaml
scrape_configs:
  - job_name: objelith
    authorization:
      credentials: metrics-token-123
    static_configs:
      - targets: ['node1:9000', 'node2:9000', 'node3:9000']
    metrics_path: /_metrics
```

### Alerts worth having

- `objelith_disk_online == 0` for more than a few minutes: a disk failed.
- `increase(objelith_blobs_beyond_repair_total[1h]) > 0`: objects lost more shards than the
  parity.
- `/_health` failing on a node.
- `sum(objelith_leader) == 0` across a cluster: no leader, so writes stop.
- `objelith_events_parked > 0`: a target refuses records. See `objelith admin queue`.
- A rising share of `code=~"5.."` in `objelith_requests_total`.

The console's **Overview** and **Metrics** pages chart the same data without Prometheus.

## Usage and capacity

```sh
objelith admin usage | jq -c '.[] | {bucket, bytes, objects, quota}'
objelith admin pools | jq -c '.[] | {pool, online, data_shards, parity_shards, free_bytes, total_bytes}'
```

`usage` lists each bucket's bytes, object versions, quota and which features it uses. `pools`
lists each pool's disks, how many are online, and its free and total bytes. `objelith admin duplicates` estimates how much data is stored more than once.

## Measure disks

`objelith admin speedtest` writes and reads a file on each disk, one at a time, and reports the
speed. It uses 256 MiB per disk by default, or the MiB you give, up to 1024:

```sh
objelith admin speedtest 16 | jq -c '.[] | {disk, write_mibps: (.write_bps / 1048576 | floor), read_mibps: (.read_bps / 1048576 | floor)}'
```

For S3 throughput, use a load tool such as warp.

## When something is wrong

| Command | What you get |
|---|---|
| `objelith admin logs` | each node's last 1,000 log messages, then new ones, as JSON lines |
| `objelith admin trace` | every request as it is answered, as JSON lines |
| `objelith admin profile [seconds]` | the busiest functions over 10 to 30 seconds, and a flame graph in `objelith-profile.svg` |
| `objelith admin diagnostics [seconds]` | a zip with every node's system details, settings (secrets hidden), recent messages and metrics, and the cluster's state. With seconds, a CPU profile too. |

Attach the diagnostics zip when you report a problem. [Logs and auditing](../logs/) covers
`logs`, `trace` and `watch`, and [Troubleshooting](../troubleshooting/) common problems.
