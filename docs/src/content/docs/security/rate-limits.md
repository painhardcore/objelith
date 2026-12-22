---
title: Rate limits
description: Cap the requests and bytes per second of a bucket, a user, a key or anonymous clients, and cap how many requests a node serves at once.
---

Rate limits stop one application from crowding out the others: a batch job that lists a bucket
in a loop, a crawler on a public bucket, or a tenant that uploads as fast as it can. A request
over a limit gets `503 SlowDown` with a `Retry-After` header. AWS SDKs and mc wait and retry by
themselves.

## Limit a bucket

```sh
mc mb local/media
objelith admin rate bucket media 100
objelith admin usage | jq '.[] | select(.bucket == "media") | {rate, limits}'
```

The bucket now takes at most 100 requests a second, from all clients together. Besides a total,
a limit can cap kinds of requests and bytes a second:

```sh
objelith admin rate bucket media none reads=200 writes=50 lists=5 deletes=10 write-bytes=104857600
```

| Limit | Counts |
|---|---|
| the total (`none` for no total) | every request |
| `reads` | GET and HEAD, listings included |
| `writes` | every other request, deletes included |
| `lists` | listings |
| `deletes` | DELETE and DeleteObjects |
| `read-bytes`, `write-bytes` | bytes a second downloaded or uploaded |

Each `rate` command replaces all limits of its bucket, user or key, so name all the ones you
want. `objelith admin rate bucket media none` removes them all. Every limit must be at least 1.

Upload bytes are counted when the request starts. Download bytes are counted once the size of
the response is known, so one large download can put the bucket in debt, and the requests after
it wait.

## Limit users, keys and anonymous clients

```sh
objelith admin user-add crawler crawler-key crawler-secret-123 readonly
objelith admin rate user crawler 20 lists=2
objelith admin users | jq '.[] | select(.id == "crawler") | {rate, limits}'
```

`rate user` limits the user's own key. Each [extra key](../iam/#extra-keys) has its own
allowance, set with `objelith admin rate key <user> <access-key> ...`. Users from
`OBJELITH_USERS_FILE` get their limits in the file.

Defaults apply to every bucket or key without a limit of its own, and to clients that do not
sign their requests, counted per IP address. They are settings, so they change without a restart:

```sh
objelith admin set OBJELITH_RATE_ANONYMOUS 10
objelith admin set OBJELITH_RATE_BUCKET 500
objelith admin unset OBJELITH_RATE_BUCKET
```

| Setting | Default |
|---|---|
| `OBJELITH_RATE_BUCKET` | requests a second for each bucket without its own limit |
| `OBJELITH_RATE_KEY` | requests a second for each access key without its own limit, root's included |
| `OBJELITH_RATE_ANONYMOUS` | requests a second for each client IP that does not sign |

A request must fit every limit that applies to it: its bucket's, its key's and the defaults.
The admin API, the Iceberg catalog, SSO sign-ins, `/_health` and `/_metrics` are never limited.
[SFTP](../sftp/) requests and browser form uploads are.

## In a cluster

Limits hold for the whole cluster, whichever node clients use: every 100 ms, each node tells the
others what it admitted. A limit can therefore overshoot by what the nodes admit in 100 ms.

## Cap concurrent requests

`OBJELITH_MAX_REQUESTS` caps how many S3 requests one node serves at once, counted until the
response body is sent. Use it to keep a small server responsive under a burst. Up to as many
requests again wait for a turn, for `OBJELITH_MAX_REQUESTS_WAIT_MS` (10000 by default), and get
`503 SlowDown` if none comes. Past that, requests get `503` at once.

```bash
OBJELITH_MAX_REQUESTS=64 objelith /data
```

Both settings are read at startup, and admin requests do not count.

The metrics `objelith_requests_rate_limited_total` and `objelith_requests_throttled_total` count
the requests refused by rate limits and by `OBJELITH_MAX_REQUESTS`. See
[Monitoring](../../run/monitoring/).
