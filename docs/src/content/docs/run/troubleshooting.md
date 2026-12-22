---
title: Troubleshooting
description: What common errors from objelith mean, and how to fix them.
---

Start with three commands. They show most problems:

```bash
curl -s http://localhost:9000/_health        # can this node take writes? If not, why
objelith admin logs                          # recent warnings from every node
objelith admin trace | jq -c 'select(.status >= 400)'   # failing requests as they happen
```

## The server does not start

objelith prints the reason and exits. Common ones:

| Message | Fix |
|---|---|
| `OBJELITH_ACCESS_KEY must be set` | Set the root user's keys, `OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY`. |
| `OBJELITH_ACCESS_KEY must not be empty and OBJELITH_SECRET_KEY must have at least 8 characters` | Use a longer secret. |
| `the set has 4 disks, but 3 were given` | Start with every disk the set was created with, in the same order. A missing disk must still be listed. Mount an empty one at its path. |
| `no disk of /mnt/disk1, /mnt/disk2 holds a pool, and OBJELITH_CREATE_POOLS=off` | Mount the drives. To create a new pool, unset `OBJELITH_CREATE_POOLS`. |
| `OBJELITH_LISTEN 0.0.0.0:9000: Address already in use (os error 98)` | Another process uses the port. Stop it, or change `OBJELITH_LISTEN`. |
| `the Raft state is missing (term 0), but this node applied entries up to term 7` | The node's first disk was lost or replaced. See [Replace a node's first disk](../cluster/#replace-a-nodes-first-disk). |
| `user bob has an unknown policy mypolicy` | Users in `OBJELITH_USERS_FILE` can only name the built-in policies. See [Users from a file](../../security/iam/#users-from-a-file). |
| `OBJELITH_TLS_CERT and OBJELITH_TLS_KEY must be set together` | Set both, or neither. |
| `OBJELITH_SCRUB_MIBPS: "0" is not a positive number` | A setting has a value it does not accept. [Configuration](../../reference/configuration/) lists them. |

## Requests fail with 403

| Code | Cause | Fix |
|---|---|---|
| `SignatureDoesNotMatch` | The secret key is wrong, or a proxy changed the request. | Check the secret. A proxy must pass the `Host` header and the path through unchanged. |
| `InvalidAccessKeyId` | The access key does not exist, or its user is disabled, or the extra key expired. | Check `objelith admin users`. |
| `RequestTimeTooSkewed` | The client's clock is more than 15 minutes off. | Sync the clock with NTP. |
| `AccessDenied` | A policy does not allow the request, or a bucket policy denies it. | See below. |

To find out why a request is denied, watch it with `objelith admin trace`. Its record shows the
API, the bucket, the key and the user. Then check that user's policies and groups with
`objelith admin users`, and the bucket's policy, ACLs and public access block. A
[user with policies](../../security/iam/#users-without-policies) does not own its buckets: its
policies must allow each action. [Bucket policies and ACLs](../../security/bucket-access/#bucket-policies)
describes the order in which objelith decides.

## Every bucket is gone after a restart

If the log says `created a new, empty pool on`, the server found empty disks at its paths. Most
likely the drives did not get mounted. Stop the server, mount them and start it again. Data on the
drives is untouched, but anything written in the meantime is in the empty directories under the
mount points. [Set `OBJELITH_CREATE_POOLS=off`](../cluster/#keep-a-failed-mount-from-starting-an-empty-server)
to make the server refuse such a start.

## Requests fail with 404 NoSuchBucket

The client sends virtual-hosted-style requests, with the bucket in the host name. Turn on
path-style addressing. See [Connect an application](../../start/connect/).

## Requests fail with 503 SlowDown

A [rate limit](../../security/rate-limits/) or `OBJELITH_MAX_REQUESTS` refused the request. The
response has a `Retry-After` header, and SDKs retry by themselves. `objelith admin usage` and
`objelith admin users` show the limits. The metrics `objelith_requests_rate_limited_total` and
`objelith_requests_throttled_total` show which kind is refusing.

## Uploads fail with 503 ServiceUnavailable

Too few disks can take the write. The error message says which of two cases it is.

`only 2 of 4 disks took the write; it needs 3` means too few disks are online for shards. The
log names the disks that went offline:

```text
objelith: warning: disk /data/disk3 is offline until it passes a probe: No such file or directory (os error 2)
```

Fix the disks or mount new ones at their paths. objelith probes offline disks every 5 seconds
and takes them back, or prepares new ones, by itself. `objelith admin pools` shows how many disks
each pool has online. Reads keep working while enough shards are left.

`only 2 of 4 disks hold current metadata; writes need 3` means more disks failed than writes
allow. `/_health` and the log say the same:

```text
objelith: warning: writes stop: only 2 of 4 disks hold current metadata; writes need 3
```

Fix or replace the disks here too. objelith copies the metadata onto them, and logs `writes go on`
with the first write after that. If the message ends with `restart objelith once the disks work`,
every disk failed at once and no current copy is left to start from. Restart, and objelith works
out which disk is ahead.

In a cluster, a node whose metadata log failed answers `writes have stopped until a restart`. Fix
the disk and restart that node. See [Self-healing](../healing/#disks-that-fail).

## Uploads fail with 507 InsufficientStorage

Too few disks have room: objelith keeps 5% of each disk free, 1 GiB at most, so that deletes still
work. Delete objects, or add disks as a new pool. See
[Disks that fill up](../healing/#disks-that-fill-up).

## Downloads fail with 503 ServiceUnavailable or 500 InternalError

`only 1 of 4 disks are online; reads need 2` with a 503 means too few disks of the object's pool
are online. Bring the disks back, and the object can be read again.

A 500 means that enough disks are online, but too many of them have lost or damaged their shard
of this object. The log names the object's blob:

```text
objelith: warning: InternalError /photos/cat.jpg: blob 019b31c0f5a27c10b8a1b3f0f4f0a7d2: block 0 has only 1 of the 2 intact shards it needs
```

[`objelith admin inspect`](../../reference/admin-cli/) shows which disks hold the shards. When
the disks with the missing ones cannot come back, restore the object from a replica or a backup.

objelith answers with these errors when the start of the object cannot be read. When a later
part cannot, the status is sent already, so the connection closes before the whole body went
out, and the log says `read failed`. Clients see that as a download cut short.

## Buckets cannot be created in a region

```text
InvalidLocationConstraint: The specified location-constraint is not valid: this server's region is eu-west-1
```

With `OBJELITH_REGION` set, a bucket's location must be that region. Create the bucket without
a location, or with that one. Signatures for any region are accepted either way.

## Other common problems

| Problem | Cause |
|---|---|
| `400 QuotaExceeded` on upload | The bucket is at its [quota](../../data/quotas/). |
| `409 BucketNotEmpty` on delete | Delete the objects first, and in a versioned bucket every version. `mc rb --force` does both. |
| `403 AccessDenied` deleting a version | [Object Lock](../../data/object-lock/) retention or a legal hold protects it. |
| The console's Sign in button is disabled | The page is plain HTTP from another host. Use [TLS](../../security/tls/) or an SSH tunnel. See [Console](../console/). |
| Replication or events stopped | Run `objelith admin queue` to see waiting and set-aside jobs with their errors. |
| Lifecycle rules do nothing yet | Days end at midnight UTC, so a 1-day rule removes an object written on Monday after midnight between Tuesday and Wednesday. The leader checks once an hour. See [Lifecycle](../../manage/lifecycle/). |

## Report a problem

`objelith admin diagnostics` writes a zip with what the maintainers need: every node's system
details, settings with secrets hidden, recent messages, metrics and the cluster's state. Attach
it to an issue on GitHub.
