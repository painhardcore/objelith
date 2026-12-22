---
title: Self-healing
description: How objelith finds and repairs missing or damaged shards, when it scrubs, and how to check an object's shards yourself.
---

objelith splits each object into data and parity shards, one per disk, and stores a checksum
with every block of each shard. It repairs shards in three ways, all in the background:

| When | What happens |
|---|---|
| A read finds a missing or damaged data shard | The read rebuilds the block from the other shards and answers correctly. The healer then rebuilds the shard on its disk. |
| A disk comes back after it was offline, or writes missed a disk | The healer checks every object and rebuilds the shards that disk missed. |
| Every week | A scrub reads every shard, parity included, checks its checksums and rebuilds the damaged ones. |

Reads use the data shards only, so damaged parity is found by the scrub, or by a read once a
data shard fails too. As long as no more disks are damaged than the parity, every object reads
correctly while repairs run.

Objects of up to 128 KiB have no shards: every node keeps them whole in its metadata, on each of
its disks. Every week each node reads all of them, and rewrites those that are damaged on one disk
from another disk, or from another node. A read that finds a damaged copy starts the same repair.

## Check an object

`objelith admin inspect` reads a version's shards and reports where each one is and whether it
is intact:

```sh
mc mb local/photos
head -c 3000000 /dev/urandom > big.bin
mc cp big.bin local/photos/big.bin
objelith admin inspect photos big.bin | jq -r '.blobs[].shards[] | "\(.shard) \(.parity) \(.state)"'
```

`state` is `ok`, `missing` or `corrupt`. [Watch a disk fail](../../start/disk-failure/) shows
inspect, reads and repairs with two disks destroyed.

## Scrubbing

A scrub reads every shard on every disk, so it also finds damage on data nobody reads, such as
bits that rot on an old backup. It reads at most `OBJELITH_SCRUB_MIBPS` across all disks, 64 MiB/s
by default. At that pace a week covers about 38 TiB of shards, while it takes only a fraction of
one hard disk's bandwidth.

| Setting | Default | |
|---|---|---|
| `OBJELITH_SCRUB_HOURS` | `168` | hours between scrubs, also across restarts. `0` turns scrubbing off. Read at startup. |
| `OBJELITH_SCRUB_MIBPS` | `64` | read budget in MiB/s, shared by all disks. Changes live with `objelith admin set`. |

Raise the budget if you have more data than a week covers; lower it if scrubs slow down
clients. In a cluster, the leader scrubs every pool, and each node its own small objects. A scrub also deletes shard files that no
object refers to any more, such as those left by an upload that crashed.

Each scrub logs a line such as:

```text
objelith: scrubbed 1 blobs, rebuilt 2 shards, 0 blobs beyond repair, read 5.7 MiB in 0.1 s (63.4 MiB/s)
```

## Watch repairs

| Metric | |
|---|---|
| `objelith_shards_rebuilt_total` | shards rebuilt by reads, the healer and scrubs |
| `objelith_blobs_beyond_repair_total` | objects with more damaged shards than parity |
| `objelith_scrubs_total` | completed scrubs |
| `objelith_disk_online` | 1 for each online disk, 0 for each offline one |

Alert when `objelith_blobs_beyond_repair_total` grows or a disk stays offline. The log names
each object that could not be repaired. See [Monitoring](../monitoring/).

## Disks that fail

objelith takes a disk offline when an operation on it fails, and keeps serving from the others. It
also checks every disk each 30 seconds, and takes one offline if its free space cannot be read, or
if the drive was unmounted or replaced. Every 5 seconds it probes the offline disks, also those
that were missing when objelith started, such as a drive that got mounted late:

- A disk that works again comes back online. objelith recreates any shard folders that are
  missing, then checks every object for shards the disk missed, even while other disks are offline.
- A disk that is now empty, as after a replacement, is formatted as the disk it replaces, comes
  back online and gets its shards rebuilt.

A server with a single disk does not probe it. Fix the disk and restart objelith.

In a cluster, a broken disk takes only itself offline: the node's other disks stay in use. The
node that owns the disk probes it, and the other nodes use it again once that node finds it
working. If a node does not answer at all, the others take all its disks offline until it does.

## Disks that fill up

objelith keeps 5% of each disk free, 1 GiB at most, so that deletes still work on a full disk. A
disk with less free space takes no new shards. It stays online, serves reads, and gets the shards
it missed once it has room again. When too few disks have room for a write, uploads fail with
`507 InsufficientStorage`, while reads and deletes go on. Delete objects or add a
[pool](../cluster/) to make room.

If something else fills the disk completely, its metadata can no longer be written. objelith then
stops using that copy, and refreshes it from another disk once there is room. With a single
disk, writes and deletes stop: free some space and restart objelith.

## Replace a disk

To replace a disk, mount the new, empty drive at the old path while objelith runs. Within about
35 seconds objelith notices, prepares the new drive, copies the metadata onto it and starts
rebuilding shards. It does not prepare an empty directory on the system disk in place of a
mounted drive, because that means the mount failed.

Every disk also holds a copy of the metadata. When a disk comes back, or a new one takes its
place, objelith copies the metadata onto it from another disk while reads and writes go on. The
log says `has current metadata again` when the copy is done.

On a single server, writes need current metadata on as many disks as shard writes need, 3 of 4
with 2 + 2. With fewer, writes get `503` and `/_health` says why, until enough disks are back and
have their copy. Only if every disk failed at once is there no current copy left to start from:
restart objelith then, and it works out at startup which disk is ahead.

Writing an object's shards needs as many online disks as there are data shards, plus one when
data and parity are equal: 3 of 4 disks with 2 + 2. With fewer, uploads of objects over 128 KiB
fail with `503`, and reads go on while enough shards are left. See [Troubleshooting](../troubleshooting/).
