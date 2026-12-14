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
| `OBJELITH_SCRUB_HOURS` | `168` | hours between scrubs. `0` turns scrubbing off. Read at startup. |
| `OBJELITH_SCRUB_MIBPS` | `64` | read budget in MiB/s, shared by all disks. Changes live with `objelith admin set`. |

Raise the budget if you have more data than a week covers; lower it if scrubs slow down
clients. In a cluster, the leader scrubs every pool. A scrub also deletes shard files that no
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

objelith takes a disk offline when an operation on it fails, and keeps serving from the
others. It probes offline disks every few seconds and brings them back when they work again, then
checks every object for shards the disk missed. The disk's copy of the metadata catches up at
the next restart.

To replace a disk, mount the new, empty drive at the old path and restart objelith. At
startup it prepares the empty disk, copies the metadata onto it and rebuilds its shards. A disk
replaced while the server runs is not prepared until that restart.

Writing an object's shards needs as many online disks as there are data shards, plus one when
data and parity are equal: 3 of 4 disks with 2 + 2. With fewer, uploads of objects over 128 KiB
fail, and reads go on while enough shards are left. See [Troubleshooting](../troubleshooting/).
