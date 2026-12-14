---
title: Watch a disk fail
description: Run objelith on four disks, destroy two of them while it runs, read your data back, and watch the server rebuild what was lost.
---

This tutorial shows what erasure coding does for you. You run objelith on four disks, store a
file, destroy two of the disks while the server runs, and read the file back unchanged. Then the
server rebuilds what was lost. It takes about five minutes and needs Docker and curl.

The four disks here are four directories in one Docker volume, so nothing real breaks. On a
server, each directory would be a mount point of its own drive.

## 1. Start objelith on four disks

```bash
docker run -d --name objelith-lab -p 9010:9000 \
  -e OBJELITH_ACCESS_KEY=admin -e OBJELITH_SECRET_KEY=change-me-please \
  -v objelith-lab:/data ghcr.io/painhardcore/objelith \
  /data/disk1 /data/disk2 /data/disk3 /data/disk4
docker logs objelith-lab
```

The log shows how objelith will split each object:

```text
objelith: serving 4 disks (2 data + 2 parity shards) on http://0.0.0.0:9000
```

Each object becomes 2 data shards and 2 parity shards, one shard per disk. Any 2 of the 4 shards
are enough to rebuild the object, so any 2 disks can fail.

## 2. Store a file

Make a 10 MB file of random bytes, note its checksum, and upload it:

```bash
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user admin:change-me-please "$@"; }
head -c 10000000 /dev/urandom > big.bin
sha256sum big.bin
s3 -X PUT http://localhost:9010/lab
s3 -T big.bin http://localhost:9010/lab/big.bin
```

`objelith admin inspect` shows where each shard of an object is and whether it is intact. `jq`
picks out the disk and state of each shard:

```bash
docker exec objelith-lab objelith admin inspect lab big.bin \
  | jq -r '.blobs[].shards[] | "\(.disk) \(.state)"'
```

```text
/data/disk1 ok
/data/disk2 ok
/data/disk3 ok
/data/disk4 ok
```

## 3. Destroy two disks

Delete everything on disks 2 and 3 while the server runs:

```bash
docker exec objelith-lab rm -rf /data/disk2 /data/disk3
```

Read the file back and compare the checksum with the one from step 2:

```bash
s3 http://localhost:9010/lab/big.bin | sha256sum
```

The checksums match. objelith read the two shards that were left and rebuilt the file from them.
`inspect` shows the damage:

```text
/data/disk1 ok
/data/disk2 missing
/data/disk3 missing
/data/disk4 ok
```

## 4. Replace the disks

On a real server you would swap the failed drives and mount the new, empty ones at the same
paths. Here, restart the container. objelith finds the two empty disks, prepares them, copies the
metadata onto them and rebuilds the missing shards:

```bash
docker restart objelith-lab
docker logs objelith-lab
```

```text
objelith: warning: disk /data/disk2 missed writes; copying metadata from /data/disk1
objelith: warning: disk /data/disk3 missed writes; copying metadata from /data/disk1
objelith: serving 4 disks (2 data + 2 parity shards) on http://0.0.0.0:9000
objelith: checked 1 blobs, rebuilt 2 shards, 0 blobs beyond repair
```

Run the `inspect` command from step 2 again and every shard is `ok`.

## What happens in production

- **A disk fails while the server runs.** Reads and writes go on while enough disks remain.
  Every read checks each block's checksum. When a read finds a missing or damaged shard, the
  server rebuilds that shard in the background.
- **A disk goes offline and comes back.** The server notices within seconds, checks every object
  and rebuilds the shards the disk missed.
- **You replace a disk.** Mount the new drive at the old path and restart the server, as in
  step 4.
- **Bits rot on a disk nobody reads.** A weekly scrub reads every shard and repairs damaged ones.
  See [Self-healing](../../run/healing/).

## Clean up

```bash
docker rm -f objelith-lab
docker volume rm objelith-lab
```

## Next steps

- [Disks and clusters](../../run/cluster/): how much parity to choose and how to spread disks over
  servers.
- [Connect an application](../connect/) to your server.
