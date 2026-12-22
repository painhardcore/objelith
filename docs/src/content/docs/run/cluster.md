---
title: Disks and clusters
description: How objelith spreads data over disks and nodes, and how to run a cluster.
---

objelith takes its disks as arguments. One server can run on one disk, on many disks, or as
one node of a cluster where every node lists every disk.

## Disks

```bash
objelith /mnt/disk1 /mnt/disk2 /mnt/disk3 /mnt/disk4
objelith '/mnt/disk{1...4}'   # the same four disks
```

`{1...4}` expands to 1, 2, 3 and 4. Quote it so your shell leaves it alone.

Each object is cut into data shards and parity shards, one shard per disk (Reed-Solomon
erasure coding). Any parity's worth of disks can fail and every object stays readable. Every
read checks each shard's checksum and rebuilds a damaged or missing shard from the others. A
scrub also reads every shard once a week and repairs what it finds.

The default parity follows the number of disks in the pool:

| Disks | Parity | Disks that can fail |
|---:|---:|---:|
| 1 | 0 | 0 |
| 2-3 | 1 | 1 |
| 4-5 | 2 | 2 |
| 6-7 | 3 | 3 |
| 8 or more | 4 | 4 |

The table counts failures that reads survive. Writing shards needs one disk more when data and
parity are equal, so a pool of 4 disks takes uploads with 3 online. See
[Self-healing](../healing/).

Set `OBJELITH_PARITY` before the first start to choose another. A pool keeps its parity for
good. Every disk also holds a full copy of the metadata.

### Keep a failed mount from starting an empty server

On empty disks, objelith creates a new pool and logs `created a new, empty pool on` with their
names. If no drive got mounted at boot, the empty mount points look the same, and the server would
start with no buckets. After the first start, set `OBJELITH_CREATE_POOLS=off`. objelith then exits
with an error instead. Unset it to add a pool, or to start a cluster node whose disks are all new.

## Clusters

Give every node the same list of disks, as URLs. Each node finds its own disks in the list: a
URL whose host is this machine and whose port is this node's `OBJELITH_LISTEN` port. A host name
that does not resolve is taken for another node's, so a node starts while others are missing from
DNS.

```bash
# on node1, node2 and node3:
OBJELITH_ACCESS_KEY=admin OBJELITH_SECRET_KEY=... OBJELITH_NODE_SECRET=... \
  objelith 'http://node{1...3}:9000/data{1...2}'
```

That is one pool of 6 disks with 3 parity shards, so any one node can go down. Raft keeps the
metadata the same on every node, so any node serves any request.

To try it on one machine, `docker/compose.yml` in the repository starts this three-node cluster:

```bash
printf 'OBJELITH_SECRET_KEY=%s\nOBJELITH_NODE_SECRET=%s\n' \
  "$(head -c 24 /dev/urandom | base64)" "$(head -c 24 /dev/urandom | base64)" > docker/.env
docker compose -f docker/compose.yml up -d
```

### Security between nodes

Nodes send each other a key with every request, derived from `OBJELITH_NODE_SECRET`, or from
the root secret key if it is not set. Use a node secret of its own: then the root keys open
nothing on the node API.

Over `http://` URLs, shards, Raft messages and that key cross the network unencrypted, and whoever
reads the key can use the node API. Use `https://` URLs
and set `OBJELITH_TLS_CERT` and `OBJELITH_TLS_KEY` on every node, or keep the nodes on a network
you trust.

To change the node secret without downtime, restart each node with the new
`OBJELITH_NODE_SECRET` and the old one in `OBJELITH_NODE_SECRET_PREVIOUS`. Remove the old one once
every node runs with the new secret.

### Console

Set `OBJELITH_CONSOLE_LISTEN` on every node, or only on those you want to open the
[console](../console/) on. Each serves the whole cluster's buckets and settings, and its
**Overview** page lists every node with its version and progress.

The charts add up all nodes. On **Metrics** and **Trace**, pick one node to find the slow one, then
record its CPU profile on the **Health** page. The charts leave out nodes on 1.0.2 or older, and
the page names them.

Behind a load balancer, send each browser to the same node every time. Otherwise "this node"
changes from one request to the next.

### Replace a node's first disk

Any other disk of a node can be replaced while the node runs: see
[Self-healing](../healing/#disks-that-fail). The first disk also holds the node's Raft state in
`raft/`: the votes it cast and the latest metadata changes. If that disk fails, the node answers
`503` until a restart, and the other nodes go on without it. With a new first disk it refuses to
start, because a node that forgot its votes could help elect a second leader.

If you can still read the old disk, copy its `raft` directory to the new one and start the node.
If not, start the node over with empty disks:

1. Check that every other node is up: `/_health` on each answers `ok`.
2. Stop the node and empty all of its disks.
3. Start it. It copies the metadata from the leader, and its shards are rebuilt from the other
   nodes.

Do this for one node at a time, and wait until the log of the last one shows no more `rebuilt`
lines. The shards on the emptied disks are gone, so until then the cluster survives fewer failures.

## Pools

Each argument with a `{...}` range is a pool. A cluster grows by adding a pool: restart every
node with the new argument added to the end.

```bash
objelith 'http://node{1...3}:9000/data{1...2}' 'http://node{4...6}:9000/data{1...2}'
```

To remove a pool, move its data to the others first:

```bash
objelith admin pools                 # each pool's tag, disks, free space and contents
objelith admin decommission <tag>    # move that pool's objects to the other pools
```

While it drains, the pool takes no new objects. Once `objelith admin pools` reports its
`removal` as `ready`, restart the nodes without it.

## Health and repair

| Command | What it shows |
|---|---|
| `objelith admin health` | Whether this node can take writes. |
| `objelith admin pools` | Each pool's disks, free space and contents. |
| `objelith admin inspect <bucket> <key>` | Where each shard of an object is, and whether it is intact. |
| `objelith admin speedtest` | Write and read speed of each disk. |
| `objelith admin diagnostics` | A zip of everything to send when reporting a problem. |
