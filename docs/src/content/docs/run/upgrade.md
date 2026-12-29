---
title: Upgrade
description: Move a server or a cluster to a new objelith release.
---

Every release reads disks written by any earlier 1.x release: the
[storage format](../../reference/storage-format/) is frozen. An upgrade swaps the binary and
restarts the server. There is no migration step.

On SIGTERM, objelith takes no new requests and gives those in flight up to 5 seconds to finish.
A transfer that takes longer is cut off, and the client must send it again.

## Release binary

Replace the binary, then tell the server to restart from the new one:

```bash
sudo install objelith-v1.3.0-linux-amd64/objelith /usr/local/bin/
objelith admin restart
```

`objelith admin restart` stops the node as on SIGTERM, then starts the binary now at its path
with the same arguments and environment. It reads `OBJELITH_ENDPOINT`, `OBJELITH_ACCESS_KEY` and
`OBJELITH_SECRET_KEY` to reach the node. If a service manager such as systemd runs objelith,
restart the service instead.

## Docker

Pull the new tag and recreate the container with the same volumes and settings:

```bash
docker pull ghcr.io/painhardcore/objelith:1.3.0
docker rm -f objelith
docker run -d --name objelith ... ghcr.io/painhardcore/objelith:1.3.0
```

## Clusters

Upgrade one node at a time. After each node restarts, wait until it can take writes again
before you move to the next:

```bash
OBJELITH_ENDPOINT=http://node2:9000 objelith admin health
```

The command exits with an error while the node is not ready.

A node that leads the cluster hands leadership to another before it stops, so writes and reads go
on without waiting for an election. Clients may see a few `503` answers at that moment, which S3
SDKs retry. Both nodes must run 1.2.0 or newer for this. While either runs an older release,
stopping the leader interrupts writes and reads for 1 to 2 seconds.

Until the last node of a cluster is upgraded from 1.0.2 or older, the cluster takes replicas from
another server as 1.0.2 does: the one that arrives last wins, not the newest. `site-resync` leaves
out delete markers until then, so run it after the upgrade.

With the new binary in place on every node, you can restart them all from one: click **Restart**
in the **Nodes** table of the console's **Overview** page, or name the node:

```bash
OBJELITH_ENDPOINT=http://node1:9000 objelith admin restart node2:9000
```

The table shows the version each node runs. Nodes on 1.0.2 or older show as `Unknown`, and you
restart those on the node itself.

## Go back to an older release

You can go back from 1.3.0 to 1.2.1, 1.2.0 or 1.1.0 the way you upgraded: put the older binary back and restart. In
a cluster, do it one node at a time. The rest of this section is about 1.0.2 and older.

In a cluster, you can put 1.0.2 back on a node as long as another node still runs it. Once every node
is upgraded, do not start 1.0.2 or older on any of them again: that node would apply some writes
differently, and no longer hold the same data as the others.

A single server can go back to 1.0.2 until it takes a replica from another server, through bucket or
site replication. After that, 1.0.2 cannot read its log and does not serve requests. No data is lost:
start the newer release again. 1.0.2 also sets aside deletes that still wait to be replicated:
let the queue empty first.

If you may need to go back later than that, stop the server, or every node, and copy the disks before
you upgrade.
