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
sudo install objelith-v1.0.2-linux-amd64/objelith /usr/local/bin/
objelith admin restart
```

`objelith admin restart` stops the node as on SIGTERM, then starts the binary now at its path
with the same arguments and environment. It reads `OBJELITH_ENDPOINT`, `OBJELITH_ACCESS_KEY` and
`OBJELITH_SECRET_KEY` to reach the node. If a service manager such as systemd runs objelith,
restart the service instead.

## Docker

Pull the new tag and recreate the container with the same volumes and settings:

```bash
docker pull ghcr.io/painhardcore/objelith:1.0.2
docker rm -f objelith
docker run -d --name objelith ... ghcr.io/painhardcore/objelith:1.0.2
```

## Clusters

Upgrade one node at a time. After each node restarts, wait until it can take writes again
before you move to the next:

```bash
OBJELITH_ENDPOINT=http://node2:9000 objelith admin health
```

The command exits with an error while the node is not ready.

With the new binary in place on every node, you can restart them all from one: click **Restart**
in the **Nodes** table of the console's **Overview** page, or name the node:

```bash
OBJELITH_ENDPOINT=http://node1:9000 objelith admin restart node2:9000
```

The table shows the version each node runs. Nodes on 1.0.2 or older show as `Unknown`, and you
restart those on the node itself.
