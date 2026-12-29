---
title: Install
description: Run objelith from Docker, Kubernetes Helm, deb/rpm packages, the release binary, or source.
---

objelith is one binary for Linux on amd64 and arm64. Pick the way that fits how you run
services.

## Docker image

```bash
docker pull ghcr.io/painhardcore/objelith:1.3.0
```

The image holds the server with its console built in. It serves S3 on port 9000 and the
console on port 9001, and stores data in `/data`. Pass disks as arguments to use other paths:

```bash
docker run -d -p 9000:9000 -p 9001:9001 \
  -e OBJELITH_ACCESS_KEY=admin -e OBJELITH_SECRET_KEY=change-me-please \
  -v /mnt/disk1:/disk1 -v /mnt/disk2:/disk2 \
  ghcr.io/painhardcore/objelith:1.3.0 /disk1 /disk2
```

Tags follow the release: `1.3.0` for one release, `1.3` for the newest patch of 1.3, and
`latest` for the newest release.

For Docker, Kubernetes or systemd secrets, any variable can be read from a file:
`OBJELITH_SECRET_KEY_FILE=/run/secrets/objelith` sets `OBJELITH_SECRET_KEY` from that file
(in both the server and `objelith admin` / `import` commands).

## Kubernetes (Helm)

Install the official OCI Helm chart from GitHub Container Registry:

```bash
# Single node
helm install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith --create-namespace

# Three-node cluster (2 disks per node, survives losing any node)
helm install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith --create-namespace \
  --set mode=cluster --set replicas=3 --set disksPerNode=2
```

See [Kubernetes](../../run/kubernetes/) for TLS, existing Secrets, Ingress, and Prometheus
`ServiceMonitor` configuration.

## Debian, Ubuntu, Fedora and RHEL packages (.deb / .rpm)

Each release ships `.deb` and `.rpm` packages for amd64 and arm64 with a hardened `systemd`
unit, dedicated `objelith` system user, and `/etc/default/objelith` configuration file.

Debian / Ubuntu:

```bash
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith_1.3.0_amd64.deb
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith_1.3.0_amd64.deb.sha256
sha256sum -c objelith_1.3.0_amd64.deb.sha256
sudo apt install ./objelith_1.3.0_amd64.deb
```

Fedora / RHEL 9+ / Rocky 9+:

```bash
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith-1.3.0-1.x86_64.rpm
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith-1.3.0-1.x86_64.rpm.sha256
sha256sum -c objelith-1.3.0-1.x86_64.rpm.sha256
sudo dnf install ./objelith-1.3.0-1.x86_64.rpm
```

Set `OBJELITH_SECRET_KEY` (and `OBJELITH_DISKS` if using dedicated mounts, owned by
`objelith:objelith`) in `/etc/default/objelith`, then start the service:

```bash
sudo systemctl enable --now objelith
```

## Quick install script

Install the newest Linux binary to `/usr/local/bin` with SHA-256 verification:

```bash
curl -fsSL https://raw.githubusercontent.com/painhardcore/objelith/master/scripts/install.sh | sh
```

Pin a release with `VERSION=v1.3.0`, or choose another directory with `INSTALL_DIR=$HOME/.local/bin`.

## Release binary

Download the archive for your CPU from the
[releases page](https://github.com/painhardcore/objelith/releases), check it and unpack it:

```bash
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith-v1.3.0-linux-amd64.tar.gz
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.3.0/objelith-v1.3.0-linux-amd64.tar.gz.sha256
sha256sum -c objelith-v1.3.0-linux-amd64.tar.gz.sha256
tar xzf objelith-v1.3.0-linux-amd64.tar.gz
sudo install objelith-v1.3.0-linux-amd64/objelith /usr/local/bin/
```

The binary needs glibc 2.34 or newer: Ubuntu 22.04, Debian 12, RHEL 9 / Rocky 9 /
AlmaLinux 9, Amazon Linux 2023 and later. Each archive and package has a build provenance
attestation. To verify it:

```bash
gh attestation verify objelith-v1.3.0-linux-amd64.tar.gz --repo painhardcore/objelith
```

Start it with the disks it should use:

```bash
OBJELITH_ACCESS_KEY=admin OBJELITH_SECRET_KEY=change-me-please \
OBJELITH_CONSOLE_LISTEN=0.0.0.0:9001 \
  objelith '/mnt/disk{1...4}'
```

Outside Docker the console is off until you set `OBJELITH_CONSOLE_LISTEN`.

## From source

You need Rust, cmake and [Bun](https://bun.sh).

```bash
git clone https://github.com/painhardcore/objelith
cd objelith
(cd console && bun install && bun run build)
cargo build --release
```

The binary is `target/release/objelith`. If you skip the console build, the binary works but
serves no console.
