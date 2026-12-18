---
title: Install
description: Run objelith from the Docker image, the release binary, or source.
---

objelith is one binary for Linux on amd64 and arm64. Pick the way that fits how you run
services.

## Docker image

```bash
docker pull ghcr.io/painhardcore/objelith:1.0.1
```

The image holds the server with its console built in. It serves S3 on port 9000 and the
console on port 9001, and stores data in `/data`. Pass disks as arguments to use other paths:

```bash
docker run -d -p 9000:9000 -p 9001:9001 \
  -e OBJELITH_ACCESS_KEY=admin -e OBJELITH_SECRET_KEY=change-me-please \
  -v /mnt/disk1:/disk1 -v /mnt/disk2:/disk2 \
  ghcr.io/painhardcore/objelith:1.0.1 /disk1 /disk2
```

Tags follow the release: `1.0.1` for one release, `1.0` for the newest patch of 1.0, and
`latest` for the newest release.

For Docker or Kubernetes secrets, give any variable as a file: `OBJELITH_SECRET_KEY_FILE=/run/secrets/objelith`
sets `OBJELITH_SECRET_KEY` from that file.

## Release binary

Download the archive for your CPU from the
[releases page](https://github.com/painhardcore/objelith/releases), check it and unpack it:

```bash
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.0.1/objelith-v1.0.1-linux-amd64.tar.gz
curl -LO https://github.com/painhardcore/objelith/releases/download/v1.0.1/objelith-v1.0.1-linux-amd64.tar.gz.sha256
sha256sum -c objelith-v1.0.1-linux-amd64.tar.gz.sha256
tar xzf objelith-v1.0.1-linux-amd64.tar.gz
sudo install objelith-v1.0.1-linux-amd64/objelith /usr/local/bin/
```

The binary needs glibc 2.35 or newer: Ubuntu 22.04, Debian 12, RHEL 10 and later. Each
archive has a build provenance attestation. To verify it:

```bash
gh attestation verify objelith-v1.0.1-linux-amd64.tar.gz --repo painhardcore/objelith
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
