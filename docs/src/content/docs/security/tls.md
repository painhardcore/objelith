---
title: TLS
description: Serve HTTPS with your own certificate or one from Let's Encrypt, reload certificates without a restart, and encrypt traffic between nodes.
---

Serve objelith over HTTPS whenever clients reach it over a network you do not control. TLS
protects keys, data and presigned links in transit. You also need it to use the
[console](../../run/console/) from another host, because browsers sign requests only on HTTPS
pages, and for bucket policies that check `aws:SecureTransport`.

objelith serves TLS itself. A reverse proxy in front works too, but then
`aws:SecureTransport` and `aws:SourceIp` describe the proxy's connection, not the client's.

## Use your own certificate

Point objelith at a PEM certificate chain, leaf first, and its key:

```bash
OBJELITH_TLS_CERT=/etc/objelith/cert.pem OBJELITH_TLS_KEY=/etc/objelith/key.pem objelith /data
```

Both must be set together. The S3 port and the console port then serve HTTPS only, with TLS 1.2
or 1.3, and plain HTTP on those ports stops working.

objelith reloads the files without a restart. On a new connection, at most every 10 seconds, it
checks whether the files changed and loads the new pair. If the new pair is broken or does not
match, it keeps the old one and logs `keeping the old TLS certificate`. This works with
certbot, cert-manager or any tool that replaces the files.

`objelith admin tls` shows where the certificate comes from, its names, issuer and dates:

```json
{"source":"files","certificate":{"names":["localhost"],"issuer":"Test-CA","not_before":1797237650000,"not_after":1799829650000}}
```

When `OBJELITH_TLS_CERT` is set, `objelith admin` on the same host connects to
`https://127.0.0.1:<port>`, so the certificate needs `127.0.0.1` among its names, or set
`OBJELITH_ENDPOINT` to `https://` and a name it has.

## Get certificates from Let's Encrypt

objelith can get and renew certificates by itself over ACME:

```bash
OBJELITH_LISTEN=0.0.0.0:443 \
OBJELITH_TLS_ACME_DOMAINS=s3.example.com \
OBJELITH_TLS_ACME_EMAIL=ops@example.com \
objelith /data
```

- Each name must resolve to this server, and the CA must reach its TLS port. objelith answers
  the TLS-ALPN-01 challenge on that port, so it needs no port 80. Let's Encrypt checks this
  challenge on port 443 only, so listen on 443 or forward 443 to the S3 port.
- Wildcard names are refused, because they need a DNS challenge.
- The account key and certificate are stored in `acme/` on the first disk, so a restart does not
  order a new certificate.
- objelith renews in the window the CA suggests, or when a third of the certificate's life is
  left. It checks every 12 hours and retries 15 minutes after a failure, keeping the old
  certificate meanwhile. `objelith admin tls-renew` renews now.
- `OBJELITH_TLS_ACME_DIRECTORY` picks another ACME CA, such as Let's Encrypt staging or your
  own. Trust a private CA with `OBJELITH_TLS_CA`.

ACME and certificate files cannot be used together. In a cluster, each node gets its own
certificate.

## Trust for outgoing connections

objelith connects out to other nodes, replication sites, Vault, webhooks and event brokers,
your identity provider, and migration sources. It trusts the system's CA bundle, or the file in
`SSL_CERT_FILE`, plus the PEM certificates in `OBJELITH_TLS_CA`. Set `OBJELITH_TLS_CA` when any
of those uses a private CA.

## TLS between nodes

In a cluster, nodes send shards, metadata and their node key to each other. Give each disk an
`https://` URL and a certificate to every node:

```bash
OBJELITH_TLS_CERT=/etc/objelith/cert.pem OBJELITH_TLS_KEY=/etc/objelith/key.pem \
OBJELITH_TLS_CA=/etc/objelith/ca.pem \
objelith 'https://node{1...4}.example.com:9000/data{1...2}'
```

Each node checks the others' certificates against the host names in the URLs. With `http://`
URLs, objelith logs a warning at startup that this traffic is not encrypted. See
[Cluster](../../run/cluster/).

## Settings

| Setting | Default | |
|---|---|---|
| `OBJELITH_TLS_CERT`, `OBJELITH_TLS_KEY` | | PEM certificate chain and key |
| `OBJELITH_TLS_ACME_DOMAINS` | | names to get certificates for, comma-separated |
| `OBJELITH_TLS_ACME_EMAIL` | | contact address for the CA |
| `OBJELITH_TLS_ACME_DIRECTORY` | Let's Encrypt | the ACME CA's directory URL |
| `OBJELITH_TLS_CA` | | extra CA certificates to trust, PEM |

These are read at startup. HTTP/2 and client certificates are not supported.
[SFTP](../sftp/) uses SSH's own encryption.
