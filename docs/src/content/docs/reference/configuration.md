---
title: Configuration
description: Every environment variable objelith reads, with its default and what it does.
---

objelith has no configuration file. The server reads environment variables when it starts, and
takes its disks as arguments:

```sh
objelith <disk>...
```

Some settings can also change while the server runs:

- `objelith admin set NAME value` changes the settings marked **set** below on every node, with
  no restart. `objelith admin unset NAME` returns one to its default.
- `objelith admin connection-add` adds or changes remote servers, tiers and event targets on
  every node, with no restart.
- A variable set in the environment always wins. `admin set` refuses a name the environment
  sets.

Any variable can come from a file: `OBJELITH_SECRET_KEY_FILE=/run/secrets/key`
sets `OBJELITH_SECRET_KEY` to the file's contents (for the server and `objelith admin` /
`import` commands alike). Do not set both a variable and its `_FILE` counterpart at the same
time, and don't use `_FILE` for variables whose value is already a path, such as
`OBJELITH_TLS_CERT` or `OBJELITH_USERS_FILE`.

## Server

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_ACCESS_KEY` | required | Access key of the root user. |
| `OBJELITH_SECRET_KEY` | required | Secret key of the root user, at least 8 characters. Changing it ends every SSO session. |
| `OBJELITH_LISTEN` | `0.0.0.0:9000` | Address of the S3 API, as `ip:port`. Cluster nodes also talk to each other here. |
| `OBJELITH_PARITY` | by disk count | Parity shards for a new pool: 1 disk gets 0, 2-3 get 1, 4-5 get 2, 6-7 get 3, 8 or more get 4. At most half the pool's disks. Fixed once the pool exists. |
| `OBJELITH_CREATE_POOLS` | `on` | `off` refuses to start when none of the server's disks in a pool holds one yet, as when no drive got mounted. Set it once the pools exist. |
| `OBJELITH_CACHE_MIB` | `64` | Metadata cache per disk, in MiB. |
| `OBJELITH_USERS_FILE` | none | Path to a JSON file of extra users, loaded at startup: an array of `{"id", "access_key", "secret_key", "policies"}`. |
| `OBJELITH_REGION` | `us-east-1` | Region that bucket locations report. When set, creating a bucket in another region is refused. **set** |
| `OBJELITH_WEBSITE_DOMAIN` | off | Serves bucket websites at `<bucket>.<domain>`. **set** |
| `OBJELITH_REMOVE_GRACE_SECS` | `300` | How long the shards of a deleted object stay on disk, so reads in progress can finish. |
| `OBJELITH_SCRUB_HOURS` | `168` | How often a scrub reads every shard and repairs damaged ones. `0` turns it off. |
| `OBJELITH_SCRUB_MIBPS` | `64` | Read budget of a scrub, in MiB/s, shared by all disks. **set** |

## Cluster

See [Disks and clusters](../../run/cluster/) for how nodes find each other.

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_NODE_SECRET` | derived from the root secret | Secret the nodes authenticate to each other with, at least 16 characters. Same on every node. |
| `OBJELITH_NODE_SECRET_PREVIOUS` | none | An old node secret still accepted, to change the node secret one node at a time. |
| `OBJELITH_VOTERS` | nodes of the first pool | How many nodes vote in Raft, counted from the start of the endpoint list. Cannot change after the first start. |
| `OBJELITH_RAFT_KEEP_MIB` | `64` | Raft log kept in memory for nodes that fall behind, in MiB. While a node recovers from a snapshot, the leader keeps up to 8 times as much. |

## TLS

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_TLS_CERT` | none | PEM certificate chain. Turns on HTTPS for S3, the console and node traffic. Reloaded when the file changes. |
| `OBJELITH_TLS_KEY` | none | PEM private key for `OBJELITH_TLS_CERT`. |
| `OBJELITH_TLS_ACME_DOMAINS` | none | Comma-separated domains. Gets certificates from Let's Encrypt automatically and renews them. The CA must reach the server's TLS port. Use instead of `OBJELITH_TLS_CERT`. |
| `OBJELITH_TLS_ACME_EMAIL` | none | Contact address for the ACME CA. |
| `OBJELITH_TLS_ACME_DIRECTORY` | Let's Encrypt | Directory URL of another ACME CA, such as a staging or private one. |
| `OBJELITH_TLS_CA` | none | Extra CA certificates to trust for outgoing connections: other nodes, remotes, event targets, Vault, the OIDC issuer. |
| `SSL_CERT_FILE` | system bundle | Replaces the system CA bundle for outgoing connections. |

## Console and SFTP

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_CONSOLE_LISTEN` | off (`0.0.0.0:9001` in Docker) | Address of the web console. An empty value turns it off. |
| `OBJELITH_SFTP_LISTEN` | off | Address of the SFTP server, such as `0.0.0.0:8022`. Users log in with an access key as user name and its secret key as password. |
| `OBJELITH_SFTP_HOST_KEY` | required with SFTP | Path to the server's OpenSSH private key, made with `ssh-keygen -t ed25519 -N '' -f FILE`. |

## Encryption

SSE-C needs no setup. SSE-S3 and SSE-KMS need either a local secret or HashiCorp Vault.

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_KMS_SECRET` | none | Base64 of 32 random bytes. The keys that protect each object's data key derive from it. Never change it: objects encrypted under it would become unreadable. |
| `OBJELITH_KMS_VAULT_ENDPOINT` | none | Vault address, such as `https://vault:8200`. Vault's Transit engine then protects data keys. |
| `OBJELITH_KMS_VAULT_TOKEN` | none | Vault token. Use this or AppRole. |
| `OBJELITH_KMS_VAULT_APPROLE_ID` | none | AppRole role id. |
| `OBJELITH_KMS_VAULT_APPROLE_SECRET` | none | AppRole secret id. |
| `OBJELITH_KMS_VAULT_KEY` | `objelith-sse-s3` | Transit key for SSE-S3, created when first needed. |
| `OBJELITH_KMS_VAULT_MOUNT` | `transit` | Path of the Transit engine. |
| `OBJELITH_KMS_VAULT_NAMESPACE` | none | Vault Enterprise namespace. |

## Single sign-on

All of these can change with `objelith admin set`. See [Single sign-on](../../guides/sso/).

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_OIDC_ISSUER` | off | OpenID Connect issuer URL. Turns on STS `AssumeRoleWithWebIdentity` and "Sign in with SSO" in the console. |
| `OBJELITH_OIDC_CLIENT_ID` | required with SSO | This server's client id at the issuer. |
| `OBJELITH_OIDC_CLIENT_SECRET` | none | Client secret, for issuers that need one. |
| `OBJELITH_OIDC_CLAIM` | `policy` | Token claim that names the session's IAM policies. |
| `OBJELITH_OIDC_POLICY` | none | Policies for tokens whose claim names none. Without it, such tokens get no keys. |
| `OBJELITH_OIDC_SCOPES` | `openid profile email` | Scopes the console asks for. |
| `OBJELITH_OIDC_REDIRECT_URI` | from the request | Console callback URL as the browser sees it. Set it behind a reverse proxy. |

## Event targets

A bucket's notification configuration names a target by its ARN,
`arn:objelith:sqs::<ID>:<kind>`. `<ID>` is any name made of letters, digits and `_`. Each
target can also be added at runtime: `objelith admin connection-add kafka orders brokers=... topic=...`
uses the field names in the last column.

Delivery is at least once and in order. Records wait in the metadata through restarts and
target outages.

### Webhook

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_<ID>` | `endpoint` | URL that records are POSTed to. Required. |
| `OBJELITH_NOTIFY_WEBHOOK_AUTH_TOKEN_<ID>` | `auth_token` | Sent as a bearer token. |

### Kafka

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_KAFKA_BROKERS_<ID>` | `brokers` | Comma-separated `host:port` list. Required. |
| `OBJELITH_NOTIFY_KAFKA_TOPIC_<ID>` | `topic` | Topic. Records go to partition 0, which keeps them in order. Required. |
| `OBJELITH_NOTIFY_KAFKA_TLS_<ID>` | `tls` | `on` connects over TLS. |
| `OBJELITH_NOTIFY_KAFKA_SASL_USERNAME_<ID>` | `sasl_username` | Turns on SASL login. |
| `OBJELITH_NOTIFY_KAFKA_SASL_PASSWORD_<ID>` | `sasl_password` | SASL password. |
| `OBJELITH_NOTIFY_KAFKA_SASL_MECHANISM_<ID>` | `sasl_mechanism` | `PLAIN` (default), `SCRAM-SHA-256` or `SCRAM-SHA-512`. |

### NATS

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_NATS_ADDRESS_<ID>` | `address` | `host:port`. Required. |
| `OBJELITH_NOTIFY_NATS_SUBJECT_<ID>` | `subject` | Subject. Required. |
| `OBJELITH_NOTIFY_NATS_TOKEN_<ID>` | `token` | Token login. |
| `OBJELITH_NOTIFY_NATS_USERNAME_<ID>` | `username` | User login, with the password. |
| `OBJELITH_NOTIFY_NATS_PASSWORD_<ID>` | `password` | Password. |
| `OBJELITH_NOTIFY_NATS_TLS_<ID>` | `tls` | `on` forces TLS. TLS is also used when the server requires it. |
| `OBJELITH_NOTIFY_NATS_JETSTREAM_<ID>` | `jetstream` | `on` publishes to JetStream: a record counts as sent once a stream stores it, and a record sent twice is stored once. |

### MQTT

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_MQTT_ADDRESS_<ID>` | `address` | `host:port`. Required. |
| `OBJELITH_NOTIFY_MQTT_TOPIC_<ID>` | `topic` | Topic, without `+` or `#`. Required. |
| `OBJELITH_NOTIFY_MQTT_QOS_<ID>` | `qos` | `0` or `1` (default). |
| `OBJELITH_NOTIFY_MQTT_TLS_<ID>` | `tls` | `on` connects over TLS. |
| `OBJELITH_NOTIFY_MQTT_USERNAME_<ID>` | `username` | Login. |
| `OBJELITH_NOTIFY_MQTT_PASSWORD_<ID>` | `password` | Login. |

### Redis

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_REDIS_ADDRESS_<ID>` | `address` | `host:port`. Required. |
| `OBJELITH_NOTIFY_REDIS_KEY_<ID>` | `key` | Key the records go to. Required. |
| `OBJELITH_NOTIFY_REDIS_FORMAT_<ID>` | `format` | `access` (default) appends every record to a list. `namespace` keeps a hash of the latest record per object. |
| `OBJELITH_NOTIFY_REDIS_TLS_<ID>` | `tls` | `on` connects over TLS. |
| `OBJELITH_NOTIFY_REDIS_USERNAME_<ID>` | `username` | AUTH user. |
| `OBJELITH_NOTIFY_REDIS_PASSWORD_<ID>` | `password` | AUTH password. |

### PostgreSQL

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_POSTGRES_ADDRESS_<ID>` | `address` | `host:port`. Required. |
| `OBJELITH_NOTIFY_POSTGRES_DATABASE_<ID>` | `database` | Database. Defaults to the user name. |
| `OBJELITH_NOTIFY_POSTGRES_TABLE_<ID>` | `table` | `table` or `schema.table`, created if missing. Required. |
| `OBJELITH_NOTIFY_POSTGRES_FORMAT_<ID>` | `format` | `access` (default) adds a row per event. `namespace` keeps one row per object. |
| `OBJELITH_NOTIFY_POSTGRES_TLS_<ID>` | `tls` | `on` connects over TLS. |
| `OBJELITH_NOTIFY_POSTGRES_USERNAME_<ID>` | `username` | Login. |
| `OBJELITH_NOTIFY_POSTGRES_PASSWORD_<ID>` | `password` | Login. |

### AMQP

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_NOTIFY_AMQP_ADDRESS_<ID>` | `address` | `host:port`. Required. |
| `OBJELITH_NOTIFY_AMQP_VHOST_<ID>` | `vhost` | Virtual host, `/` by default. |
| `OBJELITH_NOTIFY_AMQP_EXCHANGE_<ID>` | `exchange` | Exchange. Empty uses the default exchange, and the routing key then names a queue that objelith declares. |
| `OBJELITH_NOTIFY_AMQP_EXCHANGE_TYPE_<ID>` | `exchange_type` | When set, declares the exchange with this type, such as `direct` or `topic`. |
| `OBJELITH_NOTIFY_AMQP_ROUTING_KEY_<ID>` | `routing_key` | Routing key. A record no queue takes counts as failed. |
| `OBJELITH_NOTIFY_AMQP_TLS_<ID>` | `tls` | `on` connects over TLS. |
| `OBJELITH_NOTIFY_AMQP_USERNAME_<ID>` | `username` | Login. |
| `OBJELITH_NOTIFY_AMQP_PASSWORD_<ID>` | `password` | Login. |

## Replication and tiering

A remote is another S3 server: objelith, MinIO, AWS or any other. Replication rules and tiers
name a remote's bucket as `arn:objelith:s3::<ID>:<bucket>`. Remotes and tiers can also be added
with `objelith admin connection-add remote` and `connection-add tier`.

| Variable | Field | What it does |
|---|---|---|
| `OBJELITH_REMOTE_ENDPOINT_<ID>` | `endpoint` | URL of the remote server, such as `https://backup:9000`. An IPv6 address goes in brackets: `http://[fd00::1]:9000`. |
| `OBJELITH_REMOTE_ACCESS_KEY_<ID>` | `access_key` | Access key at the remote. |
| `OBJELITH_REMOTE_SECRET_KEY_<ID>` | `secret_key` | Secret key at the remote. |
| `OBJELITH_TIER_<CLASS>` | `arn` | Makes storage class `<CLASS>` a bucket on a remote, which lifecycle rules can move versions to. Reads of moved versions go through objelith. |

Site replication, which mirrors everything to another objelith, has no variable. Turn it on with
`objelith admin site-set <remote>`.

## Logs and metrics

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_AUDIT_WEBHOOK_ENDPOINT` | off | URL that gets a JSON record of every S3 request, in batches of up to 100. Records beyond 10,000 waiting are dropped. |
| `OBJELITH_AUDIT_WEBHOOK_AUTH_TOKEN` | none | Bearer token for the audit webhook. |
| `OBJELITH_AUDIT_BUCKET` | off | Existing bucket that also gets the audit records, as JSON lines. The console's audit page reads them. **set**, applies after restart |
| `OBJELITH_AUDIT_BUCKET_SECS` | `60` | How often each node writes audit records to the bucket, in whole seconds. **set**, applies after restart |
| `OBJELITH_ACCESS_LOG_SECS` | `300` | How often server access logs reach their target buckets, in whole seconds. **set**, applies after restart |
| `OBJELITH_METRICS_TOKEN` | none | Bearer token that `/_metrics` then requires. With it, metrics also name buckets and disks. **set** |

## Limits

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_MAX_REQUESTS` | no limit | S3 requests served at once. Others wait, then get `503 SlowDown`. |
| `OBJELITH_MAX_REQUESTS_WAIT_MS` | `10000` | How long a request waits for its turn. |
| `OBJELITH_RATE_BUCKET` | no limit | Requests per second for each bucket without its own limit, across the cluster. **set** |
| `OBJELITH_RATE_KEY` | no limit | Requests per second for each access key without its own limit. **set** |
| `OBJELITH_RATE_ANONYMOUS` | no limit | Requests per second for each client IP that does not sign. **set** |

Per-bucket and per-user limits are set with `objelith admin rate`.

## Command-line tools

`objelith admin` and `objelith import` read these, along with `OBJELITH_ACCESS_KEY`,
`OBJELITH_SECRET_KEY`, `OBJELITH_REGION` and `OBJELITH_TLS_CA`.

| Variable | Default | What it does |
|---|---|---|
| `OBJELITH_ENDPOINT` | `http://127.0.0.1:9000` | Server that `objelith admin` talks to. Follows `OBJELITH_LISTEN` and TLS settings when unset. |
| `OBJELITH_SOURCE_ACCESS_KEY` | required for import | Access key of the server to import from. |
| `OBJELITH_SOURCE_SECRET_KEY` | required for import | Secret key of the server to import from. |
| `OBJELITH_IMPORT_JOBS` | `16` | Objects `objelith import` copies at once per bucket. |
