---
title: Using the mc client
---

`mc`, the MinIO client (or `mcli`, Silo's maintained fork), works with objelith for everything
that goes through the S3 API. `scripts/mc-test.sh` runs each command below against a fresh
server and checks the result. It was last run with `mcli` RELEASE.2026-12-07T07-00-00Z.

```sh
mc alias set objelith http://127.0.0.1:9000 "$OBJELITH_ACCESS_KEY" "$OBJELITH_SECRET_KEY"
```

## Commands that work

| Area | Commands |
|---|---|
| Buckets | `mb`, `mb --with-lock`, `ls`, `rb --force` |
| Objects | `cp` (upload, multipart, server-side copy, download, `--attr`), `cat`, `head`, `stat`, `pipe`, `mv`, `rm`, `rm --recursive`, `find`, `du`, `tree`, `diff`, `mirror` |
| Versioning | `version enable`, `version info`, `ls --versions`, `rm --versions`, `undo` |
| Object Lock | `retention set` / `info` (also `--default`), `legalhold set` / `info` |
| Tags | `tag set`, `tag list`, `tag remove`, on objects and buckets |
| Lifecycle | `ilm rule add`, `ilm rule ls`, `ilm rule rm` |
| Access | `anonymous set` / `get` / `set-json` / `get-json`, `share download` (presigned URLs) |
| Encryption | `encrypt set sse-s3`, `encrypt info`, `encrypt clear`, `cp --enc-c` (SSE-C) |
| Queries | `sql` (S3 Select over CSV and JSON, plain or gzip, and Parquet) |
| Notifications | `event add`, `event ls`, `event rm`, with a target configured on the server, such as `arn:objelith:sqs::<ID>:webhook` |
| CORS | `cors set`, `cors get` |

`mc event rm ALIAS/bucket ARN` removes only the rule whose events and filters match the flags
given (`--event`, `--prefix`, `--suffix`). To remove every rule, use `mc event rm ALIAS/bucket --force`.

## `mc admin` and other MinIO-only commands

`mc admin ...`, `mc replicate`, `mc quota`, `mc idp`, `mc support` and `mc ready` use MinIO's
admin and health APIs. objelith does not serve those APIs. Use `objelith admin` instead. It
signs with `OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY` and talks to `OBJELITH_ENDPOINT`.

| `mc` | objelith |
|---|---|
| `mc admin user add ALIAS ak sk` | `objelith admin user-add <id> <ak> <sk> [policy...]` |
| `mc admin user ls` | `objelith admin users` |
| `mc admin user rm` | `objelith admin user-rm <id>` |
| `mc admin user add` for an existing user, to change its secret | `objelith admin user-secret <id>` (a new random secret, shown once) |
| `mc admin user disable` / `enable` | `objelith admin user-disable <id>` / `user-enable <id>` |
| `mc admin user svcacct add --expiry`, `--policy` | `objelith admin key-add <id> [name [days [policy,...]]]`: a key limited to some of its user's policies |
| A user changing its own secret | `POST /_admin/v1/me/secret`, signed with the key to change, or the console's account menu |
| `mc admin policy create` | `objelith admin policy-add <name> <file>` |
| `mc admin policy attach` | `objelith admin user-policies <id> <policy...>` |
| `mc admin policy ls` / `rm` | `objelith admin policies` / `policy-rm <name>` |
| `mc admin group add` / `ls` / `rm` | `objelith admin group-set <name> <id,id,...> [policy...]` / `groups` / `group-rm <name>` |
| `mc admin accesskey create` / `rm` | `objelith admin key-add <id> [name]` / `key-rm <id> <access-key>` |
| `mc quota set ALIAS/bucket --size N` | `objelith admin quota <bucket> <bytes>` |
| `mc admin info`, `mc du` per bucket | `objelith admin usage`, `objelith admin pools` |
| `mc admin config set`, `mc admin config reset` | `objelith admin set <NAME> <value>`, `objelith admin unset <NAME>`: region, website domain, metrics token, scrub speed and the audit and access log settings; `objelith admin config` lists them, and a setting the environment sets can't be changed |
| `mc admin kms key status`, `mc admin kms key list` | `objelith admin encryption`: whether the server secret is set and works, each bucket's default, and the versions and bytes under each key. Any SSE-KMS key id works without creating it (`mc admin kms key create` has nothing to do): each derives its own key from `OBJELITH_KMS_SECRET` |
| `mc admin profile` | `objelith admin profile [seconds]`: samples this node's CPU for 10 seconds, or up to 30, prints the busiest functions and writes a flame graph to `objelith-profile.svg`. CPU only: no memory, goroutine or lock profiles |
| `mc admin inspect` | `objelith admin inspect <bucket> <key> [version]`: the version's record, and where each shard is and whether it is intact, as JSON rather than an encrypted archive |
| `mc admin decommission start` | `objelith admin decommission <pool>` |
| `mc admin trace` | `objelith admin trace` |
| `mc watch ALIAS/bucket` | `objelith admin watch [bucket]` |
| `mc admin logs` | `objelith admin logs` (the node's last 1,000 messages, then new ones) |
| `mc support perf drive` | `objelith admin speedtest [MiB]`: one disk at a time, 256 MiB each or up to 1 GiB; for S3 throughput, run warp |
| `mc admin prometheus metrics` | `GET /_admin/v1/metrics` |
| `mc ready` | `objelith admin health` |
| `mc replicate add` | `PUT ?replication` with an S3 client, to a remote added with `objelith admin connection-add remote <ID> ...` or set with `OBJELITH_REMOTE_ENDPOINT_<ID>` and its keys |
| `mc admin replicate add`, `info`, `rm`, `resync` | `objelith admin site-set <ID>`, `site`, `site-off`, `site-resync`: mirrors every bucket, object, delete marker, user, policy and group to remote `<ID>`, another objelith reached with its root keys. Turn it on there too, naming this server, to mirror both ways. Users changed on both sites at once are merged. Deleting a bucket or a version is not mirrored |
| `mc ilm tier add` | `objelith admin connection-add tier <CLASS> arn=arn:objelith:s3::<remote>:<bucket>` |
| `mc admin config set ALIAS notify_webhook:<ID>` (also Kafka, NATS) | `objelith admin connection-add webhook <ID> endpoint=<url> [auth_token=...]`; `connection-rm` removes it |
| `mc idp openid` | `OBJELITH_OIDC_*` settings, see [Single sign-on](../sso/) |
