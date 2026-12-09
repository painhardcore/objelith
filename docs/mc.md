# Using `mc` with objelith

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
| Queries | `sql` (S3 Select over CSV and JSON) |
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
| `mc admin policy create` | `objelith admin policy-add <name> <file>` |
| `mc admin policy attach` | `objelith admin user-policies <id> <policy...>` |
| `mc admin policy ls` / `rm` | `objelith admin policies` / `policy-rm <name>` |
| `mc quota set ALIAS/bucket --size N` | `objelith admin quota <bucket> <bytes>` |
| `mc admin info`, `mc du` per bucket | `objelith admin usage`, `objelith admin pools` |
| `mc admin decommission start` | `objelith admin decommission <pool>` |
| `mc admin trace` | `objelith admin trace` |
| `mc admin prometheus metrics` | `GET /_admin/v1/metrics` |
| `mc ready` | `objelith admin health` |
| `mc replicate add` | `PUT ?replication` with an S3 client, to a remote set with `OBJELITH_REMOTE_ENDPOINT_<ID>` and its keys |
| `mc idp openid` | `OBJELITH_OIDC_*` settings, see [sso.md](sso.md) |
