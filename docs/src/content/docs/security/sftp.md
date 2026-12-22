---
title: SFTP
description: Let SFTP clients such as sftp, FileZilla or a partner's upload script read and write buckets with S3 keys.
---

objelith can also serve SFTP, so clients that cannot speak S3 can still use buckets: a partner
who uploads files over SFTP, an old backup script, or FileZilla. Each SFTP operation runs as an
S3 request with the user's keys, so [policies](../iam/), [bucket policies](../bucket-access/),
[quotas](../../data/quotas/), [rate limits](../rate-limits/), [events](../../manage/events/) and
[audit logs](../../run/logs/) apply as they do for S3.

## Turn it on

SFTP needs a host key, which identifies the server to clients. Make one once and keep it, so
clients do not warn that the server changed:

```bash
ssh-keygen -q -t ed25519 -N '' -f /etc/objelith/ssh_host_key
OBJELITH_SFTP_LISTEN=0.0.0.0:8022 OBJELITH_SFTP_HOST_KEY=/etc/objelith/ssh_host_key objelith /data
```

The key must have no passphrase. In Docker, mount the key file into the container and set
`OBJELITH_SFTP_HOST_KEY` to its path there.

## Connect

Log in with an access key as the user name and its secret key as the password. Root's keys, a
user's keys and [extra keys](../iam/#extra-keys) all work.

```sh
sshpass -p change-me-please sftp -P 8022 -o BatchMode=no -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -b - admin@localhost <<'EOF'
mkdir photos
cd photos
put cat.jpg
ls -l
get cat.jpg copy.jpg
EOF
mc ls local/photos
```

`sshpass` and the options only make this example run unattended. People type `sftp -P 8022
admin@host` and enter the secret key when asked.

## What maps to what

| SFTP | S3 |
|---|---|
| the top directory | the buckets the user can see |
| `mkdir` at the top | create a bucket |
| a directory | a prefix. `mkdir` inside a bucket writes an empty `name/` object. |
| `put` | upload, replacing any object with that key once it is complete. An interrupted upload stores nothing. |
| `get`, `reget` | download from any offset, so `reget` resumes |
| `rm` | delete. In a versioned bucket this adds a delete marker. |
| `rmdir` | remove an empty directory or an empty bucket |

Not supported:

- `rename`, links, and writing anywhere but at the end of a file. A file is written in one pass
  from the start, so `reput` cannot resume an upload.
- `chmod`, `chown` and setting times: they are accepted and ignored, so clients that set them
  after an upload do not fail.
- Logging in with an SSH key. Logins are by password only.

## Settings

| Setting | |
|---|---|
| `OBJELITH_SFTP_LISTEN` | address to serve SFTP on, such as `0.0.0.0:8022`. Off when unset. |
| `OBJELITH_SFTP_HOST_KEY` | path to the OpenSSH private host key, required with SFTP |

Both are read at startup. Sessions idle for 10 minutes are closed, and a failed login waits a
second before the answer.
