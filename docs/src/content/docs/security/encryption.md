---
title: Encryption
description: Encrypt objects on disk with SSE-S3, SSE-KMS or customer keys, keep keys in Vault, and rotate them.
---

objelith can encrypt objects before it writes them to disk, so a lost or stolen disk gives away
nothing. It supports the three S3 modes:

| Mode | Who holds the key | Use it when |
|---|---|---|
| SSE-S3 | objelith | you want every object encrypted, with nothing for clients to do |
| SSE-KMS | objelith, with a named key you choose | teams or tenants need separate keys you can rotate and audit |
| SSE-C | the client, on every request | the server must never store the key |

Each object gets its own random AES-256 key. objelith encrypts the object with AES-256-GCM in
256 KiB chunks, so a range read decrypts only the chunks it needs. For SSE-S3 and SSE-KMS, that
object key is stored next to the object, wrapped by a key-encryption key that lives either in
objelith's settings or in HashiCorp Vault.

Encrypted objects are not [compressed](../../data/objects/#compression): compressing before
encrypting would leak how compressible the data is.

## Turn on SSE-S3 and SSE-KMS

SSE-C needs no setup. SSE-S3 and SSE-KMS need a source for key-encryption keys, either a local
secret or Vault. Without one, they are refused with `501 NotImplemented`.

The local secret is 32 random bytes in base64:

```bash
export OBJELITH_KMS_SECRET=$(head -c 32 /dev/urandom | base64)
```

objelith derives a key-encryption key from it for SSE-S3 and one for each SSE-KMS key id, so
any key id works without being created first. Keep a copy of the secret with your backups:
without it, encrypted objects cannot be read, and changing it makes them unreadable.

`objelith admin encryption` checks the setup by wrapping and unwrapping a test key:

```sh
objelith admin encryption | jq '{configured, kms, test}'
```

## Encrypt objects

Ask for encryption per object with a header, on a PUT, a copy, or when a multipart upload
starts:

```sh
mc mb local/secrets
echo 'db password' > pw.txt
s3 -T pw.txt -H 'x-amz-server-side-encryption: AES256' http://localhost:9000/secrets/sse-s3.txt
s3 -T pw.txt -H 'x-amz-server-side-encryption: aws:kms' -H 'x-amz-server-side-encryption-aws-kms-key-id: team-a' http://localhost:9000/secrets/sse-kms.txt
s3 -I http://localhost:9000/secrets/sse-kms.txt | grep -i server-side
```

Reads need no extra headers. SSE-KMS always needs a key id: there is no default key. The key id
is a name made of letters, digits, `.`, `_` and `-`, not an AWS ARN.

## Encrypt a whole bucket

Default encryption applies to every new object that does not ask for its own:

```sh
mc encrypt set sse-s3 local/secrets
mc encrypt info local/secrets
echo 'plain upload' > notes.txt
mc cp notes.txt local/secrets/notes.txt
s3 -I http://localhost:9000/secrets/notes.txt | grep -i server-side
```

For SSE-KMS, use `mc encrypt set sse-kms team-a local/secrets`. `mc encrypt clear` removes the
default. Objects already in the bucket keep their encryption. To encrypt one that is stored
plain, copy it onto itself with an encryption header.

## Customer keys (SSE-C)

With SSE-C, the client sends a 256-bit key with every request for the object, and objelith keeps
only its MD5 to check it. Lose the key and the object is gone.

```sh
key=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
mc cp --enc-c "local/secrets/private.txt=$key" pw.txt local/secrets/private.txt
mc cat --enc-c "local/secrets/private.txt=$key" local/secrets/private.txt
mc cat local/secrets/private.txt   # fails: no key
```

With curl or an SDK, send `x-amz-server-side-encryption-customer-algorithm: AES256`,
`x-amz-server-side-encryption-customer-key` (the key in base64) and
`x-amz-server-side-encryption-customer-key-md5` on the PUT, GET, HEAD and each part upload.

Amazon S3 refuses SSE-C over plain HTTP. objelith does not check, so serve it over
[TLS](../tls/) when you use customer keys.

## Keep keys in Vault

With Vault, the key-encryption keys never leave Vault: objelith sends Vault the object keys to
wrap and unwrap through its Transit engine. You get Vault's audit log, key versions and
central rotation. Set up Transit and a policy for objelith:

```bash
vault secrets enable transit
echo 'path "transit/*" { capabilities = ["create", "read", "update", "list"] }' | vault policy write objelith -
```

Then start objelith with a token, or with an AppRole, which objelith renews by itself:

```bash
OBJELITH_KMS_VAULT_ENDPOINT=https://vault:8200 OBJELITH_KMS_VAULT_TOKEN=hvs.example objelith /data
OBJELITH_KMS_VAULT_ENDPOINT=https://vault:8200 OBJELITH_KMS_VAULT_APPROLE_ID=role-id OBJELITH_KMS_VAULT_APPROLE_SECRET=secret-id objelith /data
```

| Setting | Default | |
|---|---|---|
| `OBJELITH_KMS_VAULT_ENDPOINT` | | Vault's address. Setting it turns Vault on. |
| `OBJELITH_KMS_VAULT_TOKEN` | | a token that does not expire |
| `OBJELITH_KMS_VAULT_APPROLE_ID`, `_SECRET` | | AppRole login, instead of a token |
| `OBJELITH_KMS_VAULT_KEY` | `objelith-sse-s3` | the Transit key for SSE-S3, created on first use |
| `OBJELITH_KMS_VAULT_MOUNT` | `transit` | where Transit is mounted |
| `OBJELITH_KMS_VAULT_NAMESPACE` | | a Vault Enterprise namespace |

With Vault, an SSE-KMS key must exist before it is used, or the request fails with
`400 KMS.NotFoundException`:

```bash
objelith admin kms-key-add team-a
objelith admin kms-keys
objelith admin kms-key-rotate team-a
```

If Vault is down, reads and writes of encrypted objects fail with `503`, and plain objects keep
working. When both Vault and `OBJELITH_KMS_SECRET` are set, objects wrapped either way can be
read, and new objects go to Vault.

## Rotate keys

A rotation job re-wraps the object keys of existing SSE-S3 and SSE-KMS objects with another
key. The object data is not rewritten, so it is quick even for large objects.

```sh
objelith admin rotate secrets to=kms:team-b
sleep 2
objelith admin jobs | jq '.[-1] | {state, progress}'
```

`to=sse-s3` or `to=kms:<key>` picks the new key. Objects stored plain or with SSE-C are counted
as `skipped`. The job takes the same filters as [batch jobs](../../manage/batch-jobs/#filters)
and is managed the same way. Use it:

- after `kms-key-rotate`, so old objects use the new key version too;
- to move objects from `OBJELITH_KMS_SECRET` to Vault: set both, rotate every bucket with
  `to=sse-s3`, then remove the secret.

## What encryption covers

- Replication copies SSE-S3 and SSE-KMS objects decrypted over the connection, and the
  destination encrypts them by its own rules. Use [TLS](../tls/) between sites. SSE-C objects
  are not replicated.
- `objelith admin encryption` lists the default encryption of each bucket and how many versions
  and bytes each key protects.
- Not supported: AWS KMS key ARNs, encryption context, and S3 bucket keys.
