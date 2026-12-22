---
title: Users and policies
description: Give each application its own user and keys, limit what each can do with policies and groups, and manage extra keys that expire.
---

Every request to objelith is signed with an access key that belongs to a user. Give each
application and each person their own user, so you can limit what each can do and revoke one
without touching the others.

## The root user

The keys in `OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY` belong to the root user. Root can do
everything and is the only user that can use the admin API and the console's admin pages. Keep
its keys for administration.

## Create a user

Write a policy, load it, and create a user with it:

```sh
cat > logs-read.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::logs", "arn:aws:s3:::logs/*"]
    }
  ]
}
EOF
objelith admin policy-add logs-read logs-read.json
objelith admin user-add alice alice-key alice-secret-123 logs-read
objelith admin users
```

Users, groups and policies are stored with the metadata, so every node sees a change at once,
and the next request uses it. A user's secret needs at least 8 characters. An access key takes
ASCII characters other than spaces and `/`, `,`, `=` and `:`. Pass `-` as the
secret to read it from standard input, so it does not show in the process list.

```bash
objelith admin user-policies alice logs-read readonly   # replace alice's policies
objelith admin user-secret alice                       # a new random secret, shown once
objelith admin user-rm alice
```

## Built-in policies

| Policy | Allows, on every bucket |
|---|---|
| `readonly` | `s3:Get*` and `s3:List*` |
| `readwrite` | `s3:*`, which includes creating and deleting buckets and changing their settings |
| `writeonly` | `s3:PutObject`, `s3:AbortMultipartUpload` and `s3:ListMultipartUploadParts` |

They cannot be changed or deleted. None of them gives access to the admin API.

## Users without policies

A user with no policies, its own or from a group, is not limited by policies. It can create
buckets, has full access to the buckets it creates, and sees only those. Other buckets are closed
to it unless their [bucket policy or ACL](../bucket-access/) lets it in. This suits a tenant
that should manage its own buckets.

Once a user has any policy, the policies decide everything, and owning a bucket gives nothing
extra.

## Policies

Policies use the AWS IAM JSON format, for S3 actions:

- `Effect` is `Allow` or `Deny`. A `Deny` in any policy wins.
- `Action` is an S3 action, such as `s3:GetObject`, or a pattern such as `s3:Get*` or `s3:*`.
  objelith does not check action names, so a misspelled action is accepted and never matches.
- `Resource` is `arn:aws:s3:::<bucket>` for the bucket and `arn:aws:s3:::<bucket>/<key pattern>`
  for objects. `*` and `?` work as wildcards. For everything, write `arn:aws:s3:::*`, because a
  bare `"*"` is refused.
- `Condition` limits a statement further. This policy allows uploads only from one network:

```sh
cat > office-upload.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::logs/*",
      "Condition": { "IpAddress": { "aws:SourceIp": "127.0.0.0/8" } }
    }
  ]
}
EOF
objelith admin policy-add office-upload office-upload.json
```

| Conditions | |
|---|---|
| Operators | `StringEquals`, `StringNotEquals`, `StringEqualsIgnoreCase`, `StringNotEqualsIgnoreCase`, `StringLike`, `StringNotLike`, `Bool`, `Null`, `IpAddress`, `NotIpAddress`, `ArnLike`, `ArnEquals`, `ArnNotLike`, `ArnNotEquals`, each also with `IfExists` |
| Keys | `aws:SourceIp`, `aws:SecureTransport`, `aws:UserAgent`, `aws:Referer`, `aws:username`, `aws:userid`, `aws:PrincipalType`, `s3:prefix`, `s3:delimiter`, `s3:max-keys`, `s3:versionid`, `s3:ExistingObjectTag/<key>`, `s3:RequestObjectTag/<key>`, and request headers as `s3:x-amz-<header>`, such as `s3:x-amz-server-side-encryption` |

`aws:SourceIp` is the address of the connection, so behind a proxy it is the proxy's address.
`aws:SecureTransport` is true only when objelith itself serves TLS.

As in S3, side effects of a request need their own permission: an upload that sets an ACL needs
`s3:PutObjectAcl`, one that sets tags needs `s3:PutObjectTagging`, and one that sets
[Object Lock](../../data/object-lock/#permissions) retention needs `s3:PutObjectRetention`.

Not supported: `NotAction`, `NotResource`, `Principal` in user policies, numeric and date
operators, `ForAnyValue` and `ForAllValues`, and policy variables such as `${aws:username}`.
objelith refuses a policy that uses them, or a condition key it does not know. A policy is at most
20 KB. A policy cannot be deleted while a user or group uses it.

## Groups

A group gives its policies to all its members. A user's permissions are its own policies plus
those of its groups.

```sh
objelith admin user-add carol carol-key carol-secret-123
objelith admin group-set readers alice,carol readonly
objelith admin groups
```

`group-set` replaces the group's members and policies. `group-rm readers` removes it. Deleting a
user also takes it out of its groups, so a new user with the same name does not get their policies.

## Extra keys

A user can have more keys besides its own. Each extra key can expire, and can be limited to some
of the user's policies. Use them to give each CI job a key that expires, to give a dashboard a
read-only key of a read-write user, or to rotate keys without downtime: add a key, move the
application to it, then remove the old one.

```sh
objelith admin key-add alice ci 30
objelith admin key-add alice dashboard - readonly
```

`key-add <user> <name> <days> <policies>` prints the new access key and its secret once. `-` as
the days means the key never expires. The policies must be among the user's own or its groups'.
A key acts as its user: it owns the same buckets, and a key limited to some policies gets only
those.

`objelith admin users` lists each user's keys without their secrets, and
`objelith admin key-rm alice <access-key>` revokes one. Keys last from 1 to 3650 days.

## Disable a user

A disabled user's keys, extra keys and share links stop working until you enable it again. It
keeps its keys, policies and groups.

```sh
objelith admin user-disable alice
objelith admin user-enable alice
```

## Users from a file

`OBJELITH_USERS_FILE` names a JSON file of users that objelith reads at startup. Use it to manage
users with your configuration tools:

```json
[
  {"id": "backup", "access_key": "backup-key", "secret_key": "backup-secret-123", "policies": ["writeonly"]},
  {"id": "dashboard", "access_key": "dash-key", "secret_key": "dash-secret-123", "policies": ["readonly"], "rate": 20}
]
```

Each entry has `id`, `access_key` and `secret_key`, and may have `email`, `policies`, `rate` and
`limits` (see [Rate limits](../rate-limits/)).

- File users can only name the built-in policies. To give one a policy of your own, make it a
  member of a group with that policy.
- The admin API cannot change, disable or remove file users, or give them extra keys. Edit the
  file and restart.

## Temporary keys

For keys that expire within hours, sign in users through your identity provider. See
[Single sign-on](../../guides/sso/). objelith's STS answers only `AssumeRoleWithWebIdentity`.
For one object, a [presigned link](../../data/sharing/) is simpler.

## Compared with MinIO

Policies that only use `s3:` actions work in objelith as they are. `mc admin user` and
`mc admin policy` commands have `objelith admin` equivalents, listed in the
[mc guide](../../guides/mc/). objelith has no LDAP integration.
