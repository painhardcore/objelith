---
title: Bucket policies and ACLs
description: Open a bucket or a prefix to the public, share with other users, deny insecure requests, and turn ACLs off.
---

[User policies](../iam/) say what a user may do. A bucket can also carry its own rules, which
apply to everyone who calls it: a bucket policy, ACLs, a public access block and ownership
controls.

## Make objects public

The quickest way to let anyone download from a bucket:

```sh
mc mb local/downloads
echo 'release notes' > notes.txt
mc cp notes.txt local/downloads/notes.txt
mc anonymous set download local/downloads
curl http://localhost:9000/downloads/notes.txt
```

`mc anonymous set none` makes the bucket private again. `mc anonymous` writes a bucket policy,
which you can also write yourself, for example to open only one prefix:

```sh
mc anonymous set none local/downloads
s3 -X PUT -d '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::downloads/public/*"}]}' 'http://localhost:9000/downloads?policy'
s3 'http://localhost:9000/downloads?policyStatus'
```

`policyStatus` answers `<IsPublic>true</IsPublic>` when the policy lets anyone in.
`objelith admin usage` marks such buckets `"public": true`.

## Bucket policies

A bucket policy uses the same JSON as [user policies](../iam/#policies), plus a `Principal` in
each statement: `"*"` for everyone, or users as `{"AWS": ["alice"]}` or
`{"AWS": ["arn:aws:iam:::user/alice"]}`. Its resources must be in its own bucket.

objelith decides a request this way:

1. An explicit `Deny` in the user's policies or the bucket policy refuses it.
2. A user with policies is limited to what they allow, unless the bucket policy or an ACL also
   allows it.
3. The bucket's owner and the root user are allowed.
4. Anyone else needs an `Allow` in the bucket policy or a grant in an ACL.

A `Deny` in a bucket policy applies to root and the owner too. The one exception is managing
the bucket policy itself, so a mistaken policy can always be removed. This policy refuses every
request that does not use TLS:

```sh
s3 -X PUT -d '{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::downloads","arn:aws:s3:::downloads/*"],"Condition":{"Bool":{"aws:SecureTransport":"false"}}}]}' 'http://localhost:9000/downloads?policy'
s3 http://localhost:9000/downloads/notes.txt   # fails: 403, this server has no TLS
s3 -X DELETE 'http://localhost:9000/downloads?policy'
```

Bucket policies support `"Principal": {"Service": "logging.s3.amazonaws.com"}` for
[access logs](../../run/logs/#access-logs), but not `NotPrincipal` or `Federated`.

## ACLs

ACLs are the older way to grant access, per bucket or per object. objelith supports the canned
ACLs `private`, `public-read`, `public-read-write`, `authenticated-read`, `log-delivery-write`,
`bucket-owner-read` and `bucket-owner-full-control`, and grants with the `x-amz-grant-*`
headers:

```sh
s3 -T notes.txt -H 'x-amz-acl: public-read' http://localhost:9000/downloads/open.txt
curl http://localhost:9000/downloads/open.txt
```

Prefer bucket policies: one policy covers a whole bucket or prefix, while an ACL covers one
object.

## Block public access

A public access block stops a bucket from being made public by mistake:

```sh
s3 -X PUT -d '<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>' 'http://localhost:9000/downloads?publicAccessBlock'
mc anonymous set download local/downloads   # fails: public policies are blocked
```

| Setting | Effect |
|---|---|
| `BlockPublicAcls` | refuses requests that set a public ACL |
| `IgnorePublicAcls` | public ACLs grant nothing |
| `BlockPublicPolicy` | refuses a bucket policy that would make the bucket public |
| `RestrictPublicBuckets` | a public policy grants only to the bucket's owner. Root and all users with policies count as one owner. |

## Ownership controls and turning ACLs off

New buckets in objelith have no ownership controls, so ACLs work. Amazon S3 turns ACLs off for new
buckets. To turn them off here, set `BucketOwnerEnforced`:

```sh
s3 -X PUT -d '<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>' 'http://localhost:9000/downloads?ownershipControls'
s3 -T notes.txt -H 'x-amz-acl: public-read' http://localhost:9000/downloads/again.txt   # fails: 400 AccessControlListNotSupported
```

Existing ACLs then grant nothing, and only policies decide.

| Value | Who owns objects | ACLs |
|---|---|---|
| none (the default) | the bucket owner | work |
| `BucketOwnerEnforced` | the bucket owner | off |
| `BucketOwnerPreferred` | the bucket owner | work |
| `ObjectWriter` | the user without policies who wrote the object | work |

`ObjectWriter` suits a shared upload bucket where each uploader owns its files, and the bucket's
owner has no say over them. It matters only for [users without policies](../iam/#users-without-policies):
users with policies all count as one owner.
