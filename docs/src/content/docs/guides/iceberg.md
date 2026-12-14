---
title: Iceberg REST catalog
---

objelith serves an [Apache Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/)
at `/_iceberg` on its S3 port. Engines find, create and commit tables there, then read and write
the tables' files over S3 as usual. No separate catalog service (Nessie, Polaris, Lakekeeper) is
needed.

- A **warehouse** is a bucket. Name it as `s3://bucket` or `bucket`.
- Tables live in their warehouse's bucket, by default at `s3://bucket/<namespace>/<table>`.
- Tables are written at format version 2.

`scripts/iceberg-test.sh` checks the catalog with PyIceberg 0.12 and DuckDB 2.0.

## Signing in

Clients use OAuth2 client credentials. The client id is an objelith access key and the client
secret is its secret key. The token endpoint is `/_iceberg/v1/oauth/tokens`, and tokens last one
hour.

Each catalog operation needs the S3 permission it amounts to on the warehouse bucket:

| Operation | Permission | Resource |
|---|---|---|
| List namespaces or tables | `s3:ListBucket` | the bucket |
| Load a namespace or table | `s3:GetObject` | `bucket/<namespace>/<table>` |
| Create, commit, register, rename (to) | `s3:PutObject` | `bucket/<namespace>/<table>` |
| Drop, rename (from) | `s3:DeleteObject` | `bucket/<namespace>/<table>` |

The built-in `readonly` policy therefore allows loading and scanning tables. `readwrite` allows
everything. Bucket policies apply too.

The catalog does not vend credentials: clients read and write data files with S3 keys of their
own. Table responses do tell clients the S3 endpoint, path-style access and region.

## Clients

PyIceberg:

```python
from pyiceberg.catalog import load_catalog
catalog = load_catalog("objelith", **{
    "type": "rest",
    "uri": "http://objelith:9000/_iceberg",
    "warehouse": "s3://lake",
    "credential": "ACCESS_KEY:SECRET_KEY",
    "s3.access-key-id": "ACCESS_KEY",
    "s3.secret-access-key": "SECRET_KEY",
})
```

DuckDB:

```sql
INSTALL iceberg; LOAD iceberg;
CREATE SECRET (TYPE s3, KEY_ID 'ACCESS_KEY', SECRET 'SECRET_KEY',
               ENDPOINT 'objelith:9000', URL_STYLE 'path', USE_SSL false);
ATTACH 'lake' AS lake (TYPE iceberg, ENDPOINT 'http://objelith:9000/_iceberg',
                       CLIENT_ID 'ACCESS_KEY', CLIENT_SECRET 'SECRET_KEY',
                       OAUTH2_SERVER_URI 'http://objelith:9000/_iceberg/v1/oauth/tokens',
                       ACCESS_DELEGATION_MODE 'none');
SELECT * FROM lake.sales.orders;
```

Spark and Trino take the same settings: catalog type `rest`, URI `.../_iceberg`, warehouse,
and OAuth2 credential `ACCESS_KEY:SECRET_KEY`. Their S3 file IO also needs the objelith endpoint
with path-style access. They have not been tested against objelith yet.

## How commits stay safe

The catalog keeps its state in the warehouse bucket under `.iceberg/`. Each namespace has a
`.ns` object with its properties, and each table has a `<table>.tbl` pointer to its current
metadata file. A commit works as follows:

1. Check the commit's requirements against the current metadata.
2. Apply its updates.
3. Write a new metadata file.
4. Replace the pointer with a conditional `If-Match` write.

objelith orders conditional writes linearizably, also in a cluster. Of two concurrent commits,
one wins and the other gets `409 CommitFailedException`; clients then reload and retry. A commit
that changes nothing writes nothing.

These are ordinary objects, so the bucket's encryption, versioning, replication and event
notifications apply to them. Do not change objects under `.iceberg/` by hand.

## Limits

- Format version 2 only. A request for version 1 or 3 is refused.
- No multi-table transactions (`/v1/transactions/commit`), views or scan planning.
- Renaming a table is two writes: a crash between them can leave the table under both names.
- `purgeRequested` deletes the table's files one at a time.
