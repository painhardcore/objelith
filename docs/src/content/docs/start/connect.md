---
title: Connect an application
description: The endpoint, keys and addressing settings that S3 SDKs, the aws CLI and other clients need to talk to objelith.
---

objelith speaks the S3 API, so applications use the same S3 SDK they use for Amazon S3. Each
client needs four settings:

| Setting | Value |
|---|---|
| Endpoint | The server's URL, such as `http://localhost:9000` or `https://s3.example.com` |
| Access key and secret key | A user's keys. Create one per application with `objelith admin user-add`. See [Users and policies](../../security/iam/). |
| Addressing | Path-style. objelith reads the bucket from the URL path, as in `https://s3.example.com/photos/cat.jpg`. |
| Region | Any value. `us-east-1` is a safe default. objelith accepts a signature for any region. |

The client's clock must be within 15 minutes of the server's. Otherwise every request gets
`403 RequestTimeTooSkewed`.

If a client sends virtual-hosted-style requests, where the bucket is part of the host name,
objelith ignores the host name and reads the first part of the path as the bucket name. Object
requests then fail with `404 NoSuchBucket`, and listing a bucket returns the list of buckets
instead. The fix is to turn on path-style addressing in the client.

## The aws CLI

Point the CLI at objelith and switch it to path-style addressing:

```bash
aws configure set default.s3.addressing_style path
export AWS_ENDPOINT_URL=http://localhost:9000
export AWS_ACCESS_KEY_ID=photo-app-key AWS_SECRET_ACCESS_KEY=photo-app-secret-123
export AWS_REGION=us-east-1
aws s3 ls s3://photos/
```

`AWS_ENDPOINT_URL` needs version 2 of the CLI. With version 1, pass
`--endpoint-url http://localhost:9000` on each command.

## SDKs

Set the endpoint and turn on path-style addressing when you create the S3 client:

| Language | Endpoint | Path-style addressing |
|---|---|---|
| Python (boto3) | `endpoint_url="http://localhost:9000"` | `config=Config(s3={"addressing_style": "path"})` |
| JavaScript (AWS SDK v3) | `endpoint: "http://localhost:9000"` | `forcePathStyle: true` |
| Go (AWS SDK v2) | `o.BaseEndpoint = aws.String("http://localhost:9000")` | `o.UsePathStyle = true` |
| Java (AWS SDK v2) | `.endpointOverride(URI.create("http://localhost:9000"))` | `.forcePathStyle(true)` |
| Rust (aws-sdk-s3) | `.endpoint_url("http://localhost:9000")` | `.force_path_style(true)` |

For example, in Python:

```python
import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="photo-app-key",
    aws_secret_access_key="photo-app-secret-123",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)
s3.upload_file("cat.jpg", "photos", "cat.jpg")
```

Recent AWS SDKs also read the endpoint from the `AWS_ENDPOINT_URL` environment variable, so you can
set the endpoint without changing code. Path-style addressing still has to be set in code.

## curl

curl 7.75 and later sign S3 requests. These docs use this helper for raw S3 requests, such as
bucket settings that some clients cannot send:

```sh
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user admin:change-me-please "$@"; }
s3 http://localhost:9000/
```

Replace `admin:change-me-please` with your access key and secret key.

## mc

The MinIO client works for everything that goes through the S3 API:

```sh
mc alias set local http://localhost:9000 admin change-me-please
mc ls local
```

`mc admin` commands use MinIO's own admin API, which objelith does not serve. The
[mc guide](../../guides/mc/) lists the `objelith admin` command for each of them.

## HTTPS

When the server has TLS on, use an `https://` endpoint. If its certificate comes from a private
CA, give the client that CA's certificate, as you would for any other HTTPS service. See
[TLS](../../security/tls/) for the server side.

## The admin CLI

`objelith admin` manages users, policies, settings and the cluster. It is part of the `objelith`
binary and reads three variables:

| Variable | Meaning |
|---|---|
| `OBJELITH_ENDPOINT` | The server's URL. Default `http://127.0.0.1` at the port of `OBJELITH_LISTEN`, or 9000. |
| `OBJELITH_ACCESS_KEY`, `OBJELITH_SECRET_KEY` | The root user's keys. |

Inside the Docker image these are already set, so `docker exec objelith objelith admin ...`
works. The [admin CLI reference](../../reference/admin-cli/) lists every command.
