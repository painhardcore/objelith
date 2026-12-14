---
title: Quick start
description: Run objelith on one machine, create a bucket and upload a file.
---

This page gets one objelith server running on your machine and stores a file in it. You need
Docker. To run the binary without Docker, see [Install](../install/).

## 1. Start the server

```sh
docker run -d --name objelith -p 9000:9000 -p 9001:9001 \
  -e OBJELITH_ACCESS_KEY=admin \
  -e OBJELITH_SECRET_KEY=change-me-please \
  -v objelith-data:/data ghcr.io/painhardcore/objelith
```

`OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY` are the root keys. The secret key needs at least
8 characters. The server stores data in the `objelith-data` volume, so it survives a restart of
the container.

Check that it is up:

```sh
docker exec objelith objelith admin health
```

## 2. Create a bucket and upload a file

Any S3 client works. With the `aws` CLI:

```sh
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-me-please AWS_REGION=us-east-1
aws --endpoint-url http://localhost:9000 s3 mb s3://photos
aws --endpoint-url http://localhost:9000 s3 cp cat.jpg s3://photos/
aws --endpoint-url http://localhost:9000 s3 ls s3://photos/
```

With `mc`:

```sh
mc alias set local http://localhost:9000 admin change-me-please
mc mb local/photos
mc cp cat.jpg local/photos/
```

## 3. Open the console

Go to [http://localhost:9001](http://localhost:9001) and sign in with the root keys. The console
manages buckets, objects, users, policies and replication.

## Next steps

- Give each application its own user instead of the root keys: `objelith admin user-add`. See
  the [admin CLI](../../reference/admin-cli/).
- Turn on TLS with your own certificate or one from Let's Encrypt. See
  [Configuration](../../reference/configuration/).
- Run more than one disk or node. See [Disks and clusters](../../run/cluster/).
