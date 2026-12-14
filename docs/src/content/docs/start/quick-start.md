---
title: Quick start
description: Start objelith with Docker, store a file, share it, and give an application its own key. About five minutes.
---

In five minutes you will have objelith running on your machine, a file stored in it, a link to
share that file, and a key for an application that can reach one bucket and nothing else.

You need Docker and curl 7.75 or later. curl signs S3 requests itself, so you need no other
client. To run the binary without Docker, see [Install](../install/).

## 1. Start the server

```bash
docker run -d --name objelith -p 9000:9000 -p 9001:9001 \
  -e OBJELITH_ACCESS_KEY=admin \
  -e OBJELITH_SECRET_KEY=change-me-please \
  -v objelith-data:/data ghcr.io/painhardcore/objelith
```

`OBJELITH_ACCESS_KEY` and `OBJELITH_SECRET_KEY` are the keys of the root user, who can do
everything. The secret needs at least 8 characters. Your data goes to the `objelith-data` volume
and stays there when the container restarts.

Check that the server answers:

```sh
curl http://localhost:9000/_health
```

It prints `ok`.

## 2. Store a file

Define a short helper that signs requests with the root keys. Later pages use it too:

```sh
s3() { curl -sS --fail-with-body --aws-sigv4 aws:amz:us-east-1:s3 --user admin:change-me-please "$@"; }
```

Create a bucket called `photos`, upload a file into it, and read it back:

```sh
echo 'hello from objelith' > hello.txt
s3 -X PUT http://localhost:9000/photos
s3 -T hello.txt http://localhost:9000/photos/hello.txt
s3 http://localhost:9000/photos/hello.txt
```

The last command prints `hello from objelith`. Without the signature, the same URL answers
`403 AccessDenied`, because buckets are private:

```sh
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:9000/photos/hello.txt
```

## 3. Share it from the console

Open [http://localhost:9001](http://localhost:9001) and sign in with `admin` and
`change-me-please`. Open the `photos` bucket, select `hello.txt` and choose **Share**. The link
you copy works for anyone, without keys, until it expires.

The console also creates buckets, uploads files, and manages users, policies and replication.

## 4. Give an application its own key

Applications should not use the root keys. Write a policy that allows reading and writing the
`photos` bucket and nothing else:

```sh
cat > photos-rw.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": ["arn:aws:s3:::photos"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": ["arn:aws:s3:::photos/*"]
    }
  ]
}
EOF
```

Load the policy into the server and create a user `photo-app` with it. The admin CLI is in the
image, so run it with `docker exec`:

```sh
docker exec -i objelith objelith admin policy-add photos-rw /dev/stdin < photos-rw.json
docker exec objelith objelith admin user-add photo-app photo-app-key photo-app-secret-123 photos-rw
```

Each command prints `ok`. The application signs with `photo-app-key` and
`photo-app-secret-123`. It can read the photos:

```sh
curl -sS --aws-sigv4 aws:amz:us-east-1:s3 --user photo-app-key:photo-app-secret-123 \
  http://localhost:9000/photos/hello.txt
```

It cannot create a bucket, so this prints `403`:

```sh
curl -s -o /dev/null -w '%{http_code}\n' --aws-sigv4 aws:amz:us-east-1:s3 \
  --user photo-app-key:photo-app-secret-123 -X PUT http://localhost:9000/other
```

## Clean up

To remove the server and its data:

```bash
docker rm -f objelith
docker volume rm objelith-data
```

## Next steps

- [Watch a disk fail](../disk-failure/): run objelith on four disks, break two of them and read
  your data back.
- [Connect an application](../connect/): the settings every S3 SDK and the `aws` CLI need.
- [Users and policies](../../security/iam/): groups, extra keys, and what a policy can allow.
- [Install](../install/) objelith on a server.
