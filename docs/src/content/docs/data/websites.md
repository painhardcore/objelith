---
title: Static websites
description: Serve a bucket as a website at its own host name, with index pages, an error page and redirects.
---

objelith can serve a bucket as a static website: a documentation site, a single-page app, or a
redirect from an old host name. Each site is reached at `<bucket>.<website domain>`, on the same
port as the S3 API.

## Set the website domain

Pick a domain for websites, such as `sites.example.com`, and point a wildcard DNS record,
`*.sites.example.com`, at objelith. Then tell objelith the domain:

```sh
objelith admin set OBJELITH_WEBSITE_DOMAIN sites.example.com
```

The change applies at once on every node. You can also set `OBJELITH_WEBSITE_DOMAIN` in the
environment, which then wins over `admin set`.

When a request's `Host` is `<bucket>.sites.example.com`, objelith serves that bucket's website.
Requests to any other host name reach the S3 API as before.

## Publish a site

Create a bucket, upload the pages, add a website configuration, and let anyone read the objects:

```sh
s3 -X PUT http://localhost:9000/docs
echo '<h1>Welcome</h1>' > index.html
echo '<h1>Not here</h1>' > 404.html
s3 -T index.html -H 'Content-Type: text/html' http://localhost:9000/docs/index.html
s3 -T 404.html -H 'Content-Type: text/html' http://localhost:9000/docs/404.html
s3 -X PUT -d '<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>404.html</Key></ErrorDocument></WebsiteConfiguration>' 'http://localhost:9000/docs?website'
s3 -X PUT -d '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::docs/*"}]}' 'http://localhost:9000/docs?policy'
```

Visitors are anonymous, so the bucket policy must allow `s3:GetObject` to everyone. Without it,
the site answers `403`.

Test it without DNS by sending the `Host` header yourself:

```sh
curl -H 'Host: docs.sites.example.com' http://localhost:9000/
curl -s -o /dev/null -w '%{http_code}\n' -H 'Host: docs.sites.example.com' http://localhost:9000/missing
```

The first prints the index page. The second prints `404`, with `404.html` as the body.

## How paths map to objects

| Request | Served |
|---|---|
| `/` or `/guide/` | `index.html` or `guide/index.html` |
| `/guide`, when `guide/index.html` exists | a `302` redirect to `/guide/` |
| a missing object | the error document, with status `404`, or `403` if it cannot be read |

Without an error document, objelith answers with a plain HTML error page. Sites serve GET and
HEAD, range requests included. Other methods get `405`.

## Redirect a whole bucket

A bucket can redirect every request to another host, keeping the path:

```sh
s3 -X PUT http://localhost:9000/old-docs
s3 -X PUT -d '<WebsiteConfiguration><RedirectAllRequestsTo><HostName>docs.example.com</HostName><Protocol>https</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>' 'http://localhost:9000/old-docs?website'
curl -s -o /dev/null -w '%{http_code} %{redirect_url}\n' -H 'Host: old-docs.sites.example.com' http://localhost:9000/guide/
```

It prints `301 https://docs.example.com/guide/`.

## HTTPS

Sites use the server's TLS certificate, so the certificate must cover the site names, such as
`*.sites.example.com`. objelith's Let's Encrypt support cannot get wildcard certificates. Use a
certificate from files, or put a proxy that holds the certificate in front of objelith.

## Limits

- `RoutingRules` in a website configuration are refused with `501 NotImplemented`.
- The [CORS rules](../sharing/#cors) of a bucket do not apply to its website.
- The S3 API stays private: a website configuration changes nothing for signed requests to the
  bucket.
