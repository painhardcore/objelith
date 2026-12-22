---
title: Sharing and browser uploads
description: Presigned links for downloads and uploads, upload forms for browsers, and CORS rules for web apps.
---

Buckets are private. To give someone access to one object without giving them keys, sign a
link. To let a web page read or upload objects directly, add CORS rules.

## Presigned links

A presigned link carries a signature in its query string. Anyone with the link can make that one
request, such as downloading one object, until the link expires.

```sh
mc mb local/inbox
echo 'quarterly numbers' > report.txt
mc cp report.txt local/inbox/report.txt
url=$(mc share download --json --expire 24h local/inbox/report.txt | jq -r .share)
curl -s "$url"
```

The console's **Share** button on an object does the same, for 1 hour, 1 day or 7 days. In code,
the SDKs sign links themselves, such as boto3's `generate_presigned_url`.

- A link lasts at most 7 days.
- A link acts as the user whose key signed it, with that user's permissions at the time the
  link is used. Removing the permission, disabling the user or deleting the key stops every link
  that key signed.
- objelith accepts Signature Version 4 links and the older Version 2 links.
- `x-amz-*` headers that an SDK puts in the link, such as `x-amz-acl` or `x-amz-meta-*`, apply to the
  request. A checksum in the link is ignored, as the AWS SDK for JavaScript signs one of an empty
  body.

## Upload forms for browsers

A presigned POST lets a browser upload straight to objelith with an HTML form. The form carries a
policy, signed by your backend, that limits what the browser may upload: the bucket, a key
prefix, a size range, a content type.

`mc share upload` prints a ready-made form as a curl command, for keys under a prefix:

```sh
mc share upload --recursive --expire 2h local/inbox/uploads/
```

```text
Share: curl 'http://localhost:9000/inbox/' --form-string 'bucket=inbox' --form-string 'policy=eyJleHBp...'
  --form-string 'x-amz-algorithm=AWS4-HMAC-SHA256' ... -F key=uploads/<NAME> -F file=@<FILE>
```

In an application, build the form with the SDK, such as boto3's `generate_presigned_post`, and
send its fields to the browser.

objelith checks these policy conditions:

| Condition | Example |
|---|---|
| Exact match | `{"bucket": "inbox"}` or `["eq", "$Content-Type", "image/png"]` |
| Prefix | `["starts-with", "$key", "uploads/"]` |
| Size range in bytes | `["content-length-range", 1, 10485760]` |

Every form field must be covered by a condition, except the signature fields and fields named
`x-ignore-*`. Other condition types, such as `in`, are refused with `400 InvalidPolicyDocument`.

A form upload is at most 64 MiB, because objelith holds it in memory while it checks the policy.
For larger files, have the browser upload to a presigned PUT link, or use multipart uploads.

## CORS

A browser runs JavaScript from one origin, such as `https://app.example.com`, and refuses its
requests to another origin, such as your objelith server, unless that server allows them. CORS
rules on a bucket say which origins may call it, with which methods and headers.

```sh
cat > cors.xml <<'EOF'
<CORSConfiguration>
  <CORSRule>
    <AllowedOrigin>https://app.example.com</AllowedOrigin>
    <AllowedMethod>GET</AllowedMethod>
    <AllowedMethod>PUT</AllowedMethod>
    <AllowedHeader>*</AllowedHeader>
    <ExposeHeader>ETag</ExposeHeader>
    <MaxAgeSeconds>3600</MaxAgeSeconds>
  </CORSRule>
</CORSConfiguration>
EOF
mc cors set local/inbox cors.xml
mc cors get local/inbox
```

Check it the way a browser would, with a preflight request:

```sh
curl -si -X OPTIONS -H 'Origin: https://app.example.com' -H 'Access-Control-Request-Method: PUT' http://localhost:9000/inbox/report.txt
```

The answer is `200` with `access-control-allow-origin: https://app.example.com`. A preflight from
an origin no rule allows gets `403`.

- A bucket has 1 to 100 rules. The first rule that matches the origin, method and headers
  applies.
- Methods are `GET`, `PUT`, `HEAD`, `POST` and `DELETE`.
- An origin or header may contain one `*`. A rule with the origin `*` answers
  `access-control-allow-origin: *`.
- CORS headers are added to S3 API responses, errors included, but not to
  [website](../websites/) responses.
