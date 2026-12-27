---
title: Console
description: The web console built into objelith, how to turn it on and sign in, and what each page does.
---

objelith includes a web console for browsing buckets and running the server. It is part of the
binary, with nothing more to install. Any user can sign in with their keys. Root sees every page,
and other users see their buckets only.

## Turn it on

The console has its own port. The Docker image serves it on 9001. For the binary, set
`OBJELITH_CONSOLE_LISTEN`:

```bash
OBJELITH_CONSOLE_LISTEN=0.0.0.0:9001 objelith /data
```

Then open `http://localhost:9001/`, which redirects to `/_console/`. The S3 port does not serve
the console. When objelith has [TLS](../../security/tls/), the console uses it too.

## Sign in

Sign in with an access key and its secret key: root's, any user's, or an extra key. With
[single sign-on](../../guides/sso/) set up, a **Sign in with single sign-on** button appears too.

The browser signs every request itself, as an SDK would. Keys stay in the browser tab and are
cleared when you close it or sign out. The server keeps no console sessions.

Browsers allow this signing only on HTTPS pages and on `localhost`. On plain HTTP from another
host, the console disables **Sign in** and says why. Serve it over TLS, or use an SSH tunnel:

```bash
ssh -L 9001:localhost:9001 server.example.com
# then open http://localhost:9001/_console/
```

## Pages for every user

**Buckets** lists the buckets you can reach. Root also sees each bucket's size and quota.
Create a bucket here, with versioning or Object Lock.

Opening a bucket shows its objects by folder. You can:

- upload files and folders by dragging them in, four at a time, with no limit on
  a file's size: large ones go up in parts. Cancel an upload, or retry one that stopped;
- download one object, or several objects and folders as a ZIP built in the browser, up to
  2 GiB;
- open an object to preview it, see its metadata, versions, tags and retention, and create a
  share link that lasts an hour, a day or 7 days. The link uses the console's address, so set
  **Server address** to where those you share with reach the S3 API;
- in a versioned bucket, show deleted objects and restore them, or **Rewind** to see the bucket
  as it was at an earlier time.

A bucket's management tabs cover its settings: versioning, Object Lock, default encryption,
quota, rate limit, tags, CORS, website hosting, access logging, public access, bucket policy,
lifecycle rules, event rules, replication rules and inventory reports. **Access** lists the users
who can reach the bucket through their own policies or those of their groups. Root also gets
**Activity**, a live feed of object changes.

Rules can also be edited as XML or JSON. The console sends that document as you wrote it, and the
server checks it.

What a user can do in the console is what their policies allow. The console runs the same S3
requests an SDK would, and hides or turns off the controls whose requests would be refused. Where
that depends on the request, as with a policy that has conditions or covers only some folders, it
leaves them on and the server decides.

## Pages for root

| Page | |
|---|---|
| Overview | cluster health, pools, charts of requests, throughput, errors and latency, and each node's version, start time and progress, with a restart button |
| Pools | capacity per pool, decommissioning, disk speed tests, duplicate data |
| Batch jobs | start, pause, resume and cancel [batch jobs](../../manage/batch-jobs/) |
| Access | users, their keys and rate limits, groups and policies |
| Health | checks, worst first, and a CPU profile recorder for any node |
| Metrics | the metrics of all nodes or one, charted |
| Trace, Watch | live requests, of all nodes or one, and live object changes |
| Audit | search the [audit log](../logs/#audit-log) bucket |
| Logs | each node's recent messages |
| Queue | event records and replication jobs waiting or set aside, with retry and drop |
| Configuration | general settings, TLS, encryption keys, event targets, remote servers, tiers, site replication, export and import of settings, and restart |

Settings read only at startup, such as TLS and KMS variables, show their state but cannot be
changed from the console.

## Safety

The console page allows scripts from its own origin only, and cannot be framed by other sites.
Objects opened through the console port are served in a sandbox, so an HTML file in a bucket
cannot read the keys of whoever opens it.
