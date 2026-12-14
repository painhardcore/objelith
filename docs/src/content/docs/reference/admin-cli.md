---
title: Admin CLI
description: Every objelith admin command.
---

`objelith admin` manages a running server: users, policies, settings, pools, jobs and
replication. It signs its requests with the root keys:

```sh
export OBJELITH_ENDPOINT=http://localhost:9000
export OBJELITH_ACCESS_KEY=admin OBJELITH_SECRET_KEY=change-me-please
objelith admin users
```

`OBJELITH_ENDPOINT` defaults to the server on this machine. `objelith admin health` needs no
keys, so it works as a container health check.

`connection-add` also takes `mqtt`, `redis`, `postgres` and `amqp` targets, with the field names
listed in [Configuration](../configuration/#event-targets).

## Commands

```text
usage: objelith admin <command>
  health                                      whether the node can take writes; fails if not (no keys needed)
  users                                       list users (secrets are not shown)
  user-add <id> <access-key> <secret-key> [policy...]  secret-key - reads it from stdin
  user-policies <id> [policy...]              replace a user's policies; none gives it its own buckets
  user-rm <id>
  user-secret <id>                            give a user a new secret key; shows it once
  user-disable <id>                           turn a user off: its keys stop working, it keeps
                                              them, its policies and groups; user-enable undoes
  key-add <id> [name [days [policy,...]]]     add an access key to a user, working for days
                                              if given (- for ever), and limited to some of
                                              the user's policies if named; shows its secret
                                              once
  key-rm <id> <access-key>
  groups                                      list groups
  group-set <name> <id,id,...> [policy...]    add or replace a group: its members get its policies
  group-rm <name>
  policies                                    list IAM policies, built-in ones included
  policy-add <name> <file>                    add or replace an IAM policy from a JSON file
  policy-rm <name>
  usage                                       bytes, object versions and quota per bucket
  diagnostics [seconds]                       write a zip of what to send when reporting a
                                              problem: every node's system, settings (secrets
                                              hidden), recent messages and graph data, and the
                                              cluster's state; with seconds, a CPU profile too
  profile [seconds]                           sample this node's CPU for 10 seconds, or up to 30:
                                              prints the busiest functions and writes a flame
                                              graph to objelith-profile.svg
  site                                        site replication: its peer, and how far behind
  site-set <remote>                           mirror every bucket, user and policy to a remote,
                                              another objelith reached with its root keys
  site-off                                    stop mirroring
  site-resync                                 copy every object to the peer again
  set <NAME> <value>                          change a general setting, such as OBJELITH_REGION,
                                              on every node; config lists them
  unset <NAME>                                back to its default
  config-export                               the settings added through the admin API,
                                              secrets included, as JSON
  config-import <file>                        replace those settings with a config-export's
  encryption                                  which KMS is set, a test of it, and the data
                                              under each encryption and key
  tls                                         this server's TLS certificate: where it comes
                                              from, its names, issuer and dates
  tls-renew                                   order a new certificate from the ACME CA now
  kms-keys                                    the Vault Transit keys, with their versions
  kms-key-add <name>                          create a Vault Transit key, for SSE-KMS
  kms-key-rotate <name>                       give a key a new version that wraps from now
                                              on; 'rotate <bucket> to=kms:<name>' re-wraps
                                              existing objects with it
  inspect <bucket> <key> [version]            how a version is stored: its record, and where
                                              each shard is and whether it is intact (reads
                                              the whole body)
  quota <bucket> <bytes|none>
  inventory-run <bucket> <id>                 deliver a bucket's inventory report now
  expire <bucket> [name=value...]             start a batch job deleting what the filter picks:
                                              prefix=, versions=current|noncurrent|all,
                                              older-than-days=, newer-than-days=, before=<date>,
                                              after=<date>, tag.<key>=, min-size=, max-size=,
                                              delete-markers, dry-run
  rotate <bucket> to=sse-s3|kms:<key> [...]   start a batch job wrapping data keys with that key
  jobs | job <id>                             list batch jobs, or show one
  job-pause | job-resume | job-cancel | job-rm <id>
  duplicates [exact]                          estimate the bytes stored more than once: object
                                              versions with the same ETag and size, and the
                                              largest such groups (reads every version twice);
                                              exact also reads multipart uploads that share
                                              their size with another version, to find the
                                              same bytes uploaded in other parts
  rate bucket <bucket> <n|none> [limits]      requests per second the cluster serves a bucket,
  rate user <id> <n|none> [limits]            a user's own access key,
  rate key <id> <access-key> <n|none> [limits]
                                              or one of its extra keys; limits are reads=,
                                              writes=, lists=, deletes= a second and
                                              read-bytes=, write-bytes= bytes a second, and
                                              those not given are removed; more get 503
                                              SlowDown with a Retry-After
  pools                                       each pool's disks, free space and contents
  decommission <pool>                         move a pool's blobs to the others, so it can leave
  decommission-cancel <pool>
  queue                                       event records and replication jobs waiting, by
                                              target, and those set aside, with why
  queue-retry [target [number]]               put jobs set aside back in their queue: all,
                                              a target's, or one
  queue-drop [target [number]]                delete jobs set aside: all, a target's, or one
  trace                                       every request as it is answered, as JSON lines,
                                              until interrupted
  watch [bucket]                              versions created and removed, in the cluster or
                                              one bucket, as JSON lines, until interrupted
  restart                                     restart the node, as on SIGTERM, from the binary
                                              now at its path (also after replacing it)
  speedtest [MiB]                             each disk's write and read speed, one disk at a
                                              time, 256 MiB each or the MiB given, up to 1024;
                                              for S3 throughput use warp
  logs                                        each node's last 1,000 messages, then new ones, as
                                              JSON lines, until interrupted
  config                                      the node's settings (secrets hidden), event
                                              targets, remote servers and tiers
  connection-add <kind> <id> field=value...   add or change a remote, tier or event target on
                                              every node, no restart; a change keeps fields
                                              left out, field= clears one: remote endpoint=
                                              access_key= secret_key=; tier arn=arn:objelith:
                                              s3::<remote>:<bucket>; webhook endpoint=
                                              [auth_token=]; kafka brokers= topic= [tls=on
                                              sasl_username= sasl_password= sasl_mechanism=];
                                              nats address= subject= [tls=on token= username=
                                              password= jetstream=on]
  connection-rm <kind> <id>                   remove one added with connection-add
```
