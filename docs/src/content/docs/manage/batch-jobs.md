---
title: Batch jobs
description: Delete or re-encrypt many objects at once with a job that survives restarts and can be paused, resumed or cancelled.
---

A batch job applies one action to every object in a bucket that matches a filter. Use one to
clean up once, such as deleting every version under `tmp/` older than 90 days, or to re-encrypt
objects after you change keys. For cleanups that repeat, use [lifecycle rules](../lifecycle/).

There are two actions:

- `expire` deletes matching objects, versions or delete markers.
- `rotate` re-wraps the data keys of encrypted objects with another key. See
  [Encryption](../../security/encryption/#rotate-keys).

## Run a job

Start with a dry run: it counts what would match and deletes nothing.

```sh
mc mb local/logs
mc version enable local/logs
echo line > app.log
mc cp app.log local/logs/old/1.log
mc cp app.log local/logs/old/2.log
objelith admin expire logs prefix=old/ dry-run
```

The command prints the new job, with an id such as `expire-b1a1f5b2`. Follow it with
`objelith admin jobs` or `objelith admin job <id>`. When `state` is `done`, `progress.matched`
says how many versions matched.

Then run it for real. In a versioned bucket, expiring current versions adds delete markers, as a
DELETE would. To remove everything under a prefix for good, include old versions and delete
markers:

```sh
objelith admin expire logs prefix=old/ versions=all delete-markers
```

## Filters

| Filter | Matches |
|---|---|
| `prefix=old/` | keys with this prefix |
| `versions=current`, `noncurrent` or `all` | which versions. The default is `current` for `expire` and `all` for `rotate`. |
| `older-than-days=30`, `before=2026-01-31` | versions last modified before then |
| `newer-than-days=7`, `after=2026-01-31T12:00:00Z` | versions last modified after then |
| `tag.team=web` | objects with this tag. Repeat for more tags; all must match. |
| `min-size=1048576`, `max-size=...` | sizes in bytes, inclusive |
| `delete-markers` | delete markers too, filtered by prefix, age and `versions` only |
| `dry-run` | count and change nothing |

## Manage jobs

```bash
objelith admin jobs                    # every job
objelith admin job expire-b1a1f5b2     # one job's state and progress
objelith admin job-pause expire-b1a1f5b2
objelith admin job-resume expire-b1a1f5b2
objelith admin job-cancel expire-b1a1f5b2
objelith admin job-rm expire-b1a1f5b2  # forget a job that is not running
```

A job's `state` is `running`, `paused`, `done`, `failed` or `cancelled`. Its `progress` counts the
versions `scanned`, `matched`, `done`, `skipped` and `failed`, and the bytes they hold. A failed job
goes on where it stopped when you resume it.

The leader node runs jobs 1000 versions at a time and records its place after each batch, so a
job carries on after a restart or a change of leader. A paused job stays paused.

The console's **Batch jobs** page starts and manages the same jobs.

## What a job respects

- `expire` deletes through the normal delete path, so [Object Lock](../../data/object-lock/)
  applies: a locked version is counted as `failed` and stays. Unlike lifecycle rules, deletes by a
  job send [event notifications](../events/) and are [replicated](../replication/).
- A current version that changed after the job listed it is skipped.
