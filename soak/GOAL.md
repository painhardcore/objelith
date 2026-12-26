# Goal: objelith survives an 8-hour soak test on a real cluster

Run objelith on three cloud VMs, prove that it takes heavy load without dying, then keep it under steady load for 8 hours. If anything goes wrong, find the cause, fix it in the code, and run the full soak again on the fixed build. You know nothing about this project yet; everything you need is below.

**You are done when** one build has passed the overload test and then a full, uninterrupted 8-hour soak with every pass criterion met, the same build has passed the two-disk round in step 5, all cloud resources are deleted, and the report is written. Nobody is watching overnight, so don't wait for answers unless you reach a limit in section 2.

## 1. What you are testing

- **objelith** is an S3-compatible object store written in Rust. The repo is <https://github.com/painhardcore/objelith>. You are on its branch `soak-test`, which is `master` plus this folder.
- **Cluster:** three nodes. Metadata goes through a Raft log. Objects up to 128 KiB are stored inside that log and in "segments"; larger ones are erasure coded (2 data + 1 parity shard), so the cluster survives the loss of one node.
- **Code to know:** `src/raft.rs` (Raft core), `src/consensus.rs` (driver, Raft log file, compaction, snapshots), `src/store.rs` and `src/segment.rs` (metadata and small objects), `src/erasure.rs` (shards, healing), `src/cluster.rs` (traffic between nodes). User docs are in `docs/src/content/docs/`; start with `run/monitoring.md`, `run/healing.md` and `reference/storage-format.md`.
- **Why now:** three changes were merged just before the 1.2.0 release and have never run for hours: `05b305c` (hashing with AWS-LC), `0a7fd82` (Raft log compaction under load) and `739b6a7` (leadership handover). Suspect them first, but follow the evidence.

**What earlier runs showed**, on the same VM types:
- No acknowledged write was lost in any failure test, including crashing all three nodes at once.
- 60 s at `RATE=300`: no errors, longest gap between writes 0.15–0.24 s, PUT p50 10–12 ms and p99 56–73 ms, GET p50 4–5 ms and p99 41–45 ms.
- Upload limits of the cluster: about 1,800–2,500 objects/s at 4 KiB, 37–48 MiB/s at 64 KiB, about 200 MiB/s at 8 MiB.
- objelith used 120–430 MB of memory per node under benchmarks. The nodes have 8 GB.
- The soak has only ever run for 223 s. Disk use was still growing then, so **nobody knows yet whether it levels off**.

## 2. Limits

- **Money:** a cluster costs about $0.35 per hour, so a full attempt of about 10 hours costs about $3.50. That is an estimate. Stop and ask the user before the total passes **$10** or before a **4th** soak cluster. The short cluster of step 5 doesn't count as one of these, but its cost does.
- **Cloud:** use only the Google Cloud project in `$PROJECT`. Never upgrade the account, change billing, or touch resources whose names don't start with `objelith-test`. Keep the default 3 nodes and VM types.
- **Always delete the cluster** with `scripts/cloud-test.sh down` when you finish, stop or give up. The VMs delete themselves 14 hours after creation, but the network and firewall rules do not.
- **One load at a time.** Never run a benchmark or fault test during the soak. The one exception is the overload test in step 3, which runs two loads on purpose.
- **Secrets:** never print, copy or commit anything from `target/cloud-test/`. The GitHub repo is public. `cloud-results/` is ignored by git and must stay that way. Never write the project ID into a file that git tracks.
- **Git:** commit fixes to a local branch `soak-fixes`, created from `soak-test`. Do not push, merge, tag or release; the user does that. Use the configured git identity and add no trailers to commit messages.
- **Don't make the test easier to pass.** Don't lower the load, shorten the run, raise timeouts, add retries, restart nodes, or loosen a check to turn a failure into a pass. If the test script itself has a bug, fix it, explain it in the report, and restart the soak.
- **Ask first** before changing the on-disk format or the messages between nodes, adding a dependency, or doing a large redesign.
- **Don't delete** local files, Docker images or volumes that you didn't create.

## 3. Steps

Run everything from the repo root of the main checkout. The scripts keep the cluster's address and keys in that checkout's `target/cloud-test/`, so don't run them from another worktree. Start slow commands in the background with their output in a log file.

### Step 0: Check this machine

It can run Linux or macOS, on Intel or ARM. The whole run takes 10 hours or more, so it must stay awake and online.

```bash
for c in git docker gcloud ssh scp ssh-keygen openssl curl jq python3; do command -v $c >/dev/null || echo "missing: $c"; done
docker info >/dev/null && echo "docker ok"
git config user.name && git config user.email
gcloud --project "${PROJECT:?not set}" compute instances list && echo "cloud ok"
```

If something is missing, `PROJECT` is not set, or `gcloud` is not logged in, stop and tell the user what to do. Don't log in or install software yourself. If Docker is installed but stopped, start it. If instances named `objelith-test-*` already exist, another run may be using them: ask first.

### Step 1: Build the binary

objelith builds only on Linux, so build it in Docker. The nodes are x86-64:

```bash
mkdir -p cloud-results/soak/build target
cat > cloud-results/soak/build/Dockerfile <<'EOF'
FROM rust:1-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends cmake make g++ $([ "$(dpkg --print-architecture)" = amd64 ] || echo gcc-x86-64-linux-gnu g++-x86-64-linux-gnu) ripgrep fd-find curl python3 git procps jq && ln -s /usr/bin/fdfind /usr/local/bin/fd && rm -rf /var/lib/apt/lists/*
RUN rustup component add clippy && rustup target add x86_64-unknown-linux-gnu
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc CARGO_BUILD_JOBS=4
EOF
docker build -t objelith-soak-build cloud-results/soak/build

cat > cloud-results/soak/build/dr.sh <<'EOF'
#!/bin/bash
# Runs a command in the build container, with the repo read-only at /src
exec docker run --rm --init -v "$PWD":/src:ro -v objelith-soak-target:/src/target -v objelith-soak-cargo:/usr/local/cargo/registry -v "$PWD/cloud-results/soak/build":/out -w /src "${IMAGE:-objelith-soak-build}" bash -c "$1"
EOF
chmod +x cloud-results/soak/build/dr.sh

cloud-results/soak/build/dr.sh 'cargo build --release --locked --target x86_64-unknown-linux-gnu && cp target/x86_64-unknown-linux-gnu/release/objelith /out/objelith'

cd cloud-results/soak/build && rm -rf objelith-soak && mkdir objelith-soak && mv objelith objelith-soak/ && COPYFILE_DISABLE=1 tar -czf objelith-soak.tar.gz objelith-soak && openssl sha256 objelith-soak/objelith && cd -
```

A warning that `console/dist` is missing is fine: the web console isn't tested here. Write down the commit and the checksum of every build you test.

### Step 2: Create the cluster

Use a new results folder for every attempt (`attempt-1`, `attempt-2`, ...):

```bash
RESULTS=$PWD/cloud-results/soak/attempt-1 \
  scripts/cloud-test.sh up cloud-results/soak/build/objelith-soak.tar.gz
scripts/cloud-test.sh check
```

`RESULTS` is remembered until `down`. If `up` fails halfway, run `down`, then `up` again. Useful commands:

| Command | What it does |
|---|---|
| `scripts/cloud-test.sh state` | restarts, panics, memory and disk of each node |
| `scripts/cloud-test.sh leader` | which node leads |
| `scripts/cloud-test.sh on 2 'COMMAND'` | runs a command on node 2 (nodes are 1–3, passwordless `sudo`) |
| `scripts/cloud-test.sh client 'COMMAND'` | runs a command on the client VM, with the S3 credentials set |
| `soak/check.sh` | one health check of a running soak |

On the nodes, the service is `objelith` (`sudo journalctl -u objelith`), data is in `/data/d`, the Raft log is `/data/d/raft/log`, and metrics are at `localhost:9000/_metrics`.

SSH is open only to the public IP address this machine had during `up`. If SSH suddenly times out on **all** VMs, that address has probably changed; the soak keeps running without you. Fix it with:

```bash
gcloud --project "$PROJECT" compute firewall-rules update objelith-test-ssh --source-ranges="$(curl -s https://checkip.amazonaws.com)/32"
```

### Step 3: Prove that it takes load (about 45 minutes)

**a) Find the sustained limit.** Each command loads the cluster for 3 minutes, then reads every acknowledged write back through every node:

```bash
for r in 150 300 450 600; do RATE=$r SECONDS_LOADED=180 scripts/cloud-test.sh fault none; done
```

`RATE` is the number of PUTs per second. A step is sustained if `ok.PUT / 180` is at least 95% of `RATE`, with no errors or violations. The load generator is one Python process and may be the limit itself: if a step falls short, check `uptime` and `top -bn1 | head -12` on the client and the nodes, and say which side was the limit.

**The soak runs at `RATE=300`**, twice the script's default. If 450 isn't sustained, use two thirds of the highest sustained rate instead and explain why in the report. Keep the same rate in every later attempt.

**b) Overload it.** Push far more than it can handle. It may slow down and refuse requests, but it must not crash, run out of memory or lose data. Get the load tool once per cluster:

```bash
scripts/cloud-test.sh client 'curl -fsSL https://github.com/painhardcore/s3anvil/releases/download/v1.1.0/s3anvil-v1.1.0-linux-amd64.tar.gz | tar -xz --strip-components=1 && ./s3anvil --version'
```

Then run this for each `SIZE CONCURRENCY` pair: `4096 512`, `65536 256`, `8388608 32`. A small checked load runs next to it:

```bash
SIZE=65536 C=256
RATE=50 SECONDS_LOADED=120 scripts/cloud-test.sh fault none & sleep 20
scripts/cloud-test.sh client "export AWS_ACCESS_KEY_ID=\$OBJELITH_ACCESS_KEY AWS_SECRET_ACCESS_KEY=\$OBJELITH_SECRET_KEY AWS_REGION=us-east-1; ./s3anvil bench put --endpoint 'http://10.10.0.{11...13}:9000' --managed-buckets 1 --objects 2000 --size $SIZE --concurrency $C --fresh-keys --duration 60 --output over > over-$SIZE.txt 2> over-$SIZE.err; tail -2 over-$SIZE.txt; tail -3 over-$SIZE.err; ./s3anvil clean \$(head -n 1 over-$SIZE.txt)"
wait; scripts/cloud-test.sh state
```

The first line `s3anvil` prints is the name of its run, which `clean` needs to delete the data; check that it did. Disks are only 50 GB, and the space of deleted objects comes back after about 5 minutes. Before each pair, check `df -h /data` on every node and wait until at least 25 GB are free. A full disk makes the test worthless.

**It passes if** no node restarted, panicked or was killed for memory, the checked load has 0 violations and 0 bad reads, and every node is healthy within 60 s of the end (`scripts/cloud-test.sh healthy 60`). Slow or failed requests **during** the overload are acceptable; record how many.

### Step 4: Run the 8-hour soak

Wait until disk use has settled after step 3 (its checked loads leave roughly 10 GB of live objects per node, which stay), write down memory and disk use as the baseline, then:

```bash
RATE=300 scripts/cloud-test.sh soak 28800
```

The load runs on the client VM, so a short interruption here doesn't harm it. But the VMs delete themselves after 14 hours, and results not collected by then are lost. Don't start it unless the cluster has at least 9.5 hours left of its 14; create a new one if it doesn't.

- After 2 and 15 minutes, then **every 30 minutes**, run `soak/check.sh >> cloud-results/soak/attempt-1/checks.log 2>&1` and read the new part. At most every 2 hours, run it with `errors`.
- Between checks, wait with a timer. Don't poll more often: it disturbs the test.
- **Watch the disk in the first hour.** Live data should stay at about 16,000 objects, roughly 1.3 GB per node, plus about 5 minutes of deleted data, roughly 4 GB at this rate, both on top of the baseline. These are calculated, not measured. Growth that continues long after that is a finding.
- `load.py` writes its key list only at the end. If you stop it early, the final data check is impossible.
- The first sign of a failure is the best evidence. If the soak has clearly failed, collect everything in section 5 **before** you stop or restart anything.

After 8 hours, when `soak.out` on the client has a line of JSON:

```bash
scripts/cloud-test.sh soak-end
```

It saves the results, reads every live object back through all nodes, and checks that all shards are intact.

### Step 5: Lose two shards at once (about 1 hour)

Do this only after a soak has passed. With one disk per node, a lost node takes one shard of each large object with it. With two, it takes two. Use the build that passed. The VM names are the same, so delete the soak's cluster first:

```bash
scripts/cloud-test.sh down
DISKS=2 RESULTS=$PWD/cloud-results/soak/two-disks scripts/cloud-test.sh up cloud-results/soak/build/objelith-soak.tar.gz
scripts/cloud-test.sh on 1 'curl -s localhost:9000/_metrics | grep -E "^objelith_(data|parity)_shards"'
for f in none kill-follower kill-leader crash-all; do scripts/cloud-test.sh fault $f; done
scripts/cloud-test.sh wipe
scripts/cloud-test.sh state
```

The metrics must show 3 data and 3 parity shards; if not, stop, because the round would test the wrong layout. `wipe` writes 20 GiB, erases both disks of one node and waits until all its shards are rebuilt. This option of the script has never run on real VMs, so a failure may be the script's.

**It passes if** every fault and the wipe show 0 `violations`, 0 `bad` and 0 `not_whole`, the script prints no `FAIL`, and `state` shows no panics or lost blobs. Failed requests while a node is down are normal. For comparison, with one disk per node writes paused for 1.0 s after a killed follower, 1.4 s after a killed leader and 25 s when all nodes crashed, and a wiped node was whole again after about 15 minutes.

If objelith is at fault, follow section 5. A fix changes the build, so it needs a new soak too.

## 4. Pass criteria for the soak

All of these must hold, on the same build, for the full 28,800 seconds:

| What | Where to find it | Pass |
|---|---|---|
| Lost, stale or corrupted data | `violations` in `soak.json` | 0 |
| Final read of every object | `bad` in the output of `soak-end` | 0 |
| Damaged objects | `not_whole` in the output of `soak-end` | 0 |
| Restarts, panics, lost blobs | `state` | 0 on every node |
| Killed for memory | `journalctl -k` | none |
| Failed requests | `errors` in `soak.json` | 0; any failure must be explained by evidence from outside objelith |
| Longest pause between writes | `write_gap_s` | under 2 s |
| Load delivered | `ok.PUT / 28800` | at least 95% of `RATE` |
| Memory | `soak-node*.log`, column 2 | median of the last hour at most 10% above the median of hour 3 |
| Disk | `soak-node*.log`, column 3 | median of the last hour at most 10% above the median of hour 3 |
| Raft log | `check.sh` output | goes up and down, with no steady growth |
| Speed | `windows` in `soak.json` | PUT and GET p99 of the last hour at most 1.5 times those of hour 2 |

`windows` rows are: start second, number of PUTs, PUT p50, PUT p99, number of GETs, GET p50, GET p99.

A pass that depends on ignoring something odd is not a pass. Explain it or fix it.

**Not necessarily objelith's fault:** Google can move a VM to another host, which pauses it briefly. Check with `gcloud --project "$PROJECT" compute operations list --filter="operationType~migrate"`. If its time matches a pause exactly, note it. Data loss, a crash or a leak is never excused by this.

**Known and out of scope:** writes stop for 5–6 s after a network cut heals, because a returning node forces an election (there is no pre-vote). The soak doesn't cut the network, so report it if you see it, but don't build pre-vote.

## 5. When something fails

1. **Save the evidence first**, in the attempt's folder: `journalctl -u objelith` and `journalctl -k` of every node, all metrics, `soak.log`, `ls -lR` of `/data/d/raft` and `/data/d/segments`, and `soak.csv.gz` and `soak.out` from the client. For a hang or high CPU, also save the stacks of all threads (`gdb`, installed with `apt`) before any restart.
2. **Find the cause, not a likely story.** Build a timeline from all nodes around the first failure. State one hypothesis, say what evidence would disprove it, and check that. Read the code on the whole path, not only where the symptom appeared.
3. **Reproduce it faster**, with a unit test, one of the scripts in `scripts/`, or a shorter cloud run with a higher rate or a smaller limit (for example a low `OBJELITH_RAFT_KEEP_MIB`). If you can't reproduce it, say so and add the logging or metric that would show it next time.
4. **Fix the cause with the smallest change that works.** Keep it simple, match the style around it, use no new dependency, and don't hide errors. Add a test that fails without the fix.
5. **Test it:**
   ```bash
   cloud-results/soak/build/dr.sh 'cargo clippy --all-targets --locked -- -D warnings && cargo test --locked'
   cloud-results/soak/build/dr.sh 'cargo build --release --locked'
   ```
   Then run `scripts/cluster-test.sh`, `scripts/crash-test.sh` and `scripts/learner-test.sh` in a `debian:trixie-slim` image with `ripgrep fd-find curl python3 git procps jq ca-certificates openssl` and the same `fd` link; they need a newer curl than the build image has. Build that image as `objelith-soak-test` and use `IMAGE=objelith-soak-test cloud-results/soak/build/dr.sh 'scripts/cluster-test.sh'`. `cluster-test.sh` has a rare timing problem of its own ("copy2 has 9 shard files, want all 6"); rerun it if you see exactly that.
6. **Commit** to `soak-fixes`: one commit per cause, with a message that says what went wrong, why, and what changed.
7. **Check the fix on the cluster** with a short run that would have shown the failure. `scripts/cloud-test.sh upgrade TAR` installs a new build one node at a time under load.
8. **Start again from step 2** with a new cluster, a new results folder and the full 8 hours. Time from a failed or interrupted soak doesn't count.

Stop and report instead of continuing if the same failure survives two fixes, or you reach a limit in section 2.

## 6. Finish

1. Run `scripts/cloud-test.sh down`. Then confirm that nothing named `objelith-test` is left:
   ```bash
   for k in instances disks addresses networks firewall-rules; do echo "$k:"; gcloud --project "$PROJECT" compute $k list --format='value(name)' | grep objelith-test; done
   ```
2. Remove the Docker images and volumes you created (`objelith-soak-*`), and `cloud-results/soak/build/`. Keep all measurements. Stop Docker if you started it.
3. Write `cloud-results/soak/REPORT.md`, short and in plain language:
   - the verdict first: is this build ready for 1.2.0, yes or no
   - the tested commit and checksum, the rate, and the cost
   - the table from section 4 with the measured values
   - the sustained limit, and what happened under overload
   - memory, disk and p99 for each hour of the final soak
   - the results of the two-disk round
   - every failure: symptom, cause, evidence, fix commit, and how you verified it
   - anything unexplained, skipped or not tested

Report what happened, including failures. A soak that found a real bug is a good result; a pass that isn't true is the worst one.
