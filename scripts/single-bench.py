#!/usr/bin/env python3
"""Runs on the VM of single-bench.sh, as root: one S3 server at a time in Docker, pinned to its own
cores, measured by warp and s3anvil on the other cores over loopback.

  single-bench.py pull
  single-bench.py run --cpus 2 --memory 4g --rounds 5 [--servers a,b] [--tools a,b] [--tests a,b] [--duration 45]
  single-bench.py report     medians and ranges of results/*.jsonl

Every server starts with an empty directory and cold caches for each tool. A line of results holds
the CPU use of server and tool and the disk's write rate inside the measured window, so that it
shows what limited the test."""
import argparse
import csv
import json
import os
import shutil
import statistics
import subprocess
import threading
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

HOME, DATA = Path(__file__).resolve().parent, Path("/bench/data")
RESULTS = HOME / "results"
AK, SK = "GK0123456789abcdef01234567", "0123456789abcdef" * 4  # Garage takes only this form
IMAGES = {
    "objelith": "ghcr.io/painhardcore/objelith:1.2.0",
    "silo": "pgsty/silo:RELEASE.2026-12-26T00-00-00Z",
    "rustfs": "rustfs/rustfs:1.1.0",
    "garage": "dxflrs/garage:v2.6.0",
}
ENV = dict(os.environ, PATH=f"{HOME}:{os.environ['PATH']}", HOME=str(HOME), AWS_ACCESS_KEY_ID=AK, AWS_SECRET_ACCESS_KEY=SK, AWS_REGION="us-east-1")
PORT = {"garage": 3900}
KIB, MIB = 1024, 1024 * 1024
# name: operation, object size, connections, objects to read, requests per second
TESTS = {
    "get-64k": ("get", 64 * KIB, 16, 2500, 0),
    "put-64k": ("put", 64 * KIB, 16, 0, 0),
    "get-8m": ("get", 8 * MIB, 8, 100, 0),
    "put-8m": ("put", 8 * MIB, 8, 0, 0),
    "mixed": ("mixed", 64 * KIB, 16, 2500, 0),
    "get-50rps": ("get", 64 * KIB, 8, 500, 50),  # warp uploads at this rate too
}
GARAGE = f"""metadata_dir = "/var/lib/garage/meta"
data_dir = "/var/lib/garage/data"
db_engine = "lmdb"
replication_factor = 1
compression_level = "none"
rpc_bind_addr = "127.0.0.1:3901"
rpc_public_addr = "127.0.0.1:3901"
rpc_secret = "{SK}"
[s3_api]
s3_region = "us-east-1"
api_bind_addr = "127.0.0.1:3900"
"""


def sh(*cmd, **kw):
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw).stdout.strip()


def start(server, opts):
    stop()
    shutil.rmtree(DATA, ignore_errors=True)
    DATA.mkdir(parents=True)
    os.sync()
    Path("/proc/sys/vm/drop_caches").write_text("3")
    env, args, mount = {}, [], "/data"
    if server == "objelith":
        env = {"OBJELITH_ACCESS_KEY": AK, "OBJELITH_SECRET_KEY": SK}
    elif server == "silo":
        env = {"MINIO_ROOT_USER": AK, "MINIO_ROOT_PASSWORD": SK}
        args = ["silo", "server", "/data", "--address", "127.0.0.1:9000", "--console-address", "127.0.0.1:9001"]
    elif server == "rustfs":
        env = {"RUSTFS_ADDRESS": "127.0.0.1:9000", "RUSTFS_ACCESS_KEY": AK, "RUSTFS_SECRET_KEY": SK}
        os.chown(DATA, 10001, 10001)
    else:
        mount = "/var/lib/garage"
        Path("/bench/garage.toml").write_text(GARAGE)
        args = []
    sh("docker", "run", "-d", "--name", "bench-s3", "--network", "host", "--ulimit", "nofile=1048576",
       "--cpus", str(opts.cpus), "--cpuset-cpus", opts.server_cores, "--memory", opts.memory, "--memory-swap", opts.memory,
       "-v", f"{DATA}:{mount}", *(["-v", "/bench/garage.toml:/etc/garage.toml:ro"] if server == "garage" else []),
       *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], IMAGES[server], *args)
    if server == "garage":
        garage = ("docker", "exec", "bench-s3", "/garage")
        retry(lambda: sh(*garage, "status"))
        node = sh(*garage, "node", "id", "-q").split("@")[0]
        sh(*garage, "layout", "assign", "-z", "dc1", "-c", "300G", node)
        sh(*garage, "layout", "apply", "--version", "1")
        retry(lambda: sh(*garage, "key", "import", "--yes", "-n", "bench", AK, SK))
        sh(*garage, "key", "allow", "--create-bucket", AK)
    # Ready once it takes an upload.
    retry(lambda: sh("./s3anvil", "bench", "put", *anvil_target(server, "/bench/ready"), "--objects", "1", cwd=HOME, env=ENV))


def anvil_target(server, out):
    return ["--endpoint", f"http://127.0.0.1:{PORT.get(server, 9000)}", "--managed-buckets", "1", "--output", str(out)]


def retry(f, seconds=60):
    end = time.time() + seconds
    while True:
        try:
            return f()
        except subprocess.CalledProcessError as e:
            if time.time() > end:
                raise SystemExit(f"gave up on {e.cmd}: {e.stderr}\n{logs()}")
            time.sleep(0.3)


def logs():
    r = subprocess.run(["docker", "logs", "--tail", "20", "bench-s3"], capture_output=True, text=True)
    return r.stdout + r.stderr


def stop():
    subprocess.run(["docker", "rm", "-f", "bench-s3"], capture_output=True)


class Sampler:
    """Counters of the server's cgroup, of the load cores and of the disk, four times a second."""

    def __init__(self, load_cores):
        self.cgroup = Path(f"/sys/fs/cgroup/system.slice/docker-{sh('docker', 'inspect', '-f', '{{.Id}}', 'bench-s3')}.scope")
        self.load = {f"cpu{c}" for c in load_cores}
        self.rows, self.done = [], threading.Event()

    def anon_mib(self):
        return int(next(l for l in (self.cgroup / "memory.stat").read_text().splitlines() if l.startswith("anon ")).split()[1]) / MIB

    def sample(self):
        server = int((self.cgroup / "cpu.stat").read_text().split()[1]) / 1e6
        busy = 0
        for line in Path("/proc/stat").read_text().splitlines():
            f = line.split()
            if f[0] in self.load:
                busy += sum(map(int, f[1:4] + f[6:9])) / os.sysconf("SC_CLK_TCK")
        written = next(int(l.split()[9]) * 512 for l in Path("/proc/diskstats").read_text().splitlines() if l.split()[2] == "md0")
        return time.time(), server, busy, written, self.anon_mib()

    def loop(self):
        while not self.done.wait(0.25):
            self.rows.append(self.sample())

    def __enter__(self):
        self.thread = threading.Thread(target=self.loop)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()

    def window(self, begin, end):
        rows = [r for r in self.rows if begin <= r[0] <= end]
        a, b = rows[0], rows[-1]
        t = b[0] - a[0]
        return dict(server_cpu=(b[1] - a[1]) / t, load_cpu=(b[2] - a[2]) / t, disk_write_mib_s=(b[3] - a[3]) / t / MIB,
                    peak_anon_mib=max(r[4] for r in rows))


def warp(server, test, opts, out):
    op, size, c, objects, rate = TESTS[test]
    cmd = ["warp", op, "--host", f"127.0.0.1:{PORT.get(server, 9000)}", "--access-key", AK, "--secret-key", SK, "--region", "us-east-1",
           "--lookup", "path", "--bucket", f"warp-{test}", "--obj.size", f"{size // KIB}KiB", "--concurrent", str(c),
           "--duration", f"{opts.duration}s", "--noclear", "--no-color", "--benchdata", str(out)]
    if op == "put":
        cmd.append("--disable-multipart")
    if objects:
        cmd += ["--objects", str(objects)]
    if rate:
        cmd += ["--rps-limit", str(rate), "--full"]
    tool(cmd, opts, out)
    if rate:
        return warp_requests(sh("zstdcat", f"{out}.csv.zst"), op.upper())
    d = json.loads(sh("zstdcat", f"{out}.json.zst"))
    t = d["total"]
    begin, end = (datetime.fromisoformat(t[k]).timestamp() for k in ("start_time", "end_time"))
    r = dict(ops_s=t["total_requests"] / (end - begin), mib_s=t["total_bytes"] / (end - begin) / MIB, errors=t["total_errors"],
             requests=t["total_requests"], begin=begin, end=end)
    return r


def warp_requests(table, op):
    """Percentiles over every request: without --full, warp gives them only per 10 seconds."""
    table = csv.DictReader((l for l in table.splitlines() if not l.startswith("#")), delimiter="\t")
    rows = [r for r in table if r["op"] == op]  # not the uploads that prepare the test
    begin, end = (f(datetime.fromisoformat(r[k]).timestamp() for r in rows) for f, k in ((min, "start"), (max, "end")))
    good = sorted(int(r["duration_ns"]) / 1e6 for r in rows if not r["error"])
    return dict(ops_s=len(good) / (end - begin), mib_s=sum(int(r["bytes"]) for r in rows if not r["error"]) / (end - begin) / MIB,
                errors=len(rows) - len(good), requests=len(rows), begin=begin, end=end,
                p50_ms=good[len(good) // 2], p99_ms=good[int(len(good) * 0.99)])


def s3anvil(server, test, opts, out):
    op, size, c, objects, rate = TESTS[test]
    load = ["--duration", str(opts.duration), "--concurrency", str(c)]
    dataset = [*anvil_target(server, out), "--size", str(size)]
    if op == "put":
        cmd = ["s3anvil", "bench", "put", *dataset, "--objects", "2000", "--fresh-keys", *load]
    else:
        seed = tool(["s3anvil", "bench", "put", *dataset, "--objects", str(objects), "--concurrency", str(c)], opts, out)
        # Lengths only, as warp checks them.
        cmd = ["s3anvil", "bench", op, seed.splitlines()[0], "--size-only", *load]
        # warp's mix. s3anvil takes no key order when keys come and go.
        cmd += ["--mix", "get=45,stat=30,put=15,delete=10", "--live-keys", "1000000"] if op == "mixed" else ["--key-order", "random"]
        if rate:
            cmd += ["--rate", str(rate)]
    d = json.loads([l for l in tool(cmd, opts, out).splitlines() if l.startswith("{")][-1])
    Path(f"{out}.json").write_text(json.dumps(d))
    begin = d["phase_start_unix_us"] / 1e6
    r = dict(ops_s=d["successful"] / d["elapsed_s"], mib_s=d["bytes"] / d["elapsed_s"] / MIB, errors=d["failed"], missed=d.get("missed", 0),
             requests=d["successful"], begin=begin, end=begin + d["elapsed_s"])
    if op != "mixed":
        r.update(p50_ms=d["p50_us"] / 1000, p99_ms=d["p99_us"] / 1000)
    return r


def tool(cmd, opts, out):
    r = subprocess.run(["taskset", "-c", opts.load_cores, *cmd], capture_output=True, text=True, env=ENV)
    with open(f"{out}.log", "a") as f:
        f.write(f"$ {' '.join(cmd)}\n{r.stdout}\n{r.stderr}\n")
    if r.returncode:
        raise RuntimeError(f"{' '.join(cmd[:3])} exited with {r.returncode}: {r.stderr[-600:]}")
    return r.stdout


def run(opts):
    n = os.cpu_count()
    # The last cores for the server: the first ones take most interrupts.
    opts.server_cores, opts.load_cores = f"{n - opts.cpus}-{n - 1}", f"0-{n - opts.cpus - 1}"
    servers, tools, tests = opts.servers.split(","), opts.tools.split(","), opts.tests.split(",")
    tag = f"{opts.label}{opts.cpus}c-{opts.memory}"
    raw = RESULTS / f"raw-{tag}"
    raw.mkdir(parents=True, exist_ok=True)
    with open(RESULTS / f"{tag}.jsonl", "a") as f:
        def save(**row):
            f.write(json.dumps(row) + "\n")
            f.flush()
            print(datetime.now().strftime("%H:%M:%S"), " ".join(f"{k}={round(v, 2) if isinstance(v, float) else v}" for k, v in row.items() if k not in ("begin", "end")))
        for r in range(1, opts.rounds + 1):
            for server in servers[(r - 1) % len(servers):] + servers[:(r - 1) % len(servers)]:
                for name in tools if r % 2 else tools[::-1]:
                    start(server, opts)
                    time.sleep(opts.settle)
                    with Sampler(range(n - opts.cpus)) as s:
                        idle = s.anon_mib()
                        for test in tests:
                            row = dict(round=r, server=server, tool=name, test=test)
                            try:
                                m = {"warp": warp, "s3anvil": s3anvil}[name](server, test, opts, raw / f"r{r}-{server}-{name}-{test}")
                                row.update(m, **s.window(m["begin"], m["end"]))
                            except Exception as e:  # recorded, and the other tests go on
                                row["failed"] = f"{type(e).__name__}: {e}"
                            save(**row)
                        time.sleep(opts.settle)
                        save(round=r, server=server, tool=name, test="memory", idle_mib=idle, after_load_mib=s.anon_mib(),
                             oom=sh("docker", "inspect", "-f", "{{.State.OOMKilled}} {{.RestartCount}}", "bench-s3"))
                    (raw / f"r{r}-{server}-{name}-server.log").write_text(logs())
    stop()
    print("DONE")


def report():
    for path in sorted(RESULTS.glob("*.jsonl")):
        values, bad = defaultdict(list), []
        for row in map(json.loads, path.read_text().splitlines()):
            if "failed" in row or row.get("errors") or row.get("missed") or "true" in row.get("oom", ""):
                bad.append(row)
            for k, v in row.items():
                if k not in ("round", "begin", "end", "requests", "errors", "missed") and isinstance(v, (int, float)):
                    values[row["tool"], row["test"], k, row["server"]].append(v)
        print(f"\n## {path.stem}\n")
        servers = [s for s in IMAGES if any(k[3] == s for k in values)]
        print("| tool | test | metric | " + " | ".join(servers) + " |\n|" + "---|" * (3 + len(servers)))
        for key in dict.fromkeys(k[:3] for k in values):
            cells = [f"{statistics.median(v):.4g} [{min(v):.4g}-{max(v):.4g}] n={len(v)}" if (v := values.get((*key, s))) else "-" for s in servers]
            print("| " + " | ".join([*key, *cells]) + " |")
        print(f"\n{len(bad)} rows with failures")
        for row in bad:
            print(json.dumps(row)[:400])


p = argparse.ArgumentParser()
p.add_argument("command", choices=["pull", "run", "report"])
p.add_argument("--cpus", type=int, default=2)
p.add_argument("--memory", default="4g")
p.add_argument("--rounds", type=int, default=5)
p.add_argument("--duration", type=int, default=45)
p.add_argument("--settle", type=int, default=10, help="seconds before memory is read")
p.add_argument("--servers", default=",".join(IMAGES))
p.add_argument("--tools", default="warp,s3anvil")
p.add_argument("--tests", default=",".join(TESTS))
p.add_argument("--label", default="")
o = p.parse_args()
if o.command == "pull":
    pulls = [subprocess.Popen(["docker", "pull", "-q", i]) for i in IMAGES.values()]
    raise SystemExit(max(x.wait() for x in pulls))
elif o.command == "run":
    run(o)
else:
    report()
