#!/usr/bin/env python3
"""Paced S3 load that proves what it wrote; cloud-test.sh runs it on the client VM.

  cloud-load.py run    --hosts a,b,c --tag T --seconds 60 [--rate 300] [--workers 16] [--keep 2000]
  cloud-load.py verify --hosts a,b,c --tag T      every acknowledged key, through every node
  cloud-load.py whole  --tag T --seconds 180      wait until every shard of every live blob is intact
  cloud-load.py fill   --hosts a,b,c --tag T --gib 20
  cloud-load.py selftest

Each worker writes unique keys through one node and reads each back through another. A failed
write has an unknown outcome, so its key is not checked again. Each worker also overwrites one
register: a read that returns less than the last acknowledged value is a stale read.
Bodies follow from the key, so a check compares every byte. Stdlib only.
"""
import argparse, array, gzip, hashlib, hmac, http.client, json, os, random, subprocess, sys, threading, time
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor

AK, SK = os.environ.get("OBJELITH_ACCESS_KEY", ""), os.environ.get("OBJELITH_SECRET_KEY", "")
BUCKET, PORT, TIMEOUT = "cloudtest", 9000, 5
NOISE = random.Random(1).randbytes(9 << 20)
BIG = 8 << 20


def size_of(i):
    """Mostly inline objects (up to 128 KiB go through Raft), some blobs, a few multi-block ones."""
    return 3_000_000 if i % 64 == 1 else 300_000 if i % 8 == 2 else 1000 + (i * 7919) % 60_000


def body_of(key, size):
    h = int.from_bytes(hashlib.md5(key.encode()).digest()[:4], "big")
    head = (key + "\n").encode()
    at = h % (len(NOISE) - size)
    return head + NOISE[at:at + size - len(head)]


def mac(k, s):
    return hmac.new(k, s.encode(), hashlib.sha256).digest()


def signed(method, host, path):
    now = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    day, un = now[:8], "UNSIGNED-PAYLOAD"
    names = "host;x-amz-content-sha256;x-amz-date"
    canon = f"{method}\n{path}\n\nhost:{host}\nx-amz-content-sha256:{un}\nx-amz-date:{now}\n\n{names}\n{un}"
    scope = f"{day}/us-east-1/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{now}\n{scope}\n{hashlib.sha256(canon.encode()).hexdigest()}"
    k = mac(mac(mac(mac(("AWS4" + SK).encode(), day), "us-east-1"), "s3"), "aws4_request")
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    return {"Host": host, "x-amz-date": now, "x-amz-content-sha256": un,
            "Authorization": f"AWS4-HMAC-SHA256 Credential={AK}/{scope}, SignedHeaders={names}, Signature={sig}"}


class Client:
    """One keep-alive connection per node. Never retries: the caller counts each failure."""

    def __init__(self, hosts):
        self.hosts, self.conns = hosts, {}

    def call(self, n, method, key, body=None):
        host = f"{self.hosts[n % len(self.hosts)]}:{PORT}"
        path = f"/{BUCKET}/{key}" if key else f"/{BUCKET}"
        try:
            c = self.conns.get(host)
            if c is None:
                c = self.conns[host] = http.client.HTTPConnection(host, timeout=TIMEOUT)
            c.request(method, path, body=body, headers=signed(method, host, path))
            r = c.getresponse()
            return r.status, r.read()
        except (OSError, http.client.HTTPException) as e:
            self.conns.pop(host).close()
            return type(e).__name__, b""


class Stats:
    def __init__(self, start, raw=None):
        self.lock, self.start = threading.Lock(), start
        self.raw = raw                      # every request, as CSV
        self.lat = {}                       # (op, 10 s window) -> ms
        self.errors, self.err_secs = Counter(), Counter()
        self.ok = Counter()
        self.violations = []
        self.last_put, self.gap, self.gap_at = start, 0.0, 0.0

    def add(self, op, n, status, t0, good):
        t = time.time()
        with self.lock:
            if self.raw:
                self.raw.write(f"{t0 - self.start:.4f},{op},{n + 1},{status},{(t - t0) * 1e3:.3f},{int(good)}\n")
            if good:
                self.ok[op] += 1
                self.lat.setdefault((op, int((t0 - self.start) // 10)), array.array("f")).append((t - t0) * 1e3)
                if op == "PUT":
                    if t - self.last_put > self.gap:
                        self.gap, self.gap_at = t - self.last_put, self.last_put - self.start
                    self.last_put = max(t, self.last_put)
            else:
                self.errors[f"{op} node{n + 1} {status}"] += 1
                self.err_secs[int(t - self.start)] += 1

    def bad(self, what):
        with self.lock:
            self.violations.append(f"{time.time() - self.start:.1f}s {what}")


def pct(v, p):
    return round(v[min(len(v) - 1, int(len(v) * p))], 1) if v else None


def worker(w, a, hosts, st, until, state):
    c, n = Client(hosts), len(hosts)
    live, deleted = deque(), []
    reg, last, seq, unsure = f"{a.tag}/reg/{w}", 0, 0, set()
    period, due, i, node = a.workers / a.rate, st.start + w / a.rate, 0, w % n

    def check(key, size, via, what):
        t0 = time.time()
        status, got = c.call(via, "GET", key)
        good = status == 200 and got == body_of(key, size)
        st.add("GET", via, status, t0, good)
        if status == 404 or (status == 200 and not good):
            st.bad(f"{what}: {key} via node{via + 1}: {status}, {len(got)} of {size} bytes")
        return good

    while time.time() < until:
        time.sleep(max(0, due - time.time()))
        # Work that fell behind is dropped, not made up in a burst.
        due = max(due + period, time.time() - period)
        i += 1
        other = (node + 1 + i % (n - 1)) % n if n > 1 else 0
        if i % 4 == 0:
            seq += 1
            t0 = time.time()
            status, _ = c.call(node, "PUT", reg, str(seq).encode())
            st.add("PUT", node, status, t0, status == 200)
            if status == 200:
                last = seq
            else:
                unsure.add(seq)
                node = (node + 1) % n
            t0 = time.time()
            status, got = c.call(other, "GET", reg)
            if status == 200:
                v = int(got)
                # A write that timed out may still land later, over a newer one.
                if v < last and v not in unsure:
                    st.bad(f"STALE: register {w} read {v} after {last} was acknowledged, via node{other + 1}")
            elif status == 404 and last:
                st.bad(f"LOST: register {w} is gone via node{other + 1}")
            st.add("GET", other, status, t0, status == 200 or (status == 404 and not last))
            continue
        size = size_of(i)
        key = f"{a.tag}/{w}/{i}"
        t0 = time.time()
        status, _ = c.call(node, "PUT", key, body_of(key, size))
        st.add("PUT", node, status, t0, status == 200)
        if status != 200:
            node = (node + 1) % n
            continue
        live.append((key, size))
        check(key, size, other, "READ AFTER WRITE")
        if len(live) > a.keep or i % 16 == 5:
            old, osize = live.popleft()
            check(old, osize, other, "LOST")
            t0 = time.time()
            status, _ = c.call(node, "DELETE", old)
            st.add("DELETE", node, status, t0, status == 204)
            if status == 204:
                deleted.append(old)
                del deleted[:-500]
    with st.lock:
        state["live"] += live
        state["deleted"] += deleted
        state["regs"][reg] = [last, sorted(unsure)]


def run(a, hosts):
    c = Client(hosts)
    for _ in range(100):
        if any(c.call(n, "PUT", "")[0] in (200, 409) for n in range(len(hosts))):
            break
        time.sleep(0.2)
    else:
        sys.exit("no node takes writes")
    raw = gzip.open(f"{a.tag}.csv.gz", "wt", compresslevel=3)
    raw.write("start_s,op,node,status,ms,ok\n")
    st, state = Stats(time.time(), raw), {"live": [], "deleted": [], "regs": {}}
    ts = [threading.Thread(target=worker, args=(w, a, hosts, st, st.start + a.seconds, state)) for w in range(a.workers)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    raw.close()
    end = st.start + a.seconds
    if end - st.last_put > st.gap:
        st.gap, st.gap_at = end - st.last_put, st.last_put - st.start
    json.dump(state, open(f"{a.tag}.keys", "w"))
    out = {"tag": a.tag, "start": st.start, "seconds": a.seconds, "ok": dict(st.ok), "errors": dict(st.errors.most_common()),
           "error_seconds": sorted(st.err_secs), "write_gap_s": round(st.gap, 2), "write_gap_at": round(st.gap_at, 1),
           "violations": len(st.violations), "first_violations": st.violations[:20], "windows": []}
    for op in ("PUT", "GET"):
        v = sorted(x for (o, _), l in st.lat.items() if o == op for x in l)
        out[op] = {"p50": pct(v, .5), "p99": pct(v, .99), "max": pct(v, 1)}
    for win in sorted({k[1] for k in st.lat}):
        p, g = (sorted(st.lat.get((o, win), [])) for o in ("PUT", "GET"))
        out["windows"].append([win * 10, len(p), pct(p, .5), pct(p, .99), len(g), pct(g, .5), pct(g, .99)])
    json.dump(out, open(f"{a.tag}.json", "w"))
    print(json.dumps({k: v for k, v in out.items() if k != "windows"}))


def verify_part(args):
    hosts, items = args
    out = []

    def one(part):
        c = Client(hosts)
        for kind, key, want in part:
            for n in range(len(hosts)):
                # Unavailable is not lost: retry, then report it as what it is.
                for _ in range(10):
                    status, got = c.call(n, "GET", key)
                    if status in (200, 404):
                        break
                    time.sleep(0.5)
                if kind == "live":
                    ok = status == 200 and got == body_of(key, want)
                elif kind == "deleted":
                    ok = status == 404
                else:
                    last, unsure = want
                    ok = (status == 404 and not last) or (status == 200 and (int(got) >= last or int(got) in unsure))
                if not ok:
                    out.append(f"{kind} {key} via node{n + 1}: {status}, {len(got)} bytes")

    with ThreadPoolExecutor(8) as ex:
        list(ex.map(one, [items[i::8] for i in range(8)]))
    return out


def verify(a, hosts):
    s = json.load(open(f"{a.tag}.keys"))
    items = [("live", k, n) for k, n in s["live"]] + [("deleted", k, 0) for k in s["deleted"]] + [("reg", k, v) for k, v in s["regs"].items()]
    with ProcessPoolExecutor(2) as ex:
        bad = [b for part in ex.map(verify_part, [(hosts, items[i::2]) for i in range(2)]) for b in part]
    print(json.dumps({"tag": a.tag, "live": len(s["live"]), "deleted": len(s["deleted"]), "reads": len(items) * len(hosts), "bad": len(bad), "first_bad": bad[:20]}))
    sys.exit(bool(bad))


def whole(a, hosts):
    todo = [k for k, n in json.load(open(f"{a.tag}.keys"))["live"] if n > 128 << 10]
    env, total, t0, first = dict(os.environ, OBJELITH_ENDPOINT=f"http://{hosts[0]}:{PORT}"), len(todo), time.time(), None

    def states(key):
        r = subprocess.run(["objelith", "admin", "inspect", BUCKET, key], env=env, capture_output=True, text=True)
        try:
            return key, [s["state"] for b in json.loads(r.stdout)["blobs"] for s in b["shards"]] or ["no shards"]
        except (ValueError, KeyError):
            return key, [(r.stdout + r.stderr).strip()[:100]]

    while True:
        with ThreadPoolExecutor(4) as ex:
            bad = [(k, s) for k, s in ex.map(states, todo) if set(s) != {"ok"}]
        first = len(bad) if first is None else first
        if not bad or time.time() - t0 > a.seconds:
            break
        todo = [k for k, _ in bad]
        time.sleep(2)
    print(json.dumps({"tag": a.tag, "blobs": total, "not_whole_at_first": first, "not_whole": len(bad), "seconds": round(time.time() - t0, 1), "first_bad": bad[:5]}))
    sys.exit(bool(bad))


def fill(a, hosts):
    count, t0 = a.gib * 1024 // 8, time.time()

    def one(w):
        c, live = Client(hosts), []
        for i in range(w, count, 8):
            key = f"{a.tag}/{i}"
            for n in range(20):
                if c.call(w + n, "PUT", key, body_of(key, BIG))[0] == 200:
                    live.append((key, BIG))
                    break
                time.sleep(0.5)
        return live

    Client(hosts).call(0, "PUT", "")
    with ThreadPoolExecutor(8) as ex:
        live = [x for part in ex.map(one, range(8)) for x in part]
    json.dump({"live": live, "deleted": [], "regs": {}}, open(f"{a.tag}.keys", "w"))
    s = time.time() - t0
    print(json.dumps({"tag": a.tag, "objects": len(live), "wanted": count, "seconds": round(s, 1), "mib_s": round(len(live) * 8 / s, 1)}))


def selftest():
    for i in range(1, 200):
        b = body_of(f"t/{i}", size_of(i))
        assert len(b) == size_of(i) and b == body_of(f"t/{i}", size_of(i)) and b != body_of(f"u/{i}", size_of(i))
    assert len(body_of("t/big", BIG)) == BIG
    # Every 4th step writes a register, so the sizes must fall on the others.
    assert {size_of(i) for i in range(1, 65) if i % 4} >= {300_000, 3_000_000}
    st = Stats(time.time() - 10)
    st.add("PUT", 0, 200, time.time(), True)
    assert 9.9 < st.gap < 10.5 and pct([1, 2, 3], .5) == 2 and pct([], .5) is None
    print("ok")


p = argparse.ArgumentParser()
p.add_argument("cmd", choices=["run", "verify", "whole", "fill", "selftest"])
p.add_argument("--hosts", default="127.0.0.1")
p.add_argument("--tag", default="t")
p.add_argument("--seconds", type=float, default=60)
p.add_argument("--rate", type=float, default=300)
p.add_argument("--workers", type=int, default=16)
p.add_argument("--keep", type=int, default=2000)
p.add_argument("--gib", type=int, default=20)
if __name__ == "__main__":
    a = p.parse_args()
    selftest() if a.cmd == "selftest" else {"run": run, "verify": verify, "whole": whole, "fill": fill}[a.cmd](a, a.hosts.split(","))
