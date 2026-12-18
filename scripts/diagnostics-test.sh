#!/usr/bin/env bash
# Diagnostics bundles from a three-node cluster: node 1's zip holds the cluster's state, every
# node's system and disks, messages and graph data, and a CPU profile, with no secret in any file. With
# node 3 stopped, the bundle still comes, saying node 3 did not report. With node 2 stopped too,
# the cluster has no leader, and the bundle still comes.
#   scripts/diagnostics-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9830}
WORK=$(mktemp -d); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123
export OBJELITH_NOTIFY_WEBHOOK_ENDPOINT_H1=http://hookuser:hookpass@127.0.0.1:1/in OBJELITH_NOTIFY_WEBHOOK_AUTH_TOKEN_H1=hooktoken
LIST=(); for n in 1 2 3; do LIST+=("http://127.0.0.1:$((BASE + n))$WORK/n$n/d1"); done
fail() { echo "FAIL: $*"; tail -n 5 "$WORK"/n*.log; exit 1; }
start() { # node
  OBJELITH_LISTEN=127.0.0.1:$((BASE + $1)) "$BIN" "${LIST[@]}" >> "$WORK/n$1.log" 2>&1 & PIDS[$1]=$!
}
for n in 1 2 3; do start $n; done
for _ in $(seq 100); do grep -q ok <<< "$(curl -s "http://127.0.0.1:$((BASE + 1))/_health")" && break; sleep 0.1; done
check() { # zip
  python3 -I - "$1" <<'EOF'
import json, sys, zipfile
z = zipfile.ZipFile(sys.argv[1])
assert z.testzip() is None
names = z.namelist()
leaks = [n for n in names for s in (b"rootsecret123", b"hooktoken", b"hookpass") if s in z.read(n)]
nodes = json.loads(z.read("summary.json"))["nodes"]
reported = sum(n["reported"] for n in nodes)
def names_its_disks(name):
    disks = json.loads(z.read(name))["disks"]
    return disks and all(d["fs_type"] for d in disks)
systems = sum(1 for n in names if n.endswith("/system.json") and names_its_disks(n))
print(f"{len(names)} files, {reported} of {len(nodes)} nodes reported, {systems} systems, profile {'profile.json' in names}, leaks {leaks or 'none'}")
EOF
}
cd "$WORK" || exit 1
OBJELITH_ENDPOINT=http://127.0.0.1:$((BASE + 1)) "$BIN" admin diagnostics 1 > out.txt || fail "diagnostics: $(cat out.txt)"
got=$(check "$(cut -d: -f1 out.txt)")
[[ "$got" == *"3 of 3 nodes reported, 3 systems, profile True, leaks none" ]] || fail "bundle: $got"
echo "ok: $got"

kill -9 "${PIDS[3]}"; wait "${PIDS[3]}" 2>/dev/null
rm -f objelith-diagnostics-*.zip
OBJELITH_ENDPOINT=http://127.0.0.1:$((BASE + 1)) "$BIN" admin diagnostics > out.txt || fail "diagnostics without node 3: $(cat out.txt)"
got=$(check "$(cut -d: -f1 out.txt)")
[[ "$got" == *"2 of 3 nodes reported, 2 systems, profile False, leaks none" ]] || fail "bundle without node 3: $got"
echo "ok: with node 3 stopped: $got"

kill -9 "${PIDS[2]}"; wait "${PIDS[2]}" 2>/dev/null
# Null once a follower has given up on the old leader; a leader that lost both peers keeps leading.
leaderless() { grep -q '"leader":null' <<< "$(curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "http://127.0.0.1:$((BASE + 1))/_admin/v1/cluster" | tr -d ' \n')"; }
for _ in $(seq 100); do leaderless && break; sleep 0.1; done
leaderless || fail "node 1 still follows a leader"
rm -f objelith-diagnostics-*.zip
OBJELITH_ENDPOINT=http://127.0.0.1:$((BASE + 1)) "$BIN" admin diagnostics > out.txt || fail "diagnostics without a leader: $(cat out.txt)"
got=$(check "$(cut -d: -f1 out.txt)")
[[ "$got" == *"1 of 3 nodes reported, 1 systems, profile False, leaks none" ]] || fail "bundle with no leader: $got"
echo "ok: with no leader: $got"
