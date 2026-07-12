#!/usr/bin/env bash
# A three-node cluster, two disks per node, every node started with the same endpoint list.
# Shards spread over every node; writes through any node show on every node; a user created on
# one node works on the others. With the leader killed, the others elect a new one and go on
# taking writes; the old leader catches up when it returns, and its missed shards are rebuilt.
# A follower that misses more than the log the leader keeps catches up through a snapshot, while
# writes go on.
# Requests without the node key are refused.
#   scripts/cluster-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9800}
WORK=$(mktemp -d); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
# Keep 1 MiB of applied Raft log, so missing a few MB of writes takes a snapshot.
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_RAFT_KEEP_MIB=1
# One pool: plain endpoints, since each argument with a {a...b} range would be a pool of its own.
LIST=$(for n in 1 2 3; do for d in 1 2; do printf 'http://127.0.0.1:%s%s/n%s/d%s ' $((BASE + n)) "$WORK" $n $d; done; done)
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 8 "$WORK"/n*.log; exit 1; }
as() { local who=$1; shift; curl -sS -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$who" "$@"; }
s3() { as rootkey:rootsecret123 "$@"; }
expect() { [ "$1" = "$2" ] || fail "$3: got $2, want $1"; }
start() { # node
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  OBJELITH_LISTEN=127.0.0.1:$((BASE + $1)) "$BIN" $LIST >> "$WORK/n$1.log" 2>&1 & PIDS[$1]=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$(ep "$1")" && return; sleep 0.1; done
  fail "node $1 did not start"
}
same() { # node key file
  curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -o "$WORK/got" "$(ep "$1")/bkt/$2" && cmp -s "$WORK/got" "$3"
}
shards() { # node: shard files on its disks
  fd -t f . "$WORK/n$1/d1/blobs" "$WORK/n$1/d2/blobs" | wc -l
}
leader() { # among the given nodes, the one whose /metrics says it leads
  for _ in $(seq 100); do
    for n in "$@"; do curl -s -m 1 "$(ep "$n")/_metrics" | rg -q '^objelith_leader 1' && { echo "$n"; return; }; done
    sleep 0.1
  done
}
for n in 1 2 3; do start $n; done
L=$(leader 1 2 3); [ -n "$L" ] || fail "no leader elected"
echo "ok: node $L leads"
head -c 5000000 /dev/urandom > "$WORK/big"; head -c 3000 /dev/urandom > "$WORK/small"

expect 200 "$(s3 -X PUT "$(ep 2)/bkt")" "create bucket through node 2"
expect 200 "$(s3 -T "$WORK/big" "$(ep 3)/bkt/big")" "PUT big through node 3"
expect 200 "$(s3 -T "$WORK/small" "$(ep 1)/bkt/small")" "PUT small through node 1"
for n in 1 2 3; do
  same $n big "$WORK/big" && same $n small "$WORK/small" || fail "node $n reads back wrong"
done
[ "$(shards 1)" = 2 ] && [ "$(shards 2)" = 2 ] && [ "$(shards 3)" = 2 ] || fail "nodes hold $(shards 1), $(shards 2), $(shards 3) shards, want 2 each (small is inline)"
echo "ok: writes through any node read back on every node; shards on all three"

OBJELITH_ENDPOINT=$(ep 1) "$BIN" admin user-add alice alicekey alicesecret1 readonly > /dev/null || fail "user-add"
expect 200 "$(as alicekey:alicesecret1 "$(ep 3)/bkt/small")" "alice reads through node 3"
expect 403 "$(as alicekey:alicesecret1 -T "$WORK/small" "$(ep 2)/bkt/alice")" "alice writes through node 2"
echo "ok: a user added on node 1 works on nodes 2 and 3"

code=$(curl -s -o /dev/null -w '%{http_code}' "$(ep 2)/_node/v1/shard?disk=$WORK/n2/d1&id=1" -H "Authorization: Node bad")
expect 403 "$code" "a request with a wrong node key"
echo "ok: a wrong node key is refused"

kill -9 "${PIDS[$L]}"; wait "${PIDS[$L]}" 2>/dev/null
mapfile -t REST < <(printf '%s\n' 1 2 3 | rg -v "^$L$")
N=$(leader "${REST[@]}"); [ -n "$N" ] || fail "no new leader after node $L died"
same "${REST[0]}" big "$WORK/big" || fail "big reads back wrong with node $L down"
expect 200 "$(s3 -T "$WORK/big" "$(ep "${REST[0]}")/bkt/later")" "PUT through node ${REST[0]} with node $L down"
expect 200 "$(s3 -T "$WORK/small" "$(ep "${REST[1]}")/bkt/later-small")" "PUT through node ${REST[1]} with node $L down"
same "${REST[1]}" later "$WORK/big" || fail "later reads back wrong"
echo "ok: node $N leads after node $L died; reads and writes go on"

# An old shard no object references, which only the leader, on another node, can sweep.
ORPHAN="$WORK/n$L/d1/blobs/ab/0000000000000000000000000000abab"
mkdir -p "${ORPHAN%/*}" && echo junk > "$ORPHAN" && touch -d '2 hours ago' "$ORPHAN"
start "$L"
for _ in $(seq 50); do same "$L" later-small "$WORK/small" && break; sleep 0.2; done
same "$L" later-small "$WORK/small" || fail "node $L did not catch up"
same "$L" later "$WORK/big" || fail "later reads back wrong on node $L"
# The leader sweeps once it finds node $L back, which may come after reads healed its shards.
for _ in $(seq 300); do [ -e "$ORPHAN" ] || break; sleep 0.2; done
[ -e "$ORPHAN" ] && fail "the leader did not remove an orphaned shard on node $L"
for _ in $(seq 100); do [ "$(shards "$L")" = 4 ] && break; sleep 0.2; done
[ "$(shards "$L")" = 4 ] || fail "node $L holds $(shards "$L") shards after healing, want 4"
echo "ok: node $L caught up, its missed shards were rebuilt and an orphaned one removed"

N=$(leader 1 2 3); F=$(printf '%s\n' 1 2 3 | rg -v "^$N$" | head -n 1)
kill -9 "${PIDS[$F]}"; wait "${PIDS[$F]}" 2>/dev/null
head -c 100000 /dev/urandom > "$WORK/inline"
expect 204 "$(s3 -X DELETE "$(ep "$N")/bkt/small")" "DELETE small with node $F down"
for i in $(seq 30); do expect 200 "$(s3 -T "$WORK/inline" "$(ep "$N")/bkt/many/$i")" "PUT many/$i"; done
# Small writes through the leader go on while it snapshots for node $F; the acknowledged ones
# are listed in acked.
( i=0; while [ ! -e "$WORK/stop" ]; do
    i=$((i + 1)); [ "$(s3 -T "$WORK/small" "$(ep "$N")/bkt/during/$i")" = 200 ] && echo "$i" >> "$WORK/acked"
  done ) & PIDS[4]=$!
start "$F"
for _ in $(seq 100); do same "$F" many/30 "$WORK/inline" && break; sleep 0.2; done
same "$F" many/30 "$WORK/inline" || fail "node $F did not catch up after missing 3 MB of writes"
rg -q "installed the metadata snapshot" "$WORK/n$F.log" || fail "node $F caught up without a snapshot"
sleep 1; touch "$WORK/stop"; wait "${PIDS[4]}"
[ -s "$WORK/acked" ] || fail "no write was acknowledged while node $F caught up"
expect 404 "$(s3 "$(ep "$F")/bkt/small")" "small, deleted while node $F was down, on node $F"
same "$F" big "$WORK/big" || fail "big reads back wrong on node $F after the snapshot"
while read -r i; do
  for n in 1 2 3; do same "$n" "during/$i" "$WORK/small" || fail "during/$i, acknowledged while node $F caught up, reads back wrong on node $n"; done
done < "$WORK/acked"
echo "ok: node $F caught up through a snapshot after missing 3 MB of writes; $(wc -l < "$WORK/acked") writes made meanwhile read back on every node"
