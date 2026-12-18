#!/usr/bin/env bash
# Pools across nodes: pool A with one disk on each of four nodes, pool B on the first three, and
# three voters, so node 4 is a learner with no disk outside pool A. Decommissioning pool A moves
# its blobs to pool B. Pool A is not ready to leave while a node that stays keeps its Raft state
# on it; restarted one at a time with both pools, nodes 1 to 3 move it to pool B. Node 4 leaves
# with pool A, so its Raft state there holds nothing back. Node 1 then calls A
# ready to leave only once no disk of A holds a shard file: a stray shard on node 2's disk,
# which node 1 checks over the node API, holds it back, as does node 3 being down. The nodes
# then restart without pool A (and without node 4), and every object reads back through every
# node.
#   scripts/cluster-pools-test.sh
set -uo pipefail
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9880}
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=poolkey OBJELITH_SECRET_KEY=poolsecret123 OBJELITH_ENDPOINT=http://127.0.0.1:$((BASE + 1)) OBJELITH_VOTERS=3
NODES="1 2 3 4"
pool() { # disk nodes...
  local disk=$1; shift
  for n in "$@"; do printf 'http://127.0.0.1:%s%s/n%s/%s ' $((BASE + n)) "$WORK" "$n" "$disk"; done
}
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -n 5 "$WORK"/n*.log; exit 1; }
start() { # node pools...
  local n=$1; shift
  OBJELITH_LISTEN=127.0.0.1:$((BASE + n)) "$BIN" "$@" >> "$WORK/n$n.log" 2>&1 & PIDS[n]=$!
}
stop() { kill -9 "${PIDS[$1]}"; wait "${PIDS[$1]}" 2>/dev/null; }
ready() {
  local n
  for n in $NODES; do
    for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$(ep "$n")/_health")" = 200 ] && continue 2; sleep 0.1; done
    fail "node $n is not ready"
  done
}
pools() { "$BIN" admin pools || fail "admin pools"; }
removal() { pools | jq -r --arg t "$TAG" '.[] | select(.pool == $t) | .removal'; }
check() { # what
  local n key sum
  for n in $NODES; do
    while read -r key sum; do
      [ "$(s3 "$(ep "$n")/bkt/$key" | md5sum | cut -c1-32)" = "$sum" ] || fail "$1: $key reads wrong through node $n"
    done < "$WORK/objects"
  done
  echo "ok: $1: $(wc -l < "$WORK/objects") objects read back through every node"
}

A=$(pool a 1 2 3 4); B=$(pool b 1 2 3)
for n in $NODES; do start "$n" "$A" "$B"; done; ready
[ "$(pools | jq length)" = 2 ] || fail "want 2 pools: $(pools)"
s3 -o /dev/null -X PUT "$(ep 1)/bkt" || fail "create bucket"
for i in $(seq 12); do
  head -c $((i * 300000)) /dev/urandom > "$WORK/body"
  s3 -o /dev/null -T "$WORK/body" "$(ep $(( i % 4 + 1 )))/bkt/obj$i" || fail "PUT obj$i"
  echo "obj$i $(md5sum < "$WORK/body" | cut -c1-32)" >> "$WORK/objects"
done
sleep 4.2 # admin pools shares one scan for 4 s
TAG=$(pools | jq -r '.[0].pool')
[ "$(pools | jq '.[0].blobs')" -gt 0 ] || fail "pool A took no blobs: $(pools)"

"$BIN" admin decommission "$TAG" > /dev/null || fail "decommission"
for _ in $(seq 120); do grep -q "Raft state" <<< "$(removal)" && break; sleep 0.5; done
grep -q "keeps its node's Raft state" <<< "$(removal)" || fail "pool A is not held back by the Raft state on it: $(removal)"
echo "ok: pool A emptied over four nodes, held back by the Raft state nodes 1 to 3 keep on it"
for n in 3 2 1; do
  stop "$n"; start "$n" "$A" "$B"; ready
  grep -q "moved the Raft state from $WORK/n$n/a/raft to $WORK/n$n/b/raft" "$WORK/n$n.log" || fail "node $n did not move its Raft state"
done
sleep 4.2
[ "$(removal)" = ready ] || fail "pool A is not ready to leave once every node moved its Raft state: $(removal)"
[ -d "$WORK/n4/a/raft" ] || fail "node 4 lost its Raft state"
echo "ok: restarted one at a time, nodes 1 to 3 moved their Raft state to pool B; pool A is ready to leave with node 4"

stray=$WORK/n2/a/blobs/00/$(printf '%032x' 0)
mkdir -p "$(dirname "$stray")" && echo stray > "$stray"
sleep 4.2 # admin pools shares one scan for 4 s
grep -q "shard files remain" <<< "$(removal)" || fail "a stray shard on node 2 did not hold pool A back: $(removal)"
rm "$stray"
sleep 4.2
[ "$(removal)" = ready ] || fail "pool A is not ready once the stray shard is gone: $(removal)"
echo "ok: node 1 holds pool A back while node 2's disk of it holds a shard file"

stop 3
sleep 4.2
for _ in $(seq 50); do grep -q "not every disk answered\|blobs are left" <<< "$(removal)" && break; sleep 0.2; done
grep -q "not every disk answered" <<< "$(removal)" || fail "node 3 down did not hold pool A back: $(removal)"
echo "ok: node 1 holds pool A back while node 3, with a disk of it, is down"
start 3 "$A" "$B"; ready
check "pool A decommissioned"

for n in $NODES; do stop "$n"; done
NODES="1 2 3"
for n in $NODES; do start "$n" "$B"; done; ready
[ "$(pools | jq length)" = 1 ] || fail "want 1 pool: $(pools)"
check "without pool A"
