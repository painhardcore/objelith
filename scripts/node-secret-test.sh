#!/usr/bin/env bash
# Three nodes with OBJELITH_NODE_SECRET: the cluster works and warns that its node traffic is
# plain HTTP. The node API refuses requests signed with root's keys, and S3 refuses the node
# scheme. A node started with another node secret is refused by the others and says why. The
# root secret then rotates one node at a time, with writes and reads in between: each node takes
# the secret it was started with. Last, the node secret rolls to a new one, one node at a time,
# in three rounds (accept the new one, sign with it, drop the old one), with writes and reads
# after every restart.
#   scripts/node-secret-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9850}
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123 OBJELITH_NODE_SECRET=node-secret-0123456789
OLD=rootkey:rootsecret123; NEW=rootkey:newrootsecret456
# One pool: plain endpoints, since each argument with a {a...b} range would be a pool of its own.
LIST=$(for n in 1 2 3; do for d in 1 2; do printf 'http://127.0.0.1:%s%s/n%s/d%s ' $((BASE + n)) "$WORK" $n $d; done; done)
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 8 "$WORK"/n*.log; exit 1; }
as() { local who=$1; shift; curl -sS -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$who" "$@"; }
expect() { [ "$1" = "$2" ] || fail "$3: got $2, want $1"; }
start() { # node [VAR=value...]
  local n=$1; shift
  # shellcheck disable=SC2086 # the list is split into endpoints on purpose
  env "$@" OBJELITH_LISTEN=127.0.0.1:$((BASE + n)) "$BIN" $LIST >> "$WORK/n$n.log" 2>&1 & PIDS[$n]=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$(ep "$n")" && return; sleep 0.1; done
  fail "node $n did not start"
}
stop() { kill -9 "${PIDS[$1]}"; wait "${PIDS[$1]}" 2>/dev/null; }
ready() { # node: answers /_health with 200: it has a leader and a write quorum
  for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$(ep "$1")/_health")" = 200 ] && return; sleep 0.1; done
  fail "node $1 is not ready: $(curl -s "$(ep "$1")/_health")"
}
same() { # node keys key file
  curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$2" -o "$WORK/got" "$(ep "$1")/bkt/$3" && cmp -s "$WORK/got" "$4"
}
head -c 300000 /dev/urandom > "$WORK/body"

for n in 1 2 3; do start $n; done
for n in 1 2 3; do ready $n; done
expect 200 "$(as $OLD -X PUT "$(ep 2)/bkt")" "create bucket through node 2"
expect 200 "$(as $OLD -T "$WORK/body" "$(ep 3)/bkt/a")" "PUT through node 3"
for n in 1 2 3; do same $n $OLD a "$WORK/body" || fail "node $n reads back wrong"; done
for n in 1 2 3; do grep -q "warning: nodes talk over plain HTTP" "$WORK/n$n.log" || fail "node $n gave no plain-HTTP warning"; done
[ "$(grep -c "plain HTTP" "$WORK/n1.log")" = 1 ] || fail "the plain-HTTP warning is not a single line"
echo "ok: three nodes with a node secret take writes through any node and read them on all; each warned once of plain HTTP"

expect 403 "$(as $OLD "$(ep 2)/_node/v1/df?disk=$WORK/n2/d1")" "a node API request signed with root's keys"
expect 403 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Node rootsecret123" "$(ep 2)/_node/v1/df?disk=$WORK/n2/d1")" "the root secret as a node key"
expect 403 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Node node-secret-0123456789" "$(ep 2)/_node/v1/df?disk=$WORK/n2/d1")" "the node secret itself as a node key"
expect 403 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Node node-secret-0123456789" "$(ep 2)/bkt/a")" "the node scheme on S3"
echo "ok: the node API refuses root's keys and secrets; S3 refuses the node scheme"

stop 3
start 3 OBJELITH_NODE_SECRET=another-node-secret-0000
for _ in $(seq 100); do grep -q "not a node of this set" "$WORK/n3.log" && break; sleep 0.1; done
grep -q "403 Forbidden not a node of this set: the node key differs" "$WORK/n3.log" || fail "node 3, with another node secret, did not log why it is refused"
expect 503 "$(curl -s -o /dev/null -w '%{http_code}' "$(ep 3)/_health")" "node 3's health with another node secret"
# Node 3 may have led: the others then elect a new leader first.
for _ in $(seq 100); do { curl -s "$(ep 1)/_metrics"; curl -s "$(ep 2)/_metrics"; } | grep -q '^objelith_leader 1' && break; sleep 0.1; done
ready 1
expect 200 "$(as $OLD -T "$WORK/body" "$(ep 1)/bkt/b")" "PUT through node 1 while node 3 is refused"
same 2 $OLD b "$WORK/body" || fail "node 2 reads b wrong"
echo "ok: a node with another node secret is refused and logs why; the others go on"
stop 3
# It stops before it binds or opens a disk.
# shellcheck disable=SC2086
OBJELITH_NODE_SECRET=short OBJELITH_LISTEN=127.0.0.1:$((BASE + 3)) timeout 10 "$BIN" $LIST > "$WORK/short.log" 2>&1 && fail "started with a 5-character node secret"
grep -q "OBJELITH_NODE_SECRET must have at least 16 characters" "$WORK/short.log" || fail "no reason given for the short node secret: $(cat "$WORK/short.log")"
echo "ok: a node secret under 16 characters is refused at startup"

start 3
ready 3
same 3 $OLD b "$WORK/body" || fail "node 3 did not catch up on b"
echo "ok: node 3, back with the right node secret, caught up"

# Rotate the root secret one node at a time; the node secret stays.
for n in 1 2 3; do
  stop $n
  start $n OBJELITH_SECRET_KEY=newrootsecret456
  for m in 1 2 3; do ready $m; done
  expect 403 "$(as $OLD "$(ep $n)/bkt/a")" "the old root secret on rotated node $n"
  expect 200 "$(as $NEW -T "$WORK/body" "$(ep $n)/bkt/r$n")" "PUT r$n with the new root secret through node $n"
  for m in 1 2 3; do
    keys=$OLD; [ "$m" -le "$n" ] && keys=$NEW
    same $m "$keys" "r$n" "$WORK/body" && same $m "$keys" a "$WORK/body" || fail "node $m reads wrong after node $n rotated"
  done
done
echo "ok: the root secret rotated one node at a time, with writes and reads on every node in between"

# shellcheck disable=SC2086
OBJELITH_NODE_SECRET_PREVIOUS=$OBJELITH_NODE_SECRET OBJELITH_LISTEN=127.0.0.1:$((BASE + 3)) timeout 10 "$BIN" $LIST > "$WORK/same.log" 2>&1 && fail "started with the node secret as the previous one"
grep -q "OBJELITH_NODE_SECRET_PREVIOUS must differ" "$WORK/same.log" || fail "no reason given for a previous node secret equal to the node secret: $(cat "$WORK/same.log")"

# Roll the node secret to a new one, one node at a time, in three rounds: accept the new secret,
# sign with it, drop the old one. Every node must stay ready, and take writes and reads, after
# each restart.
OLDNS=$OBJELITH_NODE_SECRET; NEWNS=new-node-secret-4567; i=0
for round in "$OLDNS $NEWNS" "$NEWNS $OLDNS" "$NEWNS"; do
  read -r ns prev <<< "$round"
  for n in 1 2 3; do
    stop $n
    start $n OBJELITH_SECRET_KEY=newrootsecret456 OBJELITH_NODE_SECRET="$ns" OBJELITH_NODE_SECRET_PREVIOUS="${prev:-}"
    for m in 1 2 3; do ready $m; done
    i=$((i + 1))
    expect 200 "$(as $NEW -T "$WORK/body" "$(ep $n)/bkt/s$i")" "PUT s$i after node $n restarted with '$round'"
    for m in 1 2 3; do same $m $NEW "s$i" "$WORK/body" || fail "node $m reads s$i wrong after node $n restarted with '$round'"; done
  done
done
same 1 $NEW a "$WORK/body" || fail "a, written before the rolls, reads wrong"
echo "ok: the node secret rolled to a new one in three rounds of restarts, with every node ready, writing and reading after each"
