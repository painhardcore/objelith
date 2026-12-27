#!/usr/bin/env bash
# A three-node cluster, two disks per node, every node started with the same endpoint list.
# Shards spread over every node; writes through any node show on every node; a user or event
# target added on one node works on the others. A node's disk that fails comes back without a restart, and the
# node rebuilds the shards it missed. With the leader killed, the others elect a new one and go on
# taking writes; the old leader catches up when it returns, and its missed shards are rebuilt.
# A leader that is stopped rather than killed hands over before it exits.
# A follower that misses more than the log the leader keeps catches up through a snapshot, while
# writes go on.
# A follower that hangs holds up one write for seconds, not a minute.
# Requests without the node key are refused. A node that lost its Raft state refuses to start, and
# one that loses it while it leads stops leading. A node started on empty disks catches up.
#   scripts/cluster-test.sh
set -uo pipefail
# Shards go as soon as nothing refers to them, so the counts below hold at once.
export OBJELITH_REMOVE_GRACE_SECS=0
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
finished() { # directories: their shard files, without the temporary ones of writes and rebuilds
  fd -t f '^[0-9a-f]{32}$' "$@"
}
shards() { # node: shard files on its disks
  finished "$WORK/n$1/d1/blobs" "$WORK/n$1/d2/blobs" | wc -l
}
leader() { # among the given nodes, the one whose /metrics says it leads
  for _ in $(seq 100); do
    for n in "$@"; do rg -q '^objelith_leader 1' <<< "$(curl -s -m 1 "$(ep "$n")/_metrics")" && { echo "$n"; return; }; done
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
OBJELITH_ENDPOINT=$(ep 1) "$BIN" admin connection-add webhook HOOK endpoint=http://127.0.0.1:9/in > /dev/null || fail "connection-add"
NOTE="<NotificationConfiguration><QueueConfiguration><Id>h</Id><Queue>arn:objelith:sqs::HOOK:webhook</Queue><Event>s3:ObjectRemoved:*</Event></QueueConfiguration></NotificationConfiguration>"
expect 200 "$(s3 -X PUT "$(ep 3)/bkt?notification" -d "$NOTE")" "a rule for the webhook through node 3"
expect 200 "$(s3 -X PUT "$(ep 2)/bkt?notification" -d "<NotificationConfiguration/>")" "rules removed through node 2"
echo "ok: an event target added on node 1 works on nodes 2 and 3"

# Node 2's second disk (the first holds its Raft log) goes away; a write through node 2 fails it.
D=$WORK/n2/d2
mv "$D" "$D.away"
expect 200 "$(s3 -T "$WORK/big" "$(ep 2)/bkt/while-down")" "PUT through node 2 with a disk away"
rg -q "disk $D is offline until it passes a probe" "$WORK/n2.log" || fail "node 2 did not fail its disk"
mv "$D.away" "$D"
for _ in $(seq 300); do rg -q "checked .* blobs, rebuilt [1-9][0-9]* shards" "$WORK/n2.log" && break; sleep 0.1; done
rg -q "disk $D is back online" "$WORK/n2.log" || fail "node 2's disk did not come back"
[ "$(finished "$D/blobs" | wc -l)" = "$(finished "$WORK/n1/d2/blobs" | wc -l)" ] || fail "node 2's disk holds $(finished "$D/blobs" | wc -l) shards, node 1's $(finished "$WORK/n1/d2/blobs" | wc -l)"
for n in 1 2 3; do same $n while-down "$WORK/big" || fail "node $n reads while-down wrong"; done
echo "ok: node 2's disk came back without a restart and got the shard it missed"

# As the orphan sweep does to an upload that was idle for over an hour.
s3 --limit-rate 1M -T "$WORK/big" "$(ep 1)/bkt/swept" > /dev/null & SLOW=$!
sleep 2
[ "$(fd -t f 'put-' "$WORK/n2/d1/blobs" -X rm -v | wc -l)" = 1 ] || fail "node 2 has no temporary file of an upload under way"
wait $SLOW
rg -q "disk $WORK/n2/d1 is" "$WORK/n2.log" && fail "node 2 took a disk offline for a temporary file that was swept"
expect 204 "$(s3 -X DELETE "$(ep 1)/bkt/swept")" "DELETE swept"
echo "ok: an upload whose temporary file was swept leaves the disk online"

code=$(curl -s -o /dev/null -w '%{http_code}' "$(ep 2)/_node/v1/shard?disk=$WORK/n2/d1&id=1" -H "Authorization: Node bad")
expect 403 "$code" "a request with a wrong node key"
echo "ok: a wrong node key is refused"

for d in n2/d2 n3/d2; do mv "$WORK/$d/blobs" "$WORK/$d/gone"; touch "$WORK/$d/blobs"; done
for i in $(seq 4); do s3 -T "$WORK/big" "$(ep 1)/bkt/bad$i" > /dev/null; done
for i in $(seq 12); do
  expect 200 "$(s3 -T "$WORK/big" "$(ep 1)/bkt/bad$i")" "PUT $i with a broken disk on nodes 2 and 3"
  same 1 "bad$i" "$WORK/big" || fail "GET $i with a broken disk on nodes 2 and 3"
  sleep 1
done
for d in n2/d2 n3/d2; do rm "$WORK/$d/blobs"; mv "$WORK/$d/gone" "$WORK/$d/blobs"; done
want=$(finished "$WORK/n1/d1/blobs" | wc -l)
for _ in $(seq 400); do [ "$(finished "$WORK/n2/d2/blobs" | wc -l) $(finished "$WORK/n3/d2/blobs" | wc -l)" = "$want $want" ] && break; sleep 0.1; done
expect "$want $want" "$(finished "$WORK/n2/d2/blobs" | wc -l) $(finished "$WORK/n3/d2/blobs" | wc -l)" "shards on the repaired disks"
online() { curl -s "$(ep "$1")/_metrics" | rg -c '^objelith_disk_online\{.*\} 1'; }
wait_all_online() { # node
  for _ in $(seq 400); do [ "$(online "$1")" = 6 ] && return; sleep 0.1; done
  expect 6 "$(online "$1")" "disks node $1 finds online"
}
# Shards deleted while node 1 takes a disk for offline stay until a scrub.
wait_all_online 1
for i in $(seq 12); do expect 204 "$(s3 -X DELETE "$(ep 1)/bkt/bad$i")" "DELETE bad$i"; done
echo "ok: with a broken disk on two nodes, reads and writes went on for 12 s; both got their shards back"

yes needle | head -c 3000 > "$WORK/needle"
expect 200 "$(s3 -T "$WORK/needle" "$(ep 1)/bkt/needle")" "PUT needle"
same 3 needle "$WORK/needle" || fail "node 3 reads needle wrong"
rotten=0
while read -r f; do
  at=$(rg -a -o -b -m1 needle "$f" | head -1 | cut -d: -f1)
  printf rot | dd of="$f" bs=1 seek="$at" conv=notrunc status=none && rotten=$((rotten + 1))
done < <(rg -a -l needle "$WORK/n3" -g '*.seg')
[ "$rotten" = 2 ] || fail "damaged $rotten copies of needle on node 3, want 2"
same 3 needle "$WORK/needle" && fail "node 3 served a damaged object"
for _ in $(seq 100); do same 3 needle "$WORK/needle" && break; sleep 0.1; done
same 3 needle "$WORK/needle" || fail "node 3 did not repair needle"
expect 204 "$(s3 -X DELETE "$(ep 1)/bkt/needle")" "DELETE needle"
echo "ok: a small object damaged on every disk of a node was repaired from another node"

# A follower that hangs (SIGSTOP) fails the write that tries it once a ping goes unanswered,
# rather than at the 60 s stall limit; later writes go around it until it answers again.
Z=; W=; for n in 1 2 3; do [ "$n" = "$L" ] && continue; if [ -z "$Z" ]; then Z=$n; else W=$n; fi; done
head -c 300000 /dev/urandom > "$WORK/mid"
timed_put() { curl -sS -o /dev/null -w '%{http_code} %{time_total}' -m 120 --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 -T "$WORK/mid" "$(ep "$W")/bkt/$1"; }
kill -STOP "${PIDS[$Z]}"
read -r code first <<< "$(timed_put frozen1)"; expect 200 "$code" "PUT with node $Z frozen"
read -r code second <<< "$(timed_put frozen2)"; expect 200 "$code" "second PUT with node $Z frozen"
awk -v a="$first" -v b="$second" 'BEGIN { exit !(a < 20 && b < 2) }' || fail "PUTs with node $Z frozen took ${first}s and ${second}s, want under 20 s and 2 s"
kill -CONT "${PIDS[$Z]}"
# Both must find them all: with the leader killed next, they have just enough shards to read.
wait_all_online "$Z"; wait_all_online "$W"
same "$Z" frozen2 "$WORK/mid" || fail "node $Z reads back the write it missed"
for k in frozen1 frozen2; do expect 204 "$(s3 -X DELETE "$(ep "$W")/bkt/$k")" "DELETE $k"; done
echo "ok: with node $Z frozen, PUTs took ${first}s, then ${second}s; its disks came back once it resumed"

kill -9 "${PIDS[$L]}"; wait "${PIDS[$L]}" 2>/dev/null
mapfile -t REST < <(printf '%s\n' 1 2 3 | rg -v "^$L$")
N=$(leader "${REST[@]}"); [ -n "$N" ] || fail "no new leader after node $L died"
same "${REST[0]}" big "$WORK/big" || fail "big reads back wrong with node $L down"
expect 200 "$(s3 -T "$WORK/big" "$(ep "${REST[0]}")/bkt/later")" "PUT through node ${REST[0]} with node $L down"
expect 200 "$(s3 -T "$WORK/small" "$(ep "${REST[1]}")/bkt/later-small")" "PUT through node ${REST[1]} with node $L down"
same "${REST[1]}" later "$WORK/big" || fail "later reads back wrong"
echo "ok: node $N leads after node $L died; reads and writes go on"

view() { curl -sS -m 10 --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$(ep "$1")/_admin/v1/cluster"; }
seen() { local via=$1 node=$2 field=$3; view "$via" | jq -r --arg n "$(ep "$node")" ".nodes[] | select(.node == \$n) | .status.$field"; }
A=${REST[0]}; B=${REST[1]}
[ "$(seen "$A" "$L" version)" = null ] || fail "node $A tells the version of node $L, which is down"
json() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$(ep "$A")/_admin/v1/$1"; }
[ "$(json metrics/history/all | jq -r ".missing[]")" = "$(ep "$L")" ] || fail "node $A does not say node $L is missing from the graphs"
[ "$(seen "$A" "$B" version)" = "$(view "$A" | jq -r .status.version)" ] || fail "node $A does not tell node $B's version"
for _ in $(seq 50); do [ "$(seen "$A" "$B" applied)" = "$(view "$A" | jq -r .status.applied)" ] && break; sleep 0.1; done
[ "$(view "$A" | jq -r .status.applied)" -gt 0 ] && [ "$(seen "$A" "$B" applied)" = "$(view "$A" | jq -r .status.applied)" ] || fail "nodes $A and $B differ: $(view "$A")"
echo "ok: node $A tells the other nodes' version and how far they got"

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
for _ in $(seq 100); do [ "$(shards "$L")" = 6 ] && break; sleep 0.2; done
[ "$(shards "$L")" = 6 ] || fail "node $L holds $(shards "$L") shards after healing, want 6 (3 large objects)"
echo "ok: node $L caught up, its missed shards were rebuilt and an orphaned one removed"

other=127.0.0.1:$((BASE + B));
OBJELITH_ENDPOINT=$(ep "$A") timeout 5 "$BIN" admin trace > "$WORK/trace" 2>&1 & T=$!
sleep 1; for n in "$A" "$B"; do same "$n" small "$WORK/small"; done; wait "$T"
got=$(jq -r 'select(.api == "GetObject") | .node // "here"' "$WORK/trace" | sort | paste -sd' ')
[ "$got" = "here $(ep "$B")" ] || fail "node $A traces GETs of: $got"
for _ in $(seq 50); do got=$(json metrics/history/all | jq '[.requests[-5:][] | select(. > 0)] | length'); [ "$got" -gt 0 ] && break; sleep 0.1; done
[ "$got" -gt 0 ] && [ "$(json metrics/history/all | jq -c .missing)" = "[]" ] || fail "the nodes' graphs: $(json metrics/history/all)"
[ "$(json "nodes/${other/:/%3A}/metrics/history" | jq '.requests | length')" -gt 0 ] || fail "node $A does not show node $B's graphs"
[ "$(json "nodes/${other/:/%3A}/metrics" | rg -c '^objelith_uptime_seconds ')" = 1 ] || fail "node $A does not show node $B's metrics"
[ "$(curl -sS -X POST --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$(ep "$A")/_admin/v1/nodes/${other/:/%3A}/profile/1" | jq .seconds)" = 1 ] || fail "node $A does not profile node $B"
echo "ok: node $A traces, charts and profiles node $B"

OBJELITH_ENDPOINT=$(ep "$A") "$BIN" admin logs > "$WORK/logs" 2>&1 & PIDS[4]=$!
OBJELITH_ENDPOINT=$(ep "$A") "$BIN" admin trace > "$WORK/trace" 2>&1 & PIDS[5]=$!
was=$(seen "$A" "$B" started); pid=${PIDS[$B]}
expect 404 "$(s3 -X POST "$(ep "$A")/_admin/v1/nodes/127.0.0.1%3A1/restart")" "restart of a node not in the cluster"
expect 403 "$(as alicekey:alicesecret1 -X POST "$(ep "$A")/_admin/v1/nodes/127.0.0.1%3A$((BASE + B))/restart")" "alice restarts node $B"
OBJELITH_ENDPOINT=$(ep "$A") "$BIN" admin restart "127.0.0.1:$((BASE + B))" > /dev/null || fail "restart of node $B through node $A"
for _ in $(seq 100); do now=$(seen "$A" "$B" started); [ "$now" != null ] && [ "$now" != "$was" ] && break; sleep 0.1; done
[ "$now" != null ] && [ "$now" != "$was" ] && kill -0 "$pid" || fail "node $B did not restart: started $was, then $now"
for _ in $(seq 100); do [ "$(curl -s -o /dev/null -w '%{http_code}' "$(ep "$B")/_health")" = 200 ] && break; sleep 0.1; done
same "$B" later-small "$WORK/small" || fail "node $B reads back wrong after its restart"
echo "ok: node $A restarted node $B"
for _ in $(seq 50); do same "$B" small "$WORK/small"; rg -q GetObject "$WORK/trace" && break; sleep 0.1; done
rg -q GetObject "$WORK/trace" || fail "node $A no longer traces node $B: $(cat "$WORK/trace")"
of_b() { jq -c --arg n "$(ep "$B")" 'select(.node == $n)' "$WORK/logs"; }
for _ in $(seq 50); do [ "$(of_b | rg -c 'serving 6 disks')" -ge 2 ] && break; sleep 0.1; done
of_b | rg -A99 'cannot follow this node' | rg -q 'serving 6 disks' || fail "node $A no longer follows node $B's log: $(of_b)"
kill "${PIDS[4]}" "${PIDS[5]}"; wait "${PIDS[4]}" "${PIDS[5]}" 2>/dev/null
echo "ok: node $A traces node $B and follows its log again after the restart"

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

# CopyObject across nodes: whole when it can copy every shard file, rebuilt when the source has
# lost so many that a plain copy would not make a write quorum (3 of 6 here; it needs 4).
blob_ids() { finished "$WORK"/n*/d*/blobs | awk -F/ '{print $NF}' | sort -u; }
new_shards() { finished "$WORK"/n*/d*/blobs | awk -F/ 'NR==FNR{seen[$0]=1;next} !seen[$NF]' "$1" -; }
blob_ids > "$WORK/before-src"
expect 200 "$(s3 -T "$WORK/big" "$(ep 1)/bkt/src")" "PUT src"
new_shards "$WORK/before-src" > "$WORK/src-shards"
expect 200 "$(s3 -X PUT -H "x-amz-copy-source: /bkt/src" "$(ep 2)/bkt/copy1")" "copy src through node 2"
# Node 3 looks for a node that was away every 10 seconds, and leaves it out of copies until then.
all_online() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$(ep 3)/_admin/v1/cluster" | python3 -I -c 'import json, sys; sys.exit(not all(d["online"] for d in json.load(sys.stdin)["disks"]))'; }
for _ in $(seq 150); do all_online && break; sleep 0.2; done
all_online || fail "node 3 does not find every disk"
rg "/n2/" "$WORK/src-shards" | xargs rm -f
rg -m1 "/n3/" "$WORK/src-shards" | xargs rm -f
blob_ids > "$WORK/before-copy2"
expect 200 "$(s3 -X PUT -H "x-amz-copy-source: /bkt/src" "$(ep 3)/bkt/copy2")" "copy src with 3 shards lost, through node 3"
copy2_shards=$(new_shards "$WORK/before-copy2" | wc -l)
[ "$copy2_shards" = 6 ] || fail "copy2 has $copy2_shards shard files, want all 6"
for n in 1 2 3; do
  same "$n" copy1 "$WORK/big" && same "$n" copy2 "$WORK/big" || fail "a copy reads back wrong on node $n"
done
echo "ok: copies read back on every node, also one made from a source missing half its shards"

# A node whose Raft state is gone (its first disk replaced) must not start over from term 0: it
# could vote twice in a term. It refuses to start, and starts once the state is back.
kill -9 "${PIDS[1]}"; wait "${PIDS[1]}" 2>/dev/null
mv "$WORK/n1/d1/raft" "$WORK/raft1"
# shellcheck disable=SC2086 # the list is split into endpoints on purpose
OBJELITH_LISTEN=127.0.0.1:$((BASE + 1)) timeout 20 "$BIN" $LIST > "$WORK/lost.log" 2>&1 && fail "node 1 started without its Raft state"
rg -q "the Raft state is missing" "$WORK/lost.log" || fail "node 1 failed without saying why: $(tail -3 "$WORK/lost.log")"
rm -rf "$WORK/n1/d1/raft"; mv "$WORK/raft1" "$WORK/n1/d1/raft"
start 1
for _ in $(seq 100); do same 1 copy2 "$WORK/big" && break; sleep 0.1; done
same 1 copy2 "$WORK/big" || fail "node 1 reads wrong after its Raft state came back"
echo "ok: a node without its Raft state refuses to start, and starts once it is back"

# A second process on node 1's disks finds their metadata locked. The other nodes' disks still
# make the pool's quorum, but this node has no metadata of its own: it exits and says why.
# shellcheck disable=SC2086 # the list is split into endpoints on purpose
OBJELITH_LISTEN=127.0.0.1:$((BASE + 1)) timeout 20 "$BIN" $LIST > "$WORK/twice.log" 2>&1
code=$?
[ "$code" = 1 ] && rg -q "no local disk could open its metadata: .*n1/d1: .*lock" "$WORK/twice.log" || fail "node 1 started twice: exit $code, $(tail -3 "$WORK/twice.log")"
same 1 copy2 "$WORK/big" || fail "node 1 reads wrong after a second process tried its disks"
echo "ok: a second process on node 1's disks exits saying they are locked; node 1 serves on"

# The leader loses its Raft log as it runs: it stops taking writes, says it is not ready and no
# longer claims to lead, and another node leads. With the log back, it starts again.
L=$(leader 1 2 3); Q=$WORK/n$L/d1/raft
mv "$Q" "$WORK/raft-away"; touch "$Q"
for i in $(seq 60); do rg -q "the metadata log failed" "$WORK/n$L.log" && break; s3 -T "$WORK/inline" "$(ep "$L")/bkt/lost-log/$i" > /dev/null; done # inline, so the log grows
for _ in $(seq 50); do rg -q "the metadata log failed" "$WORK/n$L.log" && break; sleep 0.1; done
rg -q "the metadata log failed" "$WORK/n$L.log" || fail "node $L goes on without its Raft log"
rg -q "no leader" <<< "$(curl -s "$(ep "$L")/_health")" || fail "node $L, without its Raft log, answers health with: $(curl -s "$(ep "$L")/_health")"
REST=(); for n in 1 2 3; do [ "$n" = "$L" ] || REST+=("$n"); done
N=$(leader "${REST[@]}"); [ -n "$N" ] || fail "no node took over from node $L"
[ "$(leader "$L" "$N")" = "$N" ] || fail "node $L still claims to lead"
expect 200 "$(s3 -T "$WORK/mid" "$(ep "$N")/bkt/after-lost-log")" "PUT through node $N"
kill -9 "${PIDS[$L]}"; wait "${PIDS[$L]}" 2>/dev/null; rm "$Q"; mv "$WORK/raft-away" "$Q"; start "$L"
for _ in $(seq 100); do same "$L" after-lost-log "$WORK/mid" && break; sleep 0.1; done
same "$L" after-lost-log "$WORK/mid" || fail "node $L did not catch up with its Raft log back"
echo "ok: node $L lost its Raft log, said so and stopped leading; node $N took over"

# A follower whose disks were all replaced starts over from empty ones, under the same leader.
L=$(leader 1 2 3); F=$((L % 3 + 1))
expect 204 "$(s3 -X DELETE "$(ep "$L")/bkt/src")" "DELETE src" # it has no shards to spare: see above
sleep 4.2 # admin pools shares one scan for 4 s
want=$(($(OBJELITH_ENDPOINT=$(ep "$L") "$BIN" admin pools | jq '.[0].blobs') * 2)) # one per disk for each blob
kill -9 "${PIDS[$F]}"; wait "${PIDS[$F]}" 2>/dev/null; rm -rf "${WORK:?}/n$F"
start "$F"
for _ in $(seq 100); do same "$F" after-lost-log "$WORK/mid" && break; sleep 0.1; done
same "$F" after-lost-log "$WORK/mid" && same "$F" big "$WORK/big" || fail "node $F did not catch up from empty disks"
for _ in $(seq 300); do [ "$(shards "$F")" = "$want" ] && break; sleep 0.1; done
[ "$(shards "$F")" = "$want" ] || fail "node $F holds $(shards "$F") shards after starting over, want $want"
echo "ok: node $F started over from empty disks, caught up and got its $want shards back"

L=$(leader 1 2 3); F=$((L % 3 + 1)); Q=$WORK/n$F/d1/raft
block_raft_state_writes() { mkfifo "$1/hard.tmp"; }
block_raft_state_writes "$Q"
stalled() { rg -q "Raft" <<< "$(curl -s -m 2 "$(ep "$F")/_health")"; }
kill -STOP "${PIDS[$L]}"
for _ in $(seq 60); do stalled && break; sleep 0.1; done
kill -CONT "${PIDS[$L]}"
stalled || fail "node $F, held up by its disk, answers health with: $(curl -s -m 2 "$(ep "$F")/_health")"
for _ in $(seq 100); do [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$(ep "$L")/_health")" = 200 ] && break; sleep 0.1; done
expect 200 "$(s3 -T "$WORK/small" "$(ep "$L")/bkt/while-stalled")" "PUT with node $F held up"
kill -9 "${PIDS[$F]}"; wait "${PIDS[$F]}" 2>/dev/null; rm "$Q/hard.tmp"; start "$F"
for _ in $(seq 100); do same "$F" while-stalled "$WORK/small" && break; sleep 0.1; done
same "$F" while-stalled "$WORK/small" || fail "node $F did not catch up after its disk held it up"
echo "ok: node $F, held up by its disk, said it was not ready; the others went on, and it caught up"

for i in $(seq 10); do expect 200 "$(s3 -T "$WORK/small" "$(ep "$F")/bkt/last/$i")" "PUT last/$i"; done
sleep 3; before=$(wc -l < "$WORK/n$F.log")
kill -9 "${PIDS[$F]}"; wait "${PIDS[$F]}" 2>/dev/null; start "$F"
tail -n +$((before + 1)) "$WORK/n$F.log" | rg "replayed" && fail "node $F replayed its log after 3 idle seconds"
echo "ok: an idle node leaves nothing to replay"

rg "header from client timeout" "$WORK"/n*.log && fail "idle connections are logged as warnings"
echo "ok: idle connections close quietly"

# A leader that is stopped hands over first: another leads by the time it exits, with no wait for
# an election.
for _ in $(seq 100); do [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$(ep "$F")/_health")" = 200 ] && break; sleep 0.1; done
L=$(leader 1 2 3); mapfile -t REST < <(printf '%s\n' 1 2 3 | rg -v "^$L$")
kill "${PIDS[$L]}"; wait "${PIDS[$L]}" 2>/dev/null
for n in "${REST[@]}"; do curl -s -m 1 "$(ep "$n")/_metrics"; done | rg -q '^objelith_leader 1' || fail "no node leads as node $L exits"
expect 200 "$(s3 -T "$WORK/small" "$(ep "${REST[0]}")/bkt/handed-over")" "PUT right after leader $L stopped"
start "$L"
for _ in $(seq 100); do same "$L" handed-over "$WORK/small" && break; sleep 0.1; done
same "$L" handed-over "$WORK/small" || fail "node $L did not catch up after it handed over"
echo "ok: node $L handed leadership over before it stopped"

# With two of three nodes down, node 1 is alive but serves neither reads nor writes, and says so;
# its diagnostics still answer, and show the dead nodes' disks offline.
# Node 1 may lead: it steps down once the others stop answering.
for n in 2 3; do kill -9 "${PIDS[$n]}"; wait "${PIDS[$n]}" 2>/dev/null; done
sleep 3
expect 200 "$(curl -s -o /dev/null -w '%{http_code}' "$(ep 1)/_health/live")" "liveness with two nodes down"
expect 503 "$(curl -s -o /dev/null -w '%{http_code}' "$(ep 1)/_health")" "write readiness with two nodes down"
expect 503 "$(curl -s -o /dev/null -w '%{http_code}' "$(ep 1)/_health/read")" "read readiness with two nodes down"
rg -q "no leader" <<< "$(curl -s "$(ep 1)/_health/read")" || fail "read readiness does not say why"
C=$(curl -sS -m 10 --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$(ep 1)/_admin/v1/cluster") || fail "the cluster view did not answer without a leader"
python3 -I -c 'import json, sys; c = json.loads(sys.argv[1]); assert not c["leads"] and c["leader"] is None, c; assert sum(not d["online"] for d in c["disks"]) == 4, c["disks"]' "$C" || fail "cluster view: $C"
echo "ok: with two nodes down, node 1 is live but not ready, and its cluster view answers"
