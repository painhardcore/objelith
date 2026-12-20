#!/usr/bin/env bash
# Disk failures on a 4-disk set (2 data + 2 parity shards): wipes a disk and corrupts shards on
# another, takes disks offline, and checks after each step that every object reads back intact
# and that healing rebuilds the shards. Inspect names a damaged object's corrupt and missing shards.
# An object that cannot be read answers with an error, not with 200 and no body.
#   scripts/disk-test.sh
set -uo pipefail
# Shards go as soon as nothing refers to them, so the counts below hold at once.
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9400}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=diskkey OBJELITH_SECRET_KEY=disksecret OBJELITH_LISTEN=127.0.0.1:$PORT
DISKS=("$WORK"/d{0..3})
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -20 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "${DISKS[@]}" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
stop() { kill -9 $SERVER; wait $SERVER 2>/dev/null; }
put() { # key size
  head -c "$2" /dev/urandom > "$WORK/body"
  s3 -o /dev/null -T "$WORK/body" "$EP/bkt/$1" || fail "PUT $1"
  echo "$1 $(md5sum < "$WORK/body" | cut -c1-32)" >> "$WORK/objects"
}
check() { # what
  local n=0
  while read -r key sum; do
    n=$((n + 1))
    [ "$(s3 "$EP/bkt/$key" | md5sum | cut -c1-32)" = "$sum" ] || fail "$1: $key reads wrong"
  done < "$WORK/objects"
  echo "ok: $1 ($n objects intact)"
}
shards() { fd -t f . "$1/blobs" | wc -l; }
wait_for() { # pattern
  for _ in $(seq 100); do grep -q "$1" "$WORK/server.log" && return; sleep 0.1; done
  fail "no '$1' in the log"
}

start
s3 -X PUT "$EP/bkt" > /dev/null
for i in $(seq 20); do put "small/$i" $((1000 + RANDOM)); put "large/$i" $((300000 + RANDOM * 100)); done
put huge 9000000
check "healthy"

stop
rm -rf "${DISKS[1]}"
# Corrupt the middle of some shards on disk 0. Reads see those that are data shards; a scrub, run
# early here, finds the parity ones.
for f in $(fd -t f . "${DISKS[0]}/blobs" | head -10); do printf 'XXXX' | dd of="$f" bs=1 seek=100 conv=notrunc status=none; done
OBJELITH_SCRUB_HOURS=0.002 start
wait_for "copying metadata"
check "disk 1 wiped, 10 shards on disk 0 corrupt"
wait_for "checked .* blobs, rebuilt"
[ "$(shards "${DISKS[1]}")" = "$(shards "${DISKS[2]}")" ] || fail "disk 1 has $(shards "${DISKS[1]}") shards, disk 2 $(shards "${DISKS[2]}")"
echo "ok: healing rebuilt disk 1 ($(shards "${DISKS[1]}") shards)"
wait_for "rebuilt [0-9]* shards of blob"
echo "ok: reads found corrupt shards and healed them ($(grep -c "shards of blob" "$WORK/server.log") blobs)"
wait_for "scrubbed"
stop; start
check "after healing"
grep -q "shards of blob" <(tail -n +"$(grep -n "serving" "$WORK/server.log" | tail -1 | cut -d: -f1)" "$WORK/server.log") && fail "reads still find damage after healing"
echo "ok: no damage left on disk 0"

stop
rm -rf "${DISKS[3]}" && touch "${DISKS[3]}" # unusable
start
check "disk 3 offline"
put "while-degraded" 500000
check "written with disk 3 offline"

stop
rm -rf "${DISKS[2]}" && touch "${DISKS[2]}"
"$BIN" "${DISKS[@]}" >> "$WORK/server.log" 2>&1 && fail "started with 2 of 4 disks"
grep -q "only 2 of 4 disks are online" "$WORK/server.log" || fail "no quorum error"
echo "ok: refuses to start without a write quorum"

rm -f "${DISKS[2]}" "${DISKS[3]}"
: > "$WORK/server.log" # it has a "checked" line already, from healing disk 1
start
wait_for "checked .* blobs, rebuilt"
check "disks 2 and 3 replaced"
for d in 2 3; do [ "$(shards "${DISKS[$d]}")" = "$(shards "${DISKS[0]}")" ] || fail "disk $d not healed"; done
echo "ok: replaced disks healed"

# Parity shards are only read when data shards fail: a scrub finds their damage.
stop
for f in $(fd -t f . "${DISKS[3]}/blobs" | head -5); do printf 'XXXX' | dd of="$f" bs=1 seek=100 conv=notrunc status=none; done
OBJELITH_SCRUB_HOURS=0.0005 start # every 1.8 s
wait_for "scrubbed .* blobs, rebuilt 5 shards, 0 blobs beyond repair"
wait_for "scrubbed .* blobs, rebuilt 0 shards"
echo "ok: a scrub rebuilt 5 corrupt parity shards; the next found none"
check "after scrubbing"

# Inspect reports each shard of an object's blob: where it is and whether it is intact.
stop
start
put inspected 3000000
inspect() { OBJELITH_ENDPOINT=$EP "$BIN" admin inspect bkt inspected; }
REPORT=$(inspect) || fail "inspect"
[ "$(echo "$REPORT" | jq -r '[.blobs[].shards[].state] | unique | join(",")')" = ok ] || fail "inspect of an intact object: $REPORT"
ID=$(echo "$REPORT" | jq -r '.blobs[0].id')
F0=$(fd -t f "^$ID\$" "${DISKS[0]}/blobs"); F1=$(fd -t f "^$ID\$" "${DISKS[1]}/blobs")
printf 'XXXX' | dd of="$F0" bs=1 seek=100 conv=notrunc status=none
rm "$F1"
REPORT=$(inspect) || fail "inspect"
state() { echo "$REPORT" | jq -r --arg d "$1" '.blobs[0].shards[] | select(.disk == $d) | .state'; }
[ "$(state "${DISKS[0]}")" = corrupt ] || fail "disk 0's shard: $(state "${DISKS[0]}")"
[ "$(state "${DISKS[1]}")" = missing ] || fail "disk 1's shard: $(state "${DISKS[1]}")"
[ "$(state "${DISKS[2]}")$(state "${DISKS[3]}")" = okok ] || fail "the other shards: $REPORT"
[ "$(echo "$REPORT" | jq -r '.stored_in')" = blobs ] || fail "stored_in: $REPORT"
echo "ok: inspect finds a corrupt and a missing shard and the intact ones"

# With three of the four shards gone the first block cannot be read: the answer is an error, not a
# 200 that breaks off. With three of four disks gone it is a 503.
get() { code=$(curl -s -o "$WORK/answer" -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$EP/bkt/$1"); }
put unreadable 3000000
ID=$(OBJELITH_ENDPOINT=$EP "$BIN" admin inspect bkt unreadable | jq -r '.blobs[0].id')
fd -t f "^$ID\$" "${DISKS[@]:0:3}" -X rm
get unreadable
[ "$code" = 500 ] && grep -q "<Code>InternalError</Code>" "$WORK/answer" || fail "GET with one of four shards answered $code"
[ "$(grep -c "$ID: block 0 has only 1 of the 2" "$WORK/server.log")" = 1 ] || fail "the failed read was not logged once"
rm -rf "${DISKS[@]:0:3}"; for d in "${DISKS[@]:0:3}"; do touch "$d"; done # unusable, so no probe formats them
s3 -o /dev/null -T "$WORK/body" "$EP/bkt/refused" 2>/dev/null && fail "a PUT with one of four disks was accepted" # takes the disks offline
get while-degraded
[ "$code" = 503 ] && grep -q "only 1 of 4 disks are online; reads need 2" "$WORK/answer" || fail "GET with one of four disks answered $code: $(cat "$WORK/answer")"
echo "ok: an object that cannot be read answers 500, or 503 when disks are missing"
