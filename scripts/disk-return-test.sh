#!/usr/bin/env bash
# A disk of a 4-disk set (2 data + 2 parity shards) fails at runtime and comes back without a
# restart: moving its directory away fails it, a disk of another set in its place is not taken
# for it, and once it is back new writes land on it and the healer rebuilds the shards it missed.
# Its metadata is copied from another disk while writes go on. Then two disks fail: writes get 503
# until the disks are back. Last, two disks are wiped, and the server formats them, copies the
# metadata onto them and rebuilds their shards. A disk missing at startup joins once it is there.
#   scripts/disk-return-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9490}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=diskkey OBJELITH_SECRET_KEY=disksecret OBJELITH_LISTEN=127.0.0.1:$PORT
DISKS=("$WORK"/d{0..3}); D0=${DISKS[0]}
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
wait_for() { # pattern [seconds]
  for _ in $(seq $((${2:-10} * 10))); do grep -q "$1" "$WORK/server.log" && return; sleep 0.1; done
  fail "no '$1' in the log"
}

start
s3 -X PUT "$EP/bkt" > /dev/null
for i in $(seq 10); do put "small/$i" $((1000 + RANDOM)); put "large/$i" $((300000 + RANDOM * 10)); done
check "healthy"

# Moving the directory away works for any user, root included; open files keep pointing at it,
# so the failure comes from the next shard file a write creates. A disk of another set takes its
# place at once, since a probe would format a missing or empty directory.
mkdir "$WORK/other"
jq -c '.set = "another"' "$D0/format.json" > "$WORK/other/format.json"
cp "$WORK/other/format.json" "$WORK/other.json"
mv "$D0" "$D0.away" && mv "$WORK/other" "$D0"
put "down/first" 400000
wait_for "disk $D0 is offline until it passes a probe"
for i in $(seq 200); do put "down/many/$i" 2000; done
for i in $(seq 5); do put "down/small/$i" $((1000 + RANDOM)); put "down/large/$i" $((300000 + RANDOM * 10)); done
check "disk 0 offline"
sleep 7 # longer than the 5 s probe period
grep -q "is back online" "$WORK/server.log" && fail "another set's disk was taken for disk 0"
cmp -s "$WORK/other.json" "$D0/format.json" && [ ! -e "$D0/blobs" ] || fail "another set's disk was changed"
echo "ok: another set's disk in disk 0's place stays offline, untouched"
mv "$D0" "$WORK/other" && mv "$D0.away" "$D0"

wait_for "disk $D0 is back online for shards" 15
put "during/small" 1000 # the metadata is being copied, or was just now
wait_for "disk $D0 has current metadata again"
wait_for "checked .* blobs, rebuilt [1-9][0-9]* shards, 0 blobs beyond repair" 30
[ "$(shards "$D0")" = "$(shards "${DISKS[1]}")" ] || fail "disk 0 has $(shards "$D0") shards, disk 1 $(shards "${DISKS[1]}")"
echo "ok: the healer rebuilt the shards disk 0 missed ($(shards "$D0") shards)"
before=$(shards "$D0")
put "back/large" 500000
[ "$(shards "$D0")" = $((before + 1)) ] || fail "a new write left no shard on disk 0"
echo "ok: new writes land shards on disk 0"
check "disk 0 back"
[ "$(grep -c "is offline" "$WORK/server.log")" = 1 ] || fail "disk 0 went offline more than once"
[ "$(grep -c "is back online" "$WORK/server.log")" = 1 ] || fail "disk 0 came back more than once"
echo "ok: one line when the disk went down, one when it came back"

# Reads use the metadata of the first disk with a current copy, disk 0 again. After a restart too:
# no disk is behind.
check "reads use disk 0's copied metadata"
stop; start
grep -q "missed writes" "$WORK/server.log" && fail "a disk was behind at the restart"
check "after a restart"

# Two disks away: two of the four copies of the metadata are left, and writes need three.
D2=${DISKS[2]}; D3=${DISKS[3]}
since() { tail -n +$((lines + 1)) "$WORK/server.log"; }
recovered() { # seconds
  for _ in $(seq $(($1 * 10))); do
    [ "$(since | grep -cE "disk ($D2|$D3) has current metadata again")" = 2 ] && return; sleep 0.1
  done
  fail "disks 2 and 3 did not get the metadata"
}
refused() { # size
  head -c "$1" /dev/urandom > "$WORK/body"
  code=$(curl -s -o "$WORK/answer" -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" -T "$WORK/body" "$EP/bkt/refused")
  [ "$code" = 503 ] && grep -q "<Code>ServiceUnavailable</Code>" "$WORK/answer" || fail "a $1-byte PUT answered $code: $(cat "$WORK/answer")"
}
lines=$(wc -l < "$WORK/server.log")
for d in "$D2" "$D3"; do mv "$d" "$d.away"; mkdir "$d"; cp "$WORK/other.json" "$d/format.json"; done
for size in 400000 1000 400000 1000; do refused $size; done
grep -q "only 2 of 4 disks hold current metadata; writes need 3" <<< "$(curl -s "$EP/_health")" || fail "health: $(curl -s "$EP/_health")"
[ "$(curl -s "$EP/_health/read")" = ok ] || fail "read health: $(curl -s "$EP/_health/read")"
check "with two disks away, writes answer 503 and health says why; reads go on"
for d in "$D2" "$D3"; do rm -r "$d"; mv "$d.away" "$d"; done
recovered 20
[ "$(curl -s "$EP/_health")" = ok ] || fail "health with the disks back: $(curl -s "$EP/_health")"
put "resumed/small" 1000; put "resumed/large" 400000
check "with the disks back, writes go on without a restart"

# Two disks replaced by empty ones while the server runs. No request touches them: the check
# every 30 s finds one directory empty, as a new drive is, and the other gone.
lines=$(wc -l < "$WORK/server.log")
rm -rf "${D2:?}"/* "$D3"
recovered 50
for d in "$D2" "$D3"; do grep -q "disk $d was empty, as after a replacement; formatted it" <<< "$(since)" || fail "$d was not formatted"; done
put "replaced/small" 1000; put "replaced/large" 400000
for _ in $(seq 300); do [ "$(shards "$D2")$(shards "$D3")" = "$(shards "$D0")$(shards "$D0")" ] && break; sleep 0.1; done
[ "$(shards "$D2")$(shards "$D3")" = "$(shards "$D0")$(shards "$D0")" ] || fail "the new disks hold $(shards "$D2") and $(shards "$D3") shards, disk 0 $(shards "$D0")"
check "two disks replaced while the server ran, their metadata copied and shards rebuilt"

# The two new disks alone hold everything, small objects included.
stop
for d in "$D0" "${DISKS[1]}"; do rm -rf "${d:?}"/{blobs,segments,meta.redb}; done
start
check "after a restart, with only the replaced disks' metadata and shards left"

# Disk 0 is not there at startup, as when its drive got mounted too late.
stop
mv "$D0" "$D0.away"; touch "$D0"
lines=$(wc -l < "$WORK/server.log")
start
put "late/small" 1000; put "late/large" 400000
rm "$D0"; mv "$D0.away" "$D0"
for _ in $(seq 200); do grep -q "disk $D0 has current metadata again" <<< "$(since)" && break; sleep 0.1; done
grep -q "disk $D0 has current metadata again" <<< "$(since)" || fail "disk 0, missing at startup, did not join"
for _ in $(seq 300); do [ "$(shards "$D0")" = "$(shards "$D2")" ] && break; sleep 0.1; done
[ "$(shards "$D0")" = "$(shards "$D2")" ] || fail "disk 0 holds $(shards "$D0") shards, disk 2 $(shards "$D2")"
check "a disk missing at startup joined without a restart"
