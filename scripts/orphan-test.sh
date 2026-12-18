#!/usr/bin/env bash
# Orphaned shards on a 4-disk set: objects deleted while a disk is offline leave their shards on
# it. When the disk returns, the startup heal removes them, along with a planted old orphan, but
# keeps a fresh one, which may belong to a write under way. A scrub removes orphans too, and old
# temporary files of writes, but not fresh ones. Files are backdated with touch, as the healer
# only removes those an hour old.
#   scripts/orphan-test.sh
set -uo pipefail
# Shards go as soon as nothing refers to them, so the counts below hold at once.
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9480}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=orphankey OBJELITH_SECRET_KEY=orphansecret OBJELITH_LISTEN=127.0.0.1:$PORT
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
  while read -r key sum; do
    [ "$(s3 "$EP/bkt/$key" | md5sum | cut -c1-32)" = "$sum" ] || fail "$1: $key reads wrong"
  done < "$WORK/objects"
  echo "ok: $1: $(wc -l < "$WORK/objects") objects read back"
}
shards() { fd -t f . "$1/blobs" | wc -l; }
wait_for() { # pattern
  for _ in $(seq 100); do grep -q "$1" "$WORK/server.log" && return; sleep 0.1; done
  fail "no '$1' in the log"
}
# A shard file name no blob has: in the directory of its low byte.
fake() { # disk id
  echo "$1/blobs/${2: -2}/$2"
}

start
s3 -X PUT "$EP/bkt" > /dev/null
for i in $(seq 10); do put "large/$i" $((200000 + RANDOM * 10)); done
check "written"

stop
mv "${DISKS[3]}" "$WORK/away" && touch "${DISKS[3]}" # offline
start
for i in $(seq 5); do s3 -X DELETE "$EP/bkt/large/$i" || fail "DELETE large/$i"; done
sed -i '/^large\/[1-5] /d' "$WORK/objects"
check "5 deleted with disk 3 offline"
[ "$(shards "$WORK/away")" = 10 ] || fail "the offline disk holds $(shards "$WORK/away") shards, want 10"

sleep 1.5 # until a checkpoint: replayed deletes would remove the shards before the sweep does
stop
rm "${DISKS[3]}" && mv "$WORK/away" "${DISKS[3]}"
for d in "${DISKS[@]}"; do fd -t f . "$d/blobs" -x touch -d '2 hours ago'; done
OLD=$(fake "${DISKS[0]}" 0000000000000000000000000000aa01)
FRESH=$(fake "${DISKS[1]}" 0000000000000000000000000000bb02)
touch -d '2 hours ago' "$OLD"; touch "$FRESH"
OBJELITH_SCRUB_HOURS=0.0005 start # every 1.8 s
wait_for "copying metadata"
wait_for "removed 6 orphaned shards"
[ -e "$OLD" ] && fail "the old orphan is still there"
[ -e "$FRESH" ] || fail "the fresh orphan was removed"
for d in 0 1 2 3; do [ "$(shards "${DISKS[$d]}")" = $((5 + (d == 1))) ] || fail "disk $d holds $(shards "${DISKS[$d]}") shards"; done
echo "ok: the startup heal removed the deleted objects' shards on disk 3 and the old orphan, and kept the fresh one"
check "after the sweep"

LATE=$(fake "${DISKS[2]}" 0000000000000000000000000000cc03)
touch -d '2 hours ago' "$LATE"
wait_for "removed 1 orphaned shards"
[ -e "$LATE" ] && fail "a scrub left the old orphan"
echo "ok: a scrub removed an old orphan"
check "after scrubbing"

# Temporary files of writes that died: an old one goes, a fresh one may be a write under way.
STALE="$(fake "${DISKS[0]}" 0000000000000000000000000000dd04).put-00000000000000dd"
LIVE="$(fake "${DISKS[1]}" 0000000000000000000000000000ee05).put-00000000000000ee"
touch "$LIVE"; touch -d '2 hours ago' "$STALE"
for _ in $(seq 100); do [ -e "$STALE" ] || break; sleep 0.1; done
[ -e "$STALE" ] && fail "a scrub left an old temporary file"
wait_for "removed 1 temporary shard files"
[ -e "$LIVE" ] || fail "a scrub removed a fresh temporary file"
echo "ok: a scrub removed an old temporary file and kept a fresh one"
