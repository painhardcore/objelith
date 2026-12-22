#!/usr/bin/env bash
# Full disks, as small tmpfs mounts, so it needs root. A single disk refuses new objects with 507
# once only its reserve is left, goes on serving and deleting, and takes objects again after deletes. Of
# four disks, one full disk is written around, stays online, and gets its shards once it has room
# for them.
#   sudo -E scripts/disk-full-test.sh
set -uo pipefail
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9410}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
cleanup() { kill -9 $SERVER 2>/dev/null; wait $SERVER 2>/dev/null; umount "$WORK"/m* 2>/dev/null; rm -rf "$WORK"; }
trap cleanup EXIT
export OBJELITH_ACCESS_KEY=fullkey OBJELITH_SECRET_KEY=fullsecret OBJELITH_LISTEN=127.0.0.1:$PORT
s3() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
code() { s3 -o /dev/null -w '%{http_code}' "$@"; }
fail() { echo "FAIL: $*"; tail -20 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "$@" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
wait_for() {
  for _ in $(seq 200); do grep -q "$1" "$WORK/server.log" && return; sleep 0.1; done
  fail "no '$1' in the log"
}
mount_tmpfs() { mkdir "$1" && mount -t tmpfs -o "size=$2" tmpfs "$1" || { echo "needs root to mount tmpfs"; exit 1; }; }
head -c 20000000 /dev/urandom > "$WORK/body"
head -c 1000 /dev/urandom > "$WORK/small"
SUM=$(md5sum < "$WORK/body")

mount_tmpfs "$WORK/m0" 300m
start "$WORK/m0/d"
[ "$(code -X PUT "$EP/bkt")" = 200 ] || fail "create bucket"
stored=0
for i in $(seq 20); do
  c=$(code -T "$WORK/body" "$EP/bkt/$i")
  [ "$c" = 200 ] || break
  stored=$i
done
[ "$c" = 507 ] || fail "a full disk answered $c"
dd if=/dev/zero of="$WORK/m0/filler" bs=1M count=$(($(df --output=avail -m "$WORK/m0" | tail -1) - 12)) status=none
sleep 1.5
[ "$(code -T "$WORK/small" "$EP/bkt/small")" = 507 ] || fail "a full disk took a small object"
[ "$(s3 "$EP/bkt/1" | md5sum)" = "$SUM" ] || fail "a full disk does not serve its objects"
for i in 1 2 3; do [ "$(code -X DELETE "$EP/bkt/$i")" = 204 ] || fail "delete $i on a full disk"; done
sleep 1.5
[ "$(code -T "$WORK/body" "$EP/bkt/again")" = 200 ] || fail "no objects taken after deletes"
[ "$(code -T "$WORK/small" "$EP/bkt/small")" = 200 ] || fail "no small objects taken after deletes"
echo "ok: a full single disk refused object $((stored + 1)) with 507, served, deleted and took objects again"
kill -9 $SERVER; wait $SERVER 2>/dev/null

for i in 1 2 3 4; do mount_tmpfs "$WORK/m$i" 200m; done
start "$WORK"/m{1..4}/d
[ "$(code -X PUT "$EP/bkt")" = 200 ] || fail "create bucket"
dd if=/dev/zero of="$WORK/m2/filler" bs=1M count=190 status=none
for i in $(seq 5); do [ "$(code -T "$WORK/body" "$EP/bkt/$i")" = 200 ] || fail "PUT $i with one of four disks full"; done
grep -q "m2/d is" "$WORK/server.log" && fail "the full disk went offline"
[ "$(find "$WORK/m2/d/blobs" -type f | wc -l)" = 0 ] || fail "the full disk took shards"
rm "$WORK/m2/filler"
wait_for "checked 5 blobs, rebuilt 5 shards, 0 blobs beyond repair"
for i in $(seq 5); do [ "$(s3 "$EP/bkt/$i" | md5sum)" = "$SUM" ] || fail "object $i"; done
echo "ok: one full disk of four was written around and got its 5 shards once it had room"

dd if=/dev/zero of="$WORK/m3/filler" bs=1M count=$(($(df --output=avail -m "$WORK/m3" | tail -1) - 15)) status=none
[ "$(code -T "$WORK/body" "$EP/bkt/6")" = 200 ] || fail "PUT with less room on a disk than a shard takes"
wait_for "checked 6 blobs, rebuilt 0 shards"
sleep 12
[ "$(grep -c "checked 6 blobs" "$WORK/server.log")" = 1 ] || fail "the healer goes on trying a shard that does not fit"
rm "$WORK/m3/filler"
wait_for "checked 6 blobs, rebuilt 1 shards, 0 blobs beyond repair"
echo "ok: a shard that did not fit was left out, and rebuilt once it did"
