#!/usr/bin/env bash
# Pools: a server on one pool of 4 disks gets a second pool on restart. Old objects stay
# readable, new ones spread over both pools. Decommissioning the first pool moves every blob out,
# plain, encrypted and multipart parts alike. The server then restarts without the first pool,
# and every object still reads back.
#   scripts/pools-test.sh
set -uo pipefail
# Shards go as soon as nothing refers to them, so the counts below hold at once.
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9450}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
OBJELITH_KMS_SECRET=$(head -c 32 /dev/urandom | base64)
export OBJELITH_ACCESS_KEY=poolkey OBJELITH_SECRET_KEY=poolsecret OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ENDPOINT=$EP OBJELITH_KMS_SECRET
A="$WORK/a{1...4}"; B="$WORK/b{1...4}"
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -20 "$WORK/server.log"; exit 1; }
start() { # pools...
  "$BIN" "$@" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start with $*"
}
stop() { kill -9 $SERVER; wait $SERVER 2>/dev/null; }
put() { # key size [curl args...]
  local key=$1 size=$2; shift 2
  head -c "$size" /dev/urandom > "$WORK/body"
  s3 -o /dev/null -T "$WORK/body" "$@" "$EP/bkt/$key" || fail "PUT $key"
  echo "$key $(md5sum < "$WORK/body" | cut -c1-32)" >> "$WORK/objects"
}
check() { # what
  while read -r key sum; do
    [ "$(s3 "$EP/bkt/$key" | md5sum | cut -c1-32)" = "$sum" ] || fail "$1: $key reads wrong"
  done < "$WORK/objects"
  echo "ok: $1: $(wc -l < "$WORK/objects") objects read back"
}
shards() { # pool letter
  fd -t f . "$WORK/$1"?/blobs 2>/dev/null | wc -l
}
pools() { "$BIN" admin pools || fail "admin pools"; }

start "$A"
s3 -o /dev/null -X PUT "$EP/bkt" || fail "create bucket"
put big 3000000
put small 1000
put sealed 2500000 -H "x-amz-server-side-encryption: AES256"
# An upload with one part in, completed only after the pool is gone.
id=$(s3 -X POST "$EP/bkt/multi?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
head -c 5300000 /dev/urandom > "$WORK/part1"
etag=$(s3 -D - -o /dev/null -T "$WORK/part1" "$EP/bkt/multi?partNumber=1&uploadId=$id" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
[ -n "$etag" ] || fail "upload part"
stop

start "$A" "$B"
[ "$(pools | jq length)" = 2 ] || fail "want 2 pools"
check "after adding a pool"
for i in $(seq 20); do put "new$i" 1500000; done
[ "$(shards b)" -gt 0 ] && [ "$(shards a)" -gt 12 ] || fail "new blobs went to one pool only: a $(shards a), b $(shards b) shards"
echo "ok: new objects spread over both pools: a $(shards a), b $(shards b) shards"

TAG=$(pools | jq -r '.[0].pool')
"$BIN" admin decommission "$TAG" > /dev/null || fail "decommission"
for _ in $(seq 100); do [ "$(pools | jq '.[0].blobs')" = 0 ] && break; sleep 0.5; done
[ "$(pools | jq '.[0].blobs')" = 0 ] || fail "pool $TAG still holds $(pools | jq '.[0].blobs') blobs"
[ "$(shards a)" = 0 ] || fail "pool a still has $(shards a) shard files"
[ "$(pools | jq -r '.[0].removal')" = ready ] || fail "the emptied pool is not ready to leave: $(pools | jq -r '.[0].removal')"
check "after decommissioning"
head -c 7 /dev/urandom > "$WORK/part2"
etag2=$(s3 -D - -o /dev/null -T "$WORK/part2" "$EP/bkt/multi?partNumber=2&uploadId=$id" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
s3 -o /dev/null -X POST --data "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$etag</ETag></Part><Part><PartNumber>2</PartNumber><ETag>$etag2</ETag></Part></CompleteMultipartUpload>" "$EP/bkt/multi?uploadId=$id" || fail "complete upload"
echo "multi $(cat "$WORK/part1" "$WORK/part2" | md5sum | cut -c1-32)" >> "$WORK/objects"
put after 2000000
[ "$(shards a)" = 0 ] || fail "a decommissioned pool took new blobs"
OTHER=$(pools | jq -r '.[1].pool')
"$BIN" admin decommission "$OTHER" > /dev/null 2>&1 && fail "decommissioned the last pool taking blobs"
echo "ok: pool $TAG emptied; it takes no new blobs; the last pool taking blobs can't be decommissioned"
stop

start "$B"
[ "$(pools | jq length)" = 1 ] || fail "want 1 pool"
check "without the decommissioned pool"
