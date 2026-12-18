#!/usr/bin/env bash
# Tiering end to end: a lifecycle transition moves large versions to a bucket on a second
# server, which then serves their full, ranged and part reads, across a restart. Small and
# unmatched objects stay local, copies from tiered versions are refused, deleting a tiered
# version deletes its remote copy, and reads fail cleanly while the tier is down.
#   scripts/tier-test.sh
set -uo pipefail
# Shards go as soon as nothing refers to them, so the counts below hold at once.
export OBJELITH_REMOVE_GRACE_SECS=0
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9620}; TIER_PORT=$((PORT + 1)); EP=http://127.0.0.1:$PORT; TIER=http://127.0.0.1:$TIER_PORT
WORK=$(mktemp -d); SERVER=; REMOTE=
trap 'kill -9 $SERVER $REMOTE 2>/dev/null; rm -rf "$WORK"' EXIT
src() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "srckey:srcsecret123" "$@"; }
tier() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "tierkey:tiersecret123" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/src.log"; exit 1; }
up() { for _ in $(seq 50); do curl -s -o /dev/null "$1" && return; sleep 0.1; done; fail "server $1 did not start"; }
start_src() {
  OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=srckey OBJELITH_SECRET_KEY=srcsecret123 OBJELITH_LIFECYCLE_DAY_SECS=1 \
    OBJELITH_REMOTE_ENDPOINT_R1=$TIER OBJELITH_REMOTE_ACCESS_KEY_R1=tierkey OBJELITH_REMOTE_SECRET_KEY_R1=tiersecret123 \
    OBJELITH_TIER_COLD=arn:objelith:s3::R1:cold "$BIN" "$WORK/src" >> "$WORK/src.log" 2>&1 & SERVER=$!
  up "$EP"
}
start_tier() {
  OBJELITH_LISTEN=127.0.0.1:$TIER_PORT OBJELITH_ACCESS_KEY=tierkey OBJELITH_SECRET_KEY=tiersecret123 "$BIN" "$WORK/tier" >> "$WORK/tier.log" 2>&1 & REMOTE=$!
  up "$TIER"
}
class() { src -I "$EP/bkt/$1" | tr -d '\r' | sed -n 's/^x-amz-storage-class: //Ip'; }
tiered() { tier "$TIER/cold?list-type=2" | grep -o "<Key>" | wc -l; }

start_tier; start_src
tier -X PUT "$TIER/cold" > /dev/null || fail "create tier bucket"
# With versioning, a plain DELETE would keep a deleted copy's data behind a delete marker.
tier -X PUT "$TIER/cold?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null || fail "tier versioning"
src -X PUT "$EP/bkt" > /dev/null
rule() { echo "<LifecycleConfiguration><Rule><ID>cold</ID><Filter><Prefix>old/</Prefix></Filter><Status>Enabled</Status><Transition><Days>1</Days><StorageClass>$1</StorageClass></Transition></Rule></LifecycleConfiguration>"; }
grep -q InvalidStorageClass <<< "$(src -X PUT "$EP/bkt?lifecycle" -d "$(rule GLACIER)" 2>&1)" || fail "accepted an unknown storage class"
src -X PUT "$EP/bkt?lifecycle" -d "$(rule COLD)" > /dev/null || fail "PUT lifecycle"
echo "ok: transitions to configured tiers accepted, unknown storage classes refused"

head -c 3000000 /dev/urandom > "$WORK/big"; head -c 1000 /dev/urandom > "$WORK/small"; head -c 5242880 /dev/urandom > "$WORK/part"
src -T "$WORK/big" "$EP/bkt/old/big" > /dev/null; src -T "$WORK/small" "$EP/bkt/old/small" > /dev/null; src -T "$WORK/big" "$EP/bkt/new/big" > /dev/null
ID=$(src -X POST "$EP/bkt/old/multi?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E1=$(src -T "$WORK/part" -D - -o /dev/null "$EP/bkt/old/multi?partNumber=1&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
E2=$(src -T "$WORK/small" -D - -o /dev/null "$EP/bkt/old/multi?partNumber=2&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
src -X POST "$EP/bkt/old/multi?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E1</ETag></Part><Part><PartNumber>2</PartNumber><ETag>$E2</ETag></Part></CompleteMultipartUpload>" > /dev/null || fail "complete upload"
cat "$WORK/part" "$WORK/small" > "$WORK/multi"
for _ in $(seq 100); do [ "$(class old/big)" = COLD ] && [ "$(class old/multi)" = COLD ] && break; sleep 0.1; done
[ "$(class old/big)" = COLD ] && [ "$(class old/multi)" = COLD ] || fail "old/ objects were not transitioned"
[ -z "$(class old/small)$(class new/big)" ] || fail "small or unmatched objects were transitioned"
[ "$(tiered)" = 2 ] || fail "tier holds $(tiered) objects, want 2"
grep -q "<StorageClass>COLD</StorageClass>" <<< "$(src "$EP/bkt?list-type=2&prefix=old/big")" || fail "listing does not show the tier"
# new/big keeps its blob; old/big's and old/multi's two were removed.
BLOBS=$(fd -t f . "$WORK/src/blobs" | wc -l)
[ "$BLOBS" = 1 ] || fail "$BLOBS local blobs left, want 1"
echo "ok: large old/ versions moved to the tier; small and unmatched ones stayed"

reads() {
  src -o "$WORK/got" "$EP/bkt/old/big" && cmp -s "$WORK/got" "$WORK/big" || fail "tiered GET differs"
  src -H "Range: bytes=100-199" -o "$WORK/got" "$EP/bkt/old/big" && cmp -s "$WORK/got" <(tail -c +101 "$WORK/big" | head -c 100) || fail "tiered range GET differs"
  src -o "$WORK/got" "$EP/bkt/old/multi?partNumber=2" && cmp -s "$WORK/got" "$WORK/small" || fail "tiered part GET differs"
  src -o "$WORK/got" "$EP/bkt/old/multi" && cmp -s "$WORK/got" "$WORK/multi" || fail "tiered multipart GET differs"
}
reads
grep -q InvalidObjectState <<< "$(src -X PUT -H "x-amz-copy-source: /bkt/old/big" "$EP/bkt/copy" 2>&1)" || fail "copied a tiered version"
kill -9 "$SERVER"; wait "$SERVER" 2>/dev/null; start_src; reads
echo "ok: tiered versions read back whole, by range and by part, across a restart; copies refused"

src -X DELETE "$EP/bkt/old/big" > /dev/null || fail "DELETE"
for _ in $(seq 100); do [ "$(tiered)" = 1 ] && break; sleep 0.1; done
[ "$(tiered)" = 1 ] || fail "the remote copy of a deleted version stayed"
V=$(tier "$TIER/cold?versions" | grep -o "<Version>\|<DeleteMarker>" | wc -l)
[ "$V" = 1 ] || fail "the tier bucket keeps $V versions and delete markers, want 1: the deleted copy's data stayed"
echo "ok: deleting a tiered version deletes its remote copy"

kill -9 "$REMOTE"; wait "$REMOTE" 2>/dev/null
CODE=$(curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "srckey:srcsecret123" "$EP/bkt/old/multi")
[ "$CODE" = 503 ] || fail "GET with the tier down answered $CODE, want 503"
src -o "$WORK/got" "$EP/bkt/new/big" && cmp -s "$WORK/got" "$WORK/big" || fail "local objects unreadable with the tier down"
echo "ok: with the tier down, tiered reads answer 503 and local ones still work"
