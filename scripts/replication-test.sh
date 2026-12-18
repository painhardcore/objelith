#!/usr/bin/env bash
# Bucket replication end to end between two servers: new versions (small, large, multipart),
# their metadata and tags, and delete markers reach the remote bucket. Then the remote goes
# down, writes go on, the source is killed and restarted, and the remote comes back: every
# acknowledged write must arrive.
#   scripts/replication-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9600}; DST_PORT=$((PORT + 1)); EP=http://127.0.0.1:$PORT; DST=http://127.0.0.1:$DST_PORT
WORK=$(mktemp -d); SERVER=; REMOTE=
trap 'kill -9 $SERVER $REMOTE 2>/dev/null; rm -rf "$WORK"' EXIT
src() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "srckey:srcsecret123" "$@"; }
dst() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "dstkey:dstsecret123" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/src.log"; exit 1; }
up() { for _ in $(seq 50); do curl -s -o /dev/null "$1" && return; sleep 0.1; done; fail "server $1 did not start"; }
start_src() {
  OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=srckey OBJELITH_SECRET_KEY=srcsecret123 \
    OBJELITH_REMOTE_ENDPOINT_R1=$DST OBJELITH_REMOTE_ACCESS_KEY_R1=dstkey OBJELITH_REMOTE_SECRET_KEY_R1=dstsecret123 \
    "$BIN" "$WORK/src" >> "$WORK/src.log" 2>&1 & SERVER=$!
  up "$EP"
}
start_dst() {
  OBJELITH_LISTEN=127.0.0.1:$DST_PORT OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 \
    OBJELITH_REMOTE_ENDPOINT_R1=$EP OBJELITH_REMOTE_ACCESS_KEY_R1=srckey OBJELITH_REMOTE_SECRET_KEY_R1=srcsecret123 \
    "$BIN" "$WORK/dst" >> "$WORK/dst.log" 2>&1 & REMOTE=$!
  up "$DST"
}
arrived() { # key file
  for _ in $(seq 100); do dst -o "$WORK/got" "$DST/dst/$1" 2>/dev/null && cmp -s "$WORK/got" "$2" && return; sleep 0.1; done
  fail "$1 did not reach the remote"
}

start_dst; start_src
dst -X PUT "$DST/dst" > /dev/null || fail "create remote bucket"
src -X PUT "$EP/bkt" > /dev/null
CONF="<ReplicationConfiguration><Role>r</Role><Rule><ID>all</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>arn:objelith:s3::R1:dst</Bucket></Destination></Rule></ReplicationConfiguration>"
src -X PUT "$EP/bkt?replication" -d "$CONF" > /dev/null 2>&1 && fail "accepted replication on an unversioned bucket"
src -X PUT "$EP/bkt?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
src -X PUT "$EP/bkt?replication" -d "${CONF/R1/R9}" > /dev/null 2>&1 && fail "accepted an unknown remote"
src -X PUT "$EP/bkt?replication" -d "$CONF" > /dev/null || fail "PUT replication"
grep -q "arn:objelith:s3::R1:dst" <<< "$(src "$EP/bkt?replication")" || fail "GET replication"
src -X PUT "$EP/bkt?versioning" -d "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>" > /dev/null 2>&1 && fail "suspended versioning under replication"
echo "ok: configuration stored; unversioned buckets, unknown remotes and suspending versioning refused"

head -c 1000 /dev/urandom > "$WORK/small"; head -c 6000000 /dev/urandom > "$WORK/large"; head -c 5242880 /dev/urandom > "$WORK/part"
src -T "$WORK/small" -H "x-amz-meta-color: blue" -H "content-type: text/plain" -H "x-amz-tagging: k=v%20w" "$EP/bkt/a%20b" > /dev/null || fail "PUT small"
src -T "$WORK/large" "$EP/bkt/large" > /dev/null || fail "PUT large"
ID=$(src -X POST "$EP/bkt/multi?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E1=$(src -T "$WORK/part" -D - -o /dev/null "$EP/bkt/multi?partNumber=1&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
E2=$(src -T "$WORK/small" -D - -o /dev/null "$EP/bkt/multi?partNumber=2&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
src -X POST "$EP/bkt/multi?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E1</ETag></Part><Part><PartNumber>2</PartNumber><ETag>$E2</ETag></Part></CompleteMultipartUpload>" > /dev/null || fail "complete upload"
cat "$WORK/part" "$WORK/small" > "$WORK/multi"
arrived "a%20b" "$WORK/small"; arrived large "$WORK/large"; arrived multi "$WORK/multi"
H=$(dst -I "$DST/dst/a%20b" | tr -d '\r')
grep -qi "^x-amz-meta-color: blue" <<< "$H" || fail "metadata not replicated: $H"
grep -qi "^content-type: text/plain" <<< "$H" || fail "content type not replicated: $H"
grep -q "<Value>v w</Value>" <<< "$(dst "$DST/dst/a%20b?tagging")" || fail "tags not replicated"
etag() { tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p'; }
[ "$(dst -I "$DST/dst/multi" | etag)" = "$(src -I "$EP/bkt/multi" | etag)" ] || fail "the multipart version's ETag differs on the remote: it was not copied in its parts"
echo "ok: small, large and multipart versions replicated with metadata and tags"

src -X DELETE "$EP/bkt/large" > /dev/null || fail "DELETE"
for _ in $(seq 100); do dst -o /dev/null "$DST/dst/large" 2>/dev/null || break; sleep 0.1; done
dst -o /dev/null "$DST/dst/large" 2>/dev/null && fail "delete marker not replicated"
echo "ok: delete marker replicated"

# Removing a delete marker version is no delete: the remote keeps the key.
src -T "$WORK/small" "$EP/bkt/undo" > /dev/null || fail "PUT undo"
arrived undo "$WORK/small"
M=$(src -X DELETE -D - -o /dev/null "$EP/bkt/undo" | tr -d '\r' | sed -n 's/^x-amz-version-id: //Ip')
[ -n "$M" ] || fail "no version id for the delete marker"
src -T "$WORK/large" "$EP/bkt/undo" > /dev/null || fail "PUT undo again"
arrived undo "$WORK/large"
src -X DELETE "$EP/bkt/undo?versionId=$M" > /dev/null || fail "DELETE the delete marker version"
sleep 2
dst -o "$WORK/got" "$DST/dst/undo" 2>/dev/null && cmp -s "$WORK/got" "$WORK/large" || fail "removing a delete marker version deleted the key on the remote"
echo "ok: removing a delete marker version is not replicated as a delete"

kill -9 "$REMOTE"; wait "$REMOTE" 2>/dev/null
for i in $(seq 20); do src -T "$WORK/small" "$EP/bkt/later/$i" > /dev/null || fail "PUT later/$i with the remote down"; done
kill -9 "$SERVER"; wait "$SERVER" 2>/dev/null
start_src; start_dst
for i in $(seq 20); do arrived "later/$i" "$WORK/small"; done
echo "ok: writes made while the remote was down arrived after a source crash and restart"

dst -X PUT "$DST/dst?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null || fail "versioning on the remote"
dst -X PUT "$DST/dst?replication" -d "${CONF/R1:dst/R1:bkt}" > /dev/null || fail "PUT replication back"
src -T "$WORK/small" "$EP/bkt/both" > /dev/null || fail "PUT both"
arrived both "$WORK/small"
sleep 3
versions() { "$@" | grep -o "<Key>both</Key>" | wc -l; }
[ "$(versions src "$EP/bkt?versions&prefix=both")" = 1 ] && [ "$(versions dst "$DST/dst?versions&prefix=both")" = 1 ] || fail "replicas went back and forth between the buckets"
echo "ok: with replication both ways, a replica is not replicated back"

# A rule with ExistingObjectReplication also copies what its bucket held before it.
src -X PUT "$EP/old" > /dev/null && src -X PUT "$EP/old?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null || fail "create old"
dst -X PUT "$DST/old" > /dev/null || fail "create the remote old"
src -T "$WORK/large" "$EP/old/keep/a" > /dev/null && src -T "$WORK/small" "$EP/old/keep/a" > /dev/null && src -T "$WORK/small" "$EP/old/skip" > /dev/null || fail "PUT into old"
src -T "$WORK/small" "$EP/old/keep/gone" > /dev/null && src -X DELETE "$EP/old/keep/gone" > /dev/null || fail "PUT and delete keep/gone"
src -X PUT "$EP/old?replication" -d "<ReplicationConfiguration><Role>r</Role><Rule><ID>keep</ID><Status>Enabled</Status><Filter><Prefix>keep/</Prefix></Filter><ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication><Destination><Bucket>arn:objelith:s3::R1:old</Bucket></Destination></Rule></ReplicationConfiguration>" > /dev/null || fail "PUT replication with existing objects"
grep -q "<ExistingObjectReplication><Status>Enabled</Status>" <<< "$(src "$EP/old?replication")" || fail "GET replication lost ExistingObjectReplication"
for _ in $(seq 100); do dst -o "$WORK/got" "$DST/old/keep/a" 2>/dev/null && break; sleep 0.1; done
cmp -s "$WORK/got" "$WORK/small" || fail "the existing keep/a did not arrive as its latest version"
sleep 1
[ "$(dst "$DST/old?versions&prefix=keep/a" | grep -o "<Version>" | wc -l)" = 1 ] || fail "keep/a's older version was copied too"
dst -o /dev/null "$DST/old/skip" 2>/dev/null && fail "skip, outside the rule's prefix, was copied"
dst -o /dev/null "$DST/old/keep/gone" 2>/dev/null && fail "keep/gone, deleted, was copied"
echo "ok: ExistingObjectReplication copies the latest version of each key a new rule covers"
