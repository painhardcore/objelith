#!/usr/bin/env bash
# `objelith import` between two servers: tags and metadata arrive, a one-part multipart object
# keeps its ETag, a versioned bucket's history arrives in order, and a rerun copies nothing
# again; a changed tag on the source makes the rerun copy that object again.
#   scripts/import-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9640}; DST_PORT=$((PORT + 1)); SRC=http://127.0.0.1:$PORT; DST=http://127.0.0.1:$DST_PORT
WORK=$(mktemp -d -p /var/tmp); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; rm -rf "$WORK"' EXIT
src() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "srckey:srcsecret123" "$@"; }
dst() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "dstkey:dstsecret123" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/import.log"; exit 1; }
start() { # port access secret dir
  OBJELITH_LISTEN=127.0.0.1:$1 OBJELITH_ACCESS_KEY=$2 OBJELITH_SECRET_KEY=$3 "$BIN" "$4" >> "$4.log" 2>&1 & PIDS+=($!)
  for _ in $(seq 50); do curl -s -o /dev/null "http://127.0.0.1:$1" && return; sleep 0.1; done
  fail "server on $1 did not start"
}
import() {
  OBJELITH_SOURCE_ACCESS_KEY=srckey OBJELITH_SOURCE_SECRET_KEY=srcsecret123 OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 \
    "$BIN" import "$SRC" "$DST" > "$WORK/import.log" 2>&1 || fail "import"
}
etag() { tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p'; }
versions() { dst "$DST/ver?versions" | grep -o "<Version>\|<DeleteMarker>" | wc -l; }

start "$PORT" srckey srcsecret123 "$WORK/src"; start "$DST_PORT" dstkey dstsecret123 "$WORK/dst"
head -c 6000000 /dev/urandom > "$WORK/big"; echo one > "$WORK/one"; echo two > "$WORK/two"
src -X PUT "$SRC/plain" > /dev/null
src -T "$WORK/one" -H "x-amz-meta-color: blue" -H "x-amz-tagging: k=v" "$SRC/plain/tagged" > /dev/null
ID=$(src -X POST "$SRC/plain/mp1?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E1=$(src -T "$WORK/big" -D - -o /dev/null "$SRC/plain/mp1?partNumber=1&uploadId=$ID" | etag)
src -X POST "$SRC/plain/mp1?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E1</ETag></Part></CompleteMultipartUpload>" > /dev/null
ID=$(src -X POST "$SRC/plain/mp0?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E0=$(src -X PUT --data-binary "" -D - -o /dev/null "$SRC/plain/mp0?partNumber=1&uploadId=$ID" | etag)
src -X POST "$SRC/plain/mp0?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E0</ETag></Part></CompleteMultipartUpload>" > /dev/null
src -X PUT "$SRC/ver" > /dev/null
src -X PUT "$SRC/ver?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
src -T "$WORK/one" "$SRC/ver/k" > /dev/null; src -T "$WORK/two" "$SRC/ver/k" > /dev/null; src -X DELETE "$SRC/ver/k" > /dev/null

import
grep -q "<Value>v</Value>" <<< "$(dst "$DST/plain/tagged?tagging")" || fail "tags not imported"
grep -qi "^x-amz-meta-color: blue" <<< "$(dst -I "$DST/plain/tagged")" || fail "metadata not imported"
[ "$(dst -I "$DST/plain/mp1" | etag)" = "$(src -I "$SRC/plain/mp1" | etag)" ] || fail "the one-part multipart object's ETag changed"
[ "$(dst -I "$DST/plain/mp0" | etag)" = "$(src -I "$SRC/plain/mp0" | etag)" ] || fail "the empty multipart object's ETag changed"
[ "$(versions)" = 3 ] || fail "the target has $(versions) versions of ver/k, want 3"
NEWEST=$(dst "$DST/ver?versions" | grep -o "<Version><Key>k</Key><VersionId>[^<]*" | head -1 | sed 's/.*<VersionId>//')
grep -q two <<< "$(dst "$DST/ver/k?versionId=$NEWEST")" || fail "the newest version is not the source's newest"
echo "ok: tags, metadata, a one-part multipart ETag and a version history imported"

import
[ "$(versions)" = 3 ] || fail "a rerun duplicated the history: $(versions) versions, want 3"
echo "ok: a rerun copies no version again"

src -X PUT "$SRC/plain/tagged?tagging" -d "<Tagging><TagSet><Tag><Key>k</Key><Value>changed</Value></Tag></TagSet></Tagging>" > /dev/null
import
grep -q "<Value>changed</Value>" <<< "$(dst "$DST/plain/tagged?tagging")" || fail "a rerun missed a changed tag (same ETag)"
echo "ok: a rerun copies an object whose tags changed"

src -X PUT "$SRC/hist" > /dev/null
src -X PUT "$SRC/hist?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
head -c 100 /dev/urandom > "$WORK/old100b"; src -T "$WORK/old100b" "$SRC/hist/k" > /dev/null; src -T "$WORK/one" "$SRC/hist/k" > /dev/null
dst -X PUT "$DST/hist" > /dev/null
quota() { OBJELITH_ENDPOINT=$DST OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 "$BIN" admin quota hist "$1" > /dev/null || fail "quota $1"; }
quota 50
OBJELITH_SOURCE_ACCESS_KEY=srckey OBJELITH_SOURCE_SECRET_KEY=srcsecret123 OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 \
  "$BIN" import "$SRC" "$DST" > "$WORK/import.log" 2>&1 && fail "an import that could not copy a version succeeded"
quota none
import
history() { "$1" "$2/hist?versions" | grep -o "<ETag>[^<]*" | tr '\n' ' '; }
[ "$(history dst "$DST")" = "$(history src "$SRC")" ] || fail "history after a failed import's rerun: $(history dst "$DST"), want $(history src "$SRC")"
echo "ok: a key's newer versions wait for its older ones; the rerun gives the source's history"

OLDEST=$(src "$SRC/ver?versions" | grep -o "<Version><Key>k</Key><VersionId>[^<]*" | tail -1 | sed 's/.*<VersionId>//')
src -X PUT "$SRC/ver/k?tagging&versionId=$OLDEST" -d "<Tagging><TagSet><Tag><Key>k</Key><Value>late</Value></Tag></TagSet></Tagging>" > /dev/null || fail "tag an old version"
OBJELITH_SOURCE_ACCESS_KEY=srckey OBJELITH_SOURCE_SECRET_KEY=srcsecret123 OBJELITH_ACCESS_KEY=dstkey OBJELITH_SECRET_KEY=dstsecret123 \
  "$BIN" import "$SRC" "$DST" > "$WORK/import.log" 2>&1 && fail "a rerun took a version whose tags changed for copied"
grep -q "version $OLDEST differs" "$WORK/import.log" || fail "the rerun did not name the changed version"
echo "ok: a rerun reports a version whose tags changed"
