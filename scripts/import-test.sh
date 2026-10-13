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
src -X PUT "$SRC/ver" > /dev/null
src -X PUT "$SRC/ver?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
src -T "$WORK/one" "$SRC/ver/k" > /dev/null; src -T "$WORK/two" "$SRC/ver/k" > /dev/null; src -X DELETE "$SRC/ver/k" > /dev/null

import
dst "$DST/plain/tagged?tagging" | grep -q "<Value>v</Value>" || fail "tags not imported"
dst -I "$DST/plain/tagged" | grep -qi "^x-amz-meta-color: blue" || fail "metadata not imported"
[ "$(dst -I "$DST/plain/mp1" | etag)" = "$(src -I "$SRC/plain/mp1" | etag)" ] || fail "the one-part multipart object's ETag changed"
[ "$(versions)" = 3 ] || fail "the target has $(versions) versions of ver/k, want 3"
NEWEST=$(dst "$DST/ver?versions" | grep -o "<Version><Key>k</Key><VersionId>[^<]*" | head -1 | sed 's/.*<VersionId>//')
dst "$DST/ver/k?versionId=$NEWEST" | grep -q two || fail "the newest version is not the source's newest"
echo "ok: tags, metadata, a one-part multipart ETag and a version history imported"

import
[ "$(versions)" = 3 ] || fail "a rerun duplicated the history: $(versions) versions, want 3"
echo "ok: a rerun copies no version again"

src -X PUT "$SRC/plain/tagged?tagging" -d "<Tagging><TagSet><Tag><Key>k</Key><Value>changed</Value></Tag></TagSet></Tagging>" > /dev/null
import
dst "$DST/plain/tagged?tagging" | grep -q "<Value>changed</Value>" || fail "a rerun missed a changed tag (same ETag)"
echo "ok: a rerun copies an object whose tags changed"
