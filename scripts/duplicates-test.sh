#!/usr/bin/env bash
# The duplicate-data estimate: the same 6 MiB stored as a single-part upload, as two multipart
# uploads split at different points, and under a second key, next to one different object of the
# same size. By ETag only the single-part copies count together; an exact estimate reads the
# multipart ones and counts all four copies as one group.
#   scripts/duplicates-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9562}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=dupkey OBJELITH_SECRET_KEY=dupsecret1 OBJELITH_LISTEN=127.0.0.1:$PORT
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done

s3 -o /dev/null -X PUT "$EP/one" && s3 -o /dev/null -X PUT "$EP/two" || fail "create buckets"
head -c 6291456 /dev/urandom > "$WORK/obj"; head -c 6291456 /dev/urandom > "$WORK/other"
s3 -o /dev/null -T "$WORK/obj" "$EP/one/single" && s3 -o /dev/null -T "$WORK/obj" "$EP/two/single-again" || fail "PUT"
s3 -o /dev/null -T "$WORK/other" "$EP/two/other" || fail "PUT other"
multipart() { # key first-part-bytes
  local id; id=$(s3 -X POST "$EP/one/$1?uploads" | grep -o "<UploadId>[^<]*" | cut -d'>' -f2) || fail "create upload"
  head -c "$2" "$WORK/obj" > "$WORK/p1"; tail -c +"$(($2 + 1))" "$WORK/obj" > "$WORK/p2"
  local done="<CompleteMultipartUpload>" n etag
  for n in 1 2; do
    etag=$(s3 -o /dev/null -D - -T "$WORK/p$n" "$EP/one/$1?partNumber=$n&uploadId=$id" | grep -i "^etag:" | tr -d '\r' | cut -d' ' -f2) || fail "part $n"
    done="$done<Part><PartNumber>$n</PartNumber><ETag>$etag</ETag></Part>"
  done
  s3 -o /dev/null -X POST "$EP/one/$1?uploadId=$id" -d "$done</CompleteMultipartUpload>" || fail "complete $1"
}
multipart parts-a 5242880
multipart parts-b 5767168

r=$("$BIN" admin duplicates | tr -d ' \n')
grep -q '"duplicate_versions":1,' <<< "$r" && grep -q '"groups":1,' <<< "$r" || fail "by ETag: $r"
echo "ok: by ETag, only the two single-part copies count together"

r=$("$BIN" admin duplicates exact | tr -d ' \n')
grep -q '"duplicate_bytes":18874368,' <<< "$r" && grep -q '"duplicate_versions":3,' <<< "$r" && grep -q '"groups":1,' <<< "$r" || fail "exact: $r"
grep -q '"read":{"bytes":12582912,"versions":2}' <<< "$r" || fail "exact read more or less than the two multipart uploads: $r"
for k in single single-again parts-a parts-b; do grep -q "\"key\":\"$k\"" <<< "$r" || fail "exact: $k is not among the copies: $r"; done
echo "ok: exact, all 4 copies count as one group after reading only the 2 multipart uploads"
