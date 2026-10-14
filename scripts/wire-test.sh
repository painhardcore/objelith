#!/usr/bin/env bash
# S3 wire details: huge range ends, an empty multipart part, the null version id of a suspended
# bucket, common prefixes in paged upload listings, the location constraint, the declared size
# of a multipart object, and CopyObject's conditions on its destination.
#   scripts/wire-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9650}; URL=http://127.0.0.1:$PORT
WORK=$(mktemp -d -p /var/tmp); PID=
trap 'kill -9 $PID 2>/dev/null; rm -rf "$WORK"' EXIT
s3() { curl -sS --aws-sigv4 "aws:amz:eu-west-1:s3" --user "wirekey:wiresecret1" "$@"; }
code() { s3 -o /dev/null -w '%{http_code}' "$@"; }
fail() { echo "FAIL: $*"; exit 1; }
OBJELITH_REGION=eu-west-1 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=wirekey OBJELITH_SECRET_KEY=wiresecret1 "$BIN" "$WORK/d" > "$WORK/log" 2>&1 & PID=$!
for _ in $(seq 50); do curl -s -o /dev/null "$URL" && break; sleep 0.1; done
cfg() { echo "<CreateBucketConfiguration><LocationConstraint>$1</LocationConstraint></CreateBucketConfiguration>"; }

[ "$(code -X PUT "$URL/wrong" -d "$(cfg us-west-2)")" = 400 ] || fail "a foreign location constraint was accepted"
[ "$(code -X PUT "$URL/wire" -d "$(cfg eu-west-1)")" = 200 ] || fail "the server's own location constraint was refused"
s3 "$URL/wire?location" | grep -q "eu-west-1</LocationConstraint>" || fail "GetBucketLocation does not name the region"
echo "ok: location constraint"

echo 0123456789 > "$WORK/ten"; s3 -T "$WORK/ten" "$URL/wire/r" > /dev/null
[ "$(s3 -H "Range: bytes=5-18446744073709551615" "$URL/wire/r")" = "56789" ] || fail "a range ending at 2^64-1"
echo "ok: range end at 2^64-1"

ID=$(s3 -X POST "$URL/wire/empty?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E=$(s3 -X PUT --data-binary "" -D - -o /dev/null "$URL/wire/empty?partNumber=1&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
done_xml="<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E</ETag></Part></CompleteMultipartUpload>"
[ "$(code -X POST -H "x-amz-mp-object-size: 5" "$URL/wire/empty?uploadId=$ID" -d "$done_xml")" = 400 ] || fail "a wrong x-amz-mp-object-size was accepted"
[ "$(code -X POST -H "x-amz-mp-object-size: 0" "$URL/wire/empty?uploadId=$ID" -d "$done_xml")" = 200 ] || fail "the right x-amz-mp-object-size was refused"
H=$(s3 -D - -o /dev/null "$URL/wire/empty?partNumber=1" | tr -d '\r')
echo "$H" | grep -q "^HTTP/1.1 200" || fail "the empty part: $(echo "$H" | head -1)"
echo "$H" | grep -qi "^content-range" && fail "the empty part has a Content-Range"
echo "ok: declared multipart size; an empty part"

s3 -X PUT "$URL/wire?versioning" -d "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>" > /dev/null
s3 -T "$WORK/ten" -D - -o /dev/null "$URL/wire/s" | tr -d '\r' | grep -qi "^x-amz-version-id: null$" || fail "a suspended bucket's PUT has no null version id"
echo "ok: null version id"

for k in a/1 a/2 a/3 b; do s3 -X POST "$URL/wire/$k?uploads" > /dev/null; done
P1=$(s3 "$URL/wire?uploads&delimiter=/&max-uploads=1")
M=$(echo "$P1" | sed -n 's:.*<NextKeyMarker>\(.*\)</NextKeyMarker>.*:\1:p')
P2=$(s3 "$URL/wire?uploads&delimiter=/&max-uploads=1&key-marker=$M")
echo "$P2" | grep -q "<Prefix>a/</Prefix></CommonPrefixes>" && fail "the a/ prefix came again on the next page"
echo "$P2" | grep -q "<Key>b</Key>" || fail "the second page lacks b: $P2"
echo "ok: upload pages do not repeat a common prefix"

[ "$(code -X PUT -H "x-amz-copy-source: /wire/r" -H "If-None-Match: *" "$URL/wire/s")" = 412 ] || fail "CopyObject ignored If-None-Match on its destination"
[ "$(code -X PUT -H "x-amz-copy-source: /wire/r" -H "If-None-Match: *" "$URL/wire/new")" = 200 ] || fail "CopyObject to a new key with If-None-Match"
echo "ok: CopyObject destination conditions"
