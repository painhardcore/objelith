#!/usr/bin/env bash
# End-to-end check against a running objelith using curl's SigV4 signing.
# Usage: OBJELITH_ACCESS_KEY=.. OBJELITH_SECRET_KEY=.. scripts/smoke.sh [endpoint]
set -euo pipefail
EP=${1:-http://127.0.0.1:9000}
B=smoke-$RANDOM
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
ok() { echo "ok - $*"; }
fail() { echo "FAIL - $*"; exit 1; }

s3 -X PUT "$EP/$B" >/dev/null && ok "create bucket" || fail "create bucket"

echo -n "hello world" > "$TMP/small"
s3 -T "$TMP/small" -H "Content-Type: text/plain" -H "x-amz-meta-color: blue" "$EP/$B/dir/small.txt" >/dev/null
[ "$(s3 "$EP/$B/dir/small.txt")" = "hello world" ] && ok "small put/get" || fail "small put/get"
grep -qi "x-amz-meta-color: blue" <<< "$(s3 -I "$EP/$B/dir/small.txt")" && ok "user metadata" || fail "user metadata"
grep -q "<CopyObjectResult" <<< "$(s3 -X PUT -H "x-amz-copy-source: /$B/dir/small.txt" "$EP/$B/copy.txt")" && [ "$(s3 "$EP/$B/copy.txt")" = "hello world" ] && ok "copy object" || fail "copy object"
SUM=$(python3 -I -c 'import base64,hashlib; print(base64.b64encode(hashlib.sha256(b"hello world").digest()).decode())')
grep -qF "<ChecksumSHA256>$SUM</ChecksumSHA256>" <<< "$(s3 -X PUT -H "x-amz-copy-source: /$B/dir/small.txt" -H "x-amz-checksum-algorithm: SHA256" "$EP/$B/copy.txt")" && ok "copy with a checksum" || fail "copy with a checksum"
echo x | curl -s -o /dev/null -w "%{http_code}" --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" -H "If-None-Match: *" -T - "$EP/$B/copy.txt" | grep -q 412 && ok "conditional put" || fail "conditional put"
s3 -X DELETE "$EP/$B/copy.txt"
[ "$(s3 -H "Range: bytes=6-" "$EP/$B/dir/small.txt")" = "world" ] && ok "range on inline object" || fail "range on inline object"

head -c 3000000 /dev/urandom > "$TMP/big"
s3 -T "$TMP/big" "$EP/$B/big.bin" >/dev/null
s3 -o "$TMP/big.out" "$EP/$B/big.bin" && cmp -s "$TMP/big" "$TMP/big.out" && ok "large put/get" || fail "large put/get"
s3 -H "Range: bytes=1000000-1999999" -o "$TMP/big.range" "$EP/$B/big.bin"
cmp -s <(tail -c +1000001 "$TMP/big" | head -c 1000000) "$TMP/big.range" && ok "range on blob object" || fail "range on blob object"

for k in a/1 a/2 b/1 c; do echo "$k" | s3 -T - "$EP/$B/list/$k" >/dev/null; done
L=$(s3 "$EP/$B?list-type=2&prefix=list/&delimiter=/")
grep -q "<Prefix>list/a/</Prefix>" <<<"$L" && grep -q "<Key>list/c</Key>" <<<"$L" && grep -q "<KeyCount>3</KeyCount>" <<<"$L" && ok "list with delimiter" || fail "list with delimiter"
L=$(s3 "$EP/$B?list-type=2&prefix=list/&max-keys=2")
T=$(sed -n 's:.*<NextContinuationToken>\(.*\)</NextContinuationToken>.*:\1:p' <<<"$L")
L2=$(s3 "$EP/$B?list-type=2&prefix=list/&max-keys=2&continuation-token=$T")
grep -q "<Key>list/b/1</Key>" <<<"$L2" && grep -q "<IsTruncated>false</IsTruncated>" <<<"$L2" && ok "list pagination" || fail "list pagination"

head -c 5242880 /dev/urandom > "$TMP/p1"; head -c 1048576 /dev/urandom > "$TMP/p2"
U=$(s3 -X POST "$EP/$B/mp.bin?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E1=$(s3 -T "$TMP/p1" -D - -o /dev/null "$EP/$B/mp.bin?partNumber=1&uploadId=$U" | sed -n 's/^[Ee][Tt]ag: \(.*\)\r$/\1/p')
E2=$(s3 -T "$TMP/p2" -D - -o /dev/null "$EP/$B/mp.bin?partNumber=2&uploadId=$U" | sed -n 's/^[Ee][Tt]ag: \(.*\)\r$/\1/p')
grep -q -- '-2&quot;' <<< "$(s3 -X POST --data-binary "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E1</ETag></Part><Part><PartNumber>2</PartNumber><ETag>$E2</ETag></Part></CompleteMultipartUpload>" "$EP/$B/mp.bin?uploadId=$U")" && ok "multipart complete" || fail "multipart complete"
s3 -o "$TMP/mp.out" "$EP/$B/mp.bin" && cmp -s <(cat "$TMP/p1" "$TMP/p2") "$TMP/mp.out" && ok "multipart get" || fail "multipart get"
s3 -H "Range: bytes=5242870-5242889" -o "$TMP/mp.range" "$EP/$B/mp.bin"
cmp -s <(cat "$TMP/p1" "$TMP/p2" | tail -c +5242871 | head -c 20) "$TMP/mp.range" && ok "range across parts" || fail "range across parts"

[ "$(curl -s -o /dev/null -w '%{http_code}' "$EP/$B/dir/small.txt")" = 403 ] && ok "anonymous request rejected" || fail "anonymous request rejected"
[ "$(curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:wrong" "$EP/$B/dir/small.txt")" = 403 ] && ok "bad signature rejected" || fail "bad signature rejected"

s3 -X POST --data-binary "<Delete><Object><Key>dir/small.txt</Key></Object><Object><Key>big.bin</Key></Object><Object><Key>mp.bin</Key></Object></Delete>" "$EP/$B?delete" >/dev/null
for k in a/1 a/2 b/1 c; do s3 -X DELETE "$EP/$B/list/$k"; done
[ "$(curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$EP/$B/big.bin")" = 404 ] && ok "delete objects" || fail "delete objects"
s3 -X DELETE "$EP/$B" && ok "delete bucket" || fail "delete bucket"
V=$B-v
s3 -X PUT "$EP/$V" >/dev/null
s3 -X PUT --data-binary '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>' "$EP/$V?versioning" >/dev/null
grep -q "<Status>Enabled</Status>" <<< "$(s3 "$EP/$V?versioning")" && ok "enable versioning" || fail "enable versioning"
V1=$(echo one | s3 -T - -D - -o /dev/null "$EP/$V/k" | sed -n 's/^[Xx]-[Aa]mz-[Vv]ersion-[Ii]d: \(.*\)\r$/\1/p')
V2=$(echo two | s3 -T - -D - -o /dev/null "$EP/$V/k" | sed -n 's/^[Xx]-[Aa]mz-[Vv]ersion-[Ii]d: \(.*\)\r$/\1/p')
[ -n "$V1" ] && [ "$V1" != "$V2" ] && [ "$(s3 "$EP/$V/k?versionId=$V1")" = one ] && [ "$(s3 "$EP/$V/k")" = two ] && ok "get by version id" || fail "get by version id"
grep -qi "x-amz-delete-marker: true" <<< "$(s3 -X DELETE -D - "$EP/$V/k")" && ok "delete adds a marker" || fail "delete adds a marker"
grep -q "^HTTP/1.1 404" <<< "$(curl -s -D - -o /dev/null --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$EP/$V/k")" && ok "marker hides the key" || fail "marker hides the key"
L=$(s3 "$EP/$V?versions")
[ "$(grep -o "<Version>" <<<"$L" | wc -l)" = 2 ] && [ "$(grep -o "<DeleteMarker>" <<<"$L" | wc -l)" = 1 ] && ok "list object versions" || fail "list object versions"
for id in $(grep -o "<VersionId>[^<]*" <<<"$L" | cut -c12-); do s3 -X DELETE "$EP/$V/k?versionId=$id"; done
s3 -X DELETE "$EP/$V" && ok "delete every version, then the bucket" || fail "delete every version, then the bucket"

echo "all checks passed"
