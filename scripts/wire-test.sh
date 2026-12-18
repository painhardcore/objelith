#!/usr/bin/env bash
# S3 wire details: huge range ends, an empty multipart part, a part sent again and listed with
# both ETags, no version id from a suspended bucket, common prefixes in paged upload listings,
# the location constraint, the declared size of a multipart object, CopyObject's conditions on
# its destination, bucket ownership controls (with ObjectWriter between two accounts),
# non-ASCII metadata, browser POST, and the answer to an upload refused before its body is read.
#   scripts/wire-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9650}; URL=http://127.0.0.1:$PORT
WORK=$(mktemp -d -p /var/tmp); PID=
trap 'kill -9 $PID 2>/dev/null; rm -rf "$WORK"' EXIT
s3() { curl -sS --aws-sigv4 "aws:amz:eu-west-1:s3" --user "wirekey:wiresecret1" "$@"; }
code() { s3 -o /dev/null -w '%{http_code}' "$@"; }
fail() { echo "FAIL: $*"; exit 1; }
printf '[{"id": "bob", "access_key": "bobkey", "secret_key": "bobsecret1"}, {"id": "amy", "access_key": "amykey", "secret_key": "amysecret1"}]' > "$WORK/users.json"
OBJELITH_USERS_FILE=$WORK/users.json OBJELITH_REGION=eu-west-1 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ACCESS_KEY=wirekey OBJELITH_SECRET_KEY=wiresecret1 "$BIN" "$WORK/d" > "$WORK/log" 2>&1 & PID=$!
for _ in $(seq 50); do curl -s -o /dev/null "$URL" && break; sleep 0.1; done
cfg() { echo "<CreateBucketConfiguration><LocationConstraint>$1</LocationConstraint></CreateBucketConfiguration>"; }

[ "$(code -X PUT "$URL/wrong" -d "$(cfg us-west-2)")" = 400 ] || fail "a foreign location constraint was accepted"
[ "$(code -X PUT "$URL/wire" -d "$(cfg eu-west-1)")" = 200 ] || fail "the server's own location constraint was refused"
grep -q "eu-west-1</LocationConstraint>" <<< "$(s3 "$URL/wire?location")" || fail "GetBucketLocation does not name the region"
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

ID=$(s3 -X POST "$URL/wire/resent?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
etag() { s3 -X PUT --data-binary "$1" -D - -o /dev/null "$URL/wire/resent?partNumber=1&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p'; }
EB=$(etag BBBB); EA=$(etag AAAA)
done_xml="<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$EB</ETag></Part><Part><PartNumber>1</PartNumber><ETag>$EA</ETag></Part></CompleteMultipartUpload>"
[ "$(code -X POST "$URL/wire/resent?uploadId=$ID" -d "$done_xml")" = 200 ] || fail "a part listed again with its newer ETag was refused"
[ "$(s3 "$URL/wire/resent")" = AAAA ] || fail "the completed object does not hold the part sent last"
echo "ok: a part sent again counts with the ETag listed last"

s3 -X PUT "$URL/wire?versioning" -d "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>" > /dev/null
grep -qi "^x-amz-version-id:" <<< "$(s3 -T "$WORK/ten" -D - -o /dev/null "$URL/wire/s" | tr -d '\r')" && fail "a suspended bucket's PUT returned a version id; AWS returns none"
echo "ok: no version id from a suspended bucket's PUT, as AWS"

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

own() { echo "<OwnershipControls><Rule><ObjectOwnership>$1</ObjectOwnership></Rule></OwnershipControls>"; }
[ "$(code "$URL/wire?ownershipControls")" = 404 ] || fail "a bucket without ownership controls has some"
[ "$(code -X PUT "$URL/wire?ownershipControls" -d "$(own BucketOwnerEnforced)")" = 200 ] || fail "PutBucketOwnershipControls"
grep -q "<ObjectOwnership>BucketOwnerEnforced</ObjectOwnership>" <<< "$(s3 "$URL/wire?ownershipControls")" || fail "GetBucketOwnershipControls"
grep -q AccessControlListNotSupported <<< "$(s3 -T "$WORK/ten" -H "x-amz-acl: public-read" "$URL/wire/acl")" || fail "an object ACL under BucketOwnerEnforced"
[ "$(code -X PUT -H "x-amz-acl: private" "$URL/wire?acl")" = 400 ] || fail "PutBucketAcl under BucketOwnerEnforced"
[ "$(code -T "$WORK/ten" -H "x-amz-acl: bucket-owner-full-control" "$URL/wire/acl")" = 200 ] || fail "bucket-owner-full-control under BucketOwnerEnforced"
[ "$(code -X DELETE "$URL/wire?ownershipControls")" = 204 ] || fail "DeleteBucketOwnershipControls"
[ "$(code "$URL/wire?ownershipControls")" = 404 ] || fail "ownership controls outlived their delete"
[ "$(code -T "$WORK/ten" -H "x-amz-acl: public-read" "$URL/wire/acl")" = 200 ] || fail "an object ACL once ownership controls are gone"
[ "$(code -X PUT -H "x-amz-object-ownership: BucketOwnerEnforced" -H "x-amz-acl: public-read" "$URL/owned")" = 400 ] || fail "a public bucket ACL with BucketOwnerEnforced"
[ "$(code -X PUT -H "x-amz-object-ownership: BucketOwnerPreferred" "$URL/owned")" = 200 ] || fail "CreateBucket with x-amz-object-ownership"
grep -q "<ObjectOwnership>BucketOwnerPreferred</ObjectOwnership>" <<< "$(s3 "$URL/owned?ownershipControls")" || fail "the ownership CreateBucket set"
echo "ok: bucket ownership controls"

# ObjectWriter: bob's bucket lets amy write; what amy writes is hers.
as() { local who=$1; shift; curl -sS --aws-sigv4 "aws:amz:eu-west-1:s3" --user "${who}key:${who}secret1" "$@"; }
ascode() { as "$@" -o /dev/null -w '%{http_code}'; }
[ "$(ascode bob -X PUT -H "x-amz-object-ownership: ObjectWriter" -H 'x-amz-grant-write: id="amy"' -H 'x-amz-grant-full-control: id="bob"' "$URL/shared")" = 200 ] || fail "CreateBucket with ObjectWriter"
grep -q "<ObjectOwnership>ObjectWriter</ObjectOwnership>" <<< "$(as bob "$URL/shared?ownershipControls")" || fail "GetBucketOwnershipControls shows ObjectWriter"
[ "$(ascode amy -T "$WORK/ten" "$URL/shared/amys")" = 200 ] || fail "amy writes into bob's bucket"
[ "$(ascode amy -T "$WORK/ten" -H "x-amz-acl: bucket-owner-read" "$URL/shared/given")" = 200 ] || fail "amy writes with bucket-owner-read"
[ "$(ascode bob -T "$WORK/ten" "$URL/shared/bobs")" = 200 ] || fail "bob writes into his bucket"
[ "$(ascode bob "$URL/shared/amys")" = 403 ] || fail "bob read amy's private object"
[ "$(ascode bob "$URL/shared/amys?acl")" = 403 ] || fail "bob read the ACL of amy's private object"
[ "$(as bob "$URL/shared/given")" = 0123456789 ] || fail "bob cannot read what amy gave him"
[ "$(as amy "$URL/shared/amys")" = 0123456789 ] || fail "amy cannot read her object"
grep -q "<Owner><ID>amy</ID>" <<< "$(as amy "$URL/shared/amys?acl")" || fail "GetObjectAcl does not name amy as owner"
grep -q "<Key>amys</Key>.*<Owner><ID>amy</ID>.*<Key>bobs</Key>.*<Owner><ID>bob</ID>" <<< "$(as bob "$URL/shared?list-type=2&fetch-owner=true")" || fail "the listing's owners"
[ "$(ascode amy -X PUT -H 'x-amz-grant-read: id="bob"' "$URL/shared/amys?acl")" = 200 ] || fail "amy grants bob read"
[ "$(as bob "$URL/shared/amys")" = 0123456789 ] || fail "bob cannot read once amy granted it"
[ "$(code "$URL/shared/amys")" = 200 ] || fail "root lost access to amy's object"
[ "$(ascode bob -X DELETE "$URL/shared/amys")" = 204 ] || fail "bob cannot delete amy's object from his bucket"
[ "$(ascode bob -X PUT "$URL/shared?ownershipControls" -d "$(own BucketOwnerPreferred)")" = 200 ] || fail "back to BucketOwnerPreferred"
[ "$(ascode amy -T "$WORK/ten" "$URL/shared/later")" = 200 ] && [ "$(as bob "$URL/shared/later")" = 0123456789 ] || fail "under BucketOwnerPreferred bob owns new objects"
echo "ok: ObjectWriter: a writer from another account owns its objects"

s3 -T "$WORK/ten" -H "x-amz-meta-word: Hello Worldé" -H "x-amz-meta-plain: AMAZONS3" "$URL/wire/meta" > /dev/null
H=$(s3 -I "$URL/wire/meta" | tr -d '\r')
echo "$H" | grep -qi '^x-amz-meta-word: =?UTF-8?B?SGVsbG8gV29ybGTDqQ==?=$' || fail "non-ASCII metadata is not RFC 2047-encoded: $(echo "$H" | grep -i meta-word)"
echo "$H" | grep -qi '^x-amz-meta-plain: AMAZONS3$' || fail "ASCII metadata changed"
echo "ok: non-ASCII metadata comes back RFC 2047-encoded"

# Browser POST: the policy's length range, the fields-size cap, and a private bucket.
policy=$(printf '{"expiration":"2099-01-01T00:00:00Z","conditions":[{"bucket":"wire"},["starts-with","$key","up/"],["content-length-range",0,3]]}' | base64 -w0)
sig=$(printf %s "$policy" | openssl dgst -sha1 -hmac wiresecret1 -binary | base64 -w0)
post() { curl -sS -o "$WORK/post.out" -w '%{http_code}' "$URL/wire" --form-string key=up/p --form-string AWSAccessKeyId=wirekey --form-string "policy=$policy" --form-string "signature=$sig" "$@"; }
printf abc > "$WORK/abc"; printf abcde > "$WORK/abcde"
[ "$(post -F "file=@$WORK/abc")" = 204 ] || fail "a signed POST within its policy: $(cat "$WORK/post.out")"
[ "$(s3 "$URL/wire/up/p")" = abc ] || fail "the POSTed object"
[ "$(post -F "file=@$WORK/abcde")" = 400 ] && grep -q EntityTooLarge "$WORK/post.out" || fail "a file over the policy's range"
head -c 2000000 /dev/zero | tr '\0' a > "$WORK/bigfield"
code=$(curl -sS -o "$WORK/post.out" -w '%{http_code}' "$URL/wire" --form-string key=k -F "x-ignore-pad=<$WORK/bigfield" -F "file=@$WORK/abc")
[ "$code" = 400 ] && grep -q MaxPostPreDataLengthExceeded "$WORK/post.out" || fail "2 MB of fields before the file: $code $(head -c 300 "$WORK/post.out")"
[ "$(curl -sS -o /dev/null -w '%{http_code}' "$URL/wire" --form-string key=anon -F "file=@$WORK/abc")" = 403 ] || fail "an anonymous POST to a private bucket"
echo "ok: browser POST: policy length range, fields cap, private bucket"

# A client that reads no answer before it has sent everything still gets the 403.
exec 3<> "/dev/tcp/127.0.0.1/$PORT"
{ printf 'PUT /wire/early HTTP/1.1\r\nHost: x\r\nContent-Length: 30000000\r\n\r\n'; head -c 30000000 /dev/zero; } >&3 || fail "the server cut off a refused upload"
IFS= read -r -t 10 line <&3; exec 3>&-
[[ $line = "HTTP/1.1 403"* ]] || fail "a refused upload got '$line', want a 403"
echo "ok: an upload refused early still gets its answer"
