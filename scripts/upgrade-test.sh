#!/usr/bin/env bash
# Checks that this build reads data an older build wrote; see docs/src/content/docs/reference/storage-format.md. It builds REF in
# a temporary worktree, or uses OLD_BIN, and writes to 4 disks with it:
#   - small, erasure-coded and SSE-S3 objects, with user metadata, tags and checksums;
#   - versions and a delete marker;
#   - a multipart object with CRC32 checksums, and an upload it leaves open;
#   - a bucket policy, lifecycle rules, bucket tags and CORS;
#   - an object under object lock, and an IAM user.
# It records what the S3 and admin APIs return, restarts the disks with this build and compares.
# Then it finishes the open upload, writes a new version, restarts and reads both back.
#   scripts/upgrade-test.sh [REF]      without REF, builds the commit that froze the format
#   OLD_BIN=/path/to/objelith scripts/upgrade-test.sh
#   KEEP=/path/to/file                 saves what the old build returned
set -uo pipefail
ROOT=$(realpath "$(dirname "$0")/..")
BIN=$ROOT/target/release/objelith
PORT=${PORT:-9680}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d -p /var/tmp); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; git -C "$ROOT" worktree remove --force "$WORK/old" 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=upkey OBJELITH_SECRET_KEY=upsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT OBJELITH_ENDPOINT=$EP
export OBJELITH_KMS_SECRET=dXBncmFkZS10ZXN0LWttcy1zZWNyZXQtMzItYnl0ZXM=   # 32 bytes, base64
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
start() {
  "$1" "$WORK"/d{1,2,3,4} >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 100); do s3 -o /dev/null "$EP/" 2>/dev/null && return; sleep 0.1; done
  fail "$1 did not start"
}
stop() { kill $SERVER; wait $SERVER 2>/dev/null; SERVER=; }

if [ -z "${OLD_BIN:-}" ]; then
  REF=${1:-$(git -C "$ROOT" log -1 --format=%H -S'const FORMAT_VERSION: u64 = 1;' -- src/store.rs)}
  [ -n "$REF" ] || fail "no commit froze the format yet: give a REF or OLD_BIN"
  git -C "$ROOT" worktree add --detach "$WORK/old" "$REF" > /dev/null 2>&1 || fail "check out $REF"
  echo "building $(git -C "$ROOT" log -1 --format='%h %s' "$REF")"
  # A target directory of its own, kept between runs, so a rerun builds nothing.
  (cd "$WORK/old" && CARGO_TARGET_DIR=${UPGRADE_TARGET:-/var/tmp/objelith-upgrade-target} cargo build --release -q) || fail "build $REF"
  OLD_BIN=${UPGRADE_TARGET:-/var/tmp/objelith-upgrade-target}/release/objelith
fi
crc32() { python3 -c 'import sys, zlib, base64; print(base64.b64encode(zlib.crc32(open(sys.argv[1], "rb").read()).to_bytes(4, "big")).decode())' "$1"; }
etag() { tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p'; }

# ---- write with the old build
start "$OLD_BIN"
head -c 3000000 /dev/urandom > "$WORK/big"; head -c 5242880 /dev/urandom > "$WORK/p1"; head -c 1048576 /dev/urandom > "$WORK/p2"
echo "small body" > "$WORK/small"; echo one > "$WORK/one"; echo two > "$WORK/two"
s3 -X PUT "$EP/plain" > /dev/null || fail "create bucket"
s3 -T "$WORK/small" -H "Content-Type: text/x-test" -H "x-amz-meta-color: blue" -H "x-amz-tagging: k=v&team=data" "$EP/plain/small" > /dev/null
s3 -T "$WORK/big" "$EP/plain/big" > /dev/null
s3 -T "$WORK/small" -H "x-amz-server-side-encryption: AES256" "$EP/plain/sse-small" > /dev/null || fail "SSE-S3 put"
s3 -T "$WORK/big" -H "x-amz-server-side-encryption: AES256" "$EP/plain/sse-big" > /dev/null
s3 -T "$WORK/small" -H "x-amz-checksum-crc32: $(crc32 "$WORK/small")" "$EP/plain/summed" > /dev/null || fail "checksummed put"
ID=$(s3 -X POST -H "x-amz-checksum-algorithm: CRC32" "$EP/plain/multi?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
E1=$(s3 -T "$WORK/p1" -H "x-amz-checksum-crc32: $(crc32 "$WORK/p1")" -D - -o /dev/null "$EP/plain/multi?partNumber=1&uploadId=$ID" | etag)
E2=$(s3 -T "$WORK/p2" -H "x-amz-checksum-crc32: $(crc32 "$WORK/p2")" -D - -o /dev/null "$EP/plain/multi?partNumber=2&uploadId=$ID" | etag)
s3 -X POST "$EP/plain/multi?uploadId=$ID" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$E1</ETag><ChecksumCRC32>$(crc32 "$WORK/p1")</ChecksumCRC32></Part><Part><PartNumber>2</PartNumber><ETag>$E2</ETag><ChecksumCRC32>$(crc32 "$WORK/p2")</ChecksumCRC32></Part></CompleteMultipartUpload>" > /dev/null || fail "complete multipart"
OPEN=$(s3 -X POST "$EP/plain/open?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
O1=$(s3 -T "$WORK/p1" -D - -o /dev/null "$EP/plain/open?partNumber=1&uploadId=$OPEN" | etag)
s3 -X PUT "$EP/plain?policy" -d '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::plain/public/*"}]}' > /dev/null || fail "policy"
s3 -X PUT "$EP/plain?lifecycle" -H "Content-MD5: $(printf '%s' '<LifecycleConfiguration><Rule><ID>tmp</ID><Filter><Prefix>tmp/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>365</Days></Expiration></Rule></LifecycleConfiguration>' | openssl md5 -binary | base64)" \
  -d '<LifecycleConfiguration><Rule><ID>tmp</ID><Filter><Prefix>tmp/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>365</Days></Expiration></Rule></LifecycleConfiguration>' > /dev/null || fail "lifecycle"
s3 -X PUT "$EP/plain?tagging" -d '<Tagging><TagSet><Tag><Key>env</Key><Value>test</Value></Tag></TagSet></Tagging>' > /dev/null || fail "bucket tags"
s3 -X PUT "$EP/plain?cors" -d '<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>' > /dev/null || fail "cors"
s3 -X PUT "$EP/ver" > /dev/null
s3 -X PUT "$EP/ver?versioning" -d "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>" > /dev/null
s3 -T "$WORK/one" "$EP/ver/k" > /dev/null; s3 -T "$WORK/big" "$EP/ver/k" > /dev/null; s3 -T "$WORK/two" "$EP/ver/k" > /dev/null
s3 -X DELETE "$EP/ver/k" > /dev/null
s3 -X PUT -H "x-amz-bucket-object-lock-enabled: true" "$EP/locked" > /dev/null || fail "object-lock bucket"
s3 -T "$WORK/one" -H "x-amz-object-lock-mode: GOVERNANCE" -H "x-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z" "$EP/locked/held" > /dev/null || fail "locked put"
"$OLD_BIN" admin user-add reader readerkey readersecret1 readonly > /dev/null || fail "add user"

# Everything a client can see, in a stable order. Error bodies keep their code, not their ids.
fingerprint() {
  local clean='s/<RequestId>[^<]*<\/RequestId>//; s/<HostId>[^<]*<\/HostId>//; s/<Resource>[^<]*<\/Resource>//'
  for b in $(s3 "$EP/" | grep -o '<Name>[^<]*' | sed 's/<Name>//'); do
    echo "== bucket $b"
    for sub in versioning policy lifecycle tagging cors object-lock encryption uploads; do
      echo "$sub: $(s3 "$EP/$b?$sub" 2>/dev/null | sed "$clean")"
    done
    s3 "$EP/$b?versions" | python3 -c '
import sys, xml.etree.ElementTree as ET
ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
for e in ET.fromstring(sys.stdin.read()):
    tag = e.tag.replace(ns, "")
    if tag in ("Version", "DeleteMarker"):
        f = lambda n: (e.findtext(ns + n) or "")
        print(tag, f("Key"), f("VersionId"), f("IsLatest"), f("LastModified"), f("ETag"), f("Size"), f("ChecksumAlgorithm"))' > "$WORK/versions"
    cat "$WORK/versions"
    while read -r kind key vid _; do
      [ "$kind" = Version ] || continue
      local at="$EP/$b/$key?versionId=$vid"
      echo "-- $key $vid body $(s3 "$at" | sha256sum | cut -c1-16)"
      s3 -I -H "x-amz-checksum-mode: ENABLED" "$at" | tr -d '\r' | awk -F': ' -v OFS=': ' '{ $1 = tolower($1); print }' | grep -vE '^(date|x-amz-request-id|x-amz-id-2|connection|keep-alive):' | sort
      s3 "$EP/$b/$key?tagging&versionId=$vid" | sed "$clean"; echo
      [ "$key" = multi ] && for n in 1 2; do echo "part $n: $(s3 -I -H "x-amz-checksum-mode: ENABLED" "$at&partNumber=$n" | tr -d '\r' | grep -iE '^(etag|content-length|x-amz-checksum-crc32|x-amz-mp-parts-count):' | sort | tr '\n' ' ')"; done
    done < "$WORK/versions"
  done
  # Only the fields every build reports, so a newer build may add some.
  echo "== users"; "$1" admin users | jq -S 'map({id, email, access_key, policies, from})'
}
fingerprint "$OLD_BIN" > "$WORK/before" 2>&1
[ -n "${KEEP:-}" ] && cp "$WORK/before" "$KEEP"   # KEEP=path saves the fingerprint, to read
stop

# ---- open the same disks with this build
start "$BIN"
fingerprint "$BIN" > "$WORK/after" 2>&1
if ! diff -u "$WORK/before" "$WORK/after" > "$WORK/diff"; then
  head -40 "$WORK/diff"; fail "this build sees the old build's data differently"
fi
echo "ok: $(grep -c '^-- ' "$WORK/before") object versions, their headers, tags and checksums, bucket settings and users read the same"

# ---- keep using it: finish the open upload, write, restart, read back
O2=$(s3 -T "$WORK/p2" -D - -o /dev/null "$EP/plain/open?partNumber=2&uploadId=$OPEN" | etag)
s3 -X POST "$EP/plain/open?uploadId=$OPEN" -d "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>$O1</ETag></Part><Part><PartNumber>2</PartNumber><ETag>$O2</ETag></Part></CompleteMultipartUpload>" > /dev/null || fail "finish the upload the old build started"
s3 -T "$WORK/big" "$EP/ver/k" > /dev/null || fail "write a new version"
stop; start "$BIN"
[ "$(s3 "$EP/plain/open" | sha256sum)" = "$(cat "$WORK/p1" "$WORK/p2" | sha256sum)" ] || fail "the upload finished after the upgrade reads wrong"
[ "$(s3 "$EP/ver/k" | sha256sum)" = "$(sha256sum < "$WORK/big")" ] || fail "the version written after the upgrade reads wrong"
[ "$(s3 "$EP/ver?versions" | grep -o '<Version>\|<DeleteMarker>' | wc -l)" = 5 ] || fail "ver/k's history after the upgrade"
fingerprint "$BIN" | grep -c '^-- ' > /dev/null || fail "fingerprint after a restart"
echo "ok: an upload begun before the upgrade finishes, new writes land, and both survive a restart"
echo "upgrade-test: ok"
