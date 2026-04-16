#!/usr/bin/env bash
# Compression on a 4-disk set: a JSON log is stored compressed and the same bytes as an opaque
# type are not; full and ranged reads (across frame boundaries), multipart uploads, copies and
# reads with a disk wiped return the original bytes.
#   scripts/compress-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9410}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=zkey OBJELITH_SECRET_KEY=zsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT
DISKS=("$WORK"/d{0..3})
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -20 "$WORK/server.log"; exit 1; }
"$BIN" "${DISKS[@]}" >> "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
blobs() { du -sb "${DISKS[@]/%//blobs}" | awk '{s += $1} END {print s}'; }

# 40 MiB of JSON lines, compressible the way real logs are.
python3 -c '
import json, random, sys
r = random.Random(1); out = sys.stdout; n = 0
while n < 40 << 20:
    line = json.dumps({"ts": 1764950000 + n // 300, "level": r.choice(["INFO", "WARN", "ERROR"]), "user": r.randrange(10**6), "path": "/api/v1/items/%d" % r.randrange(5000), "ms": round(r.random() * 300, 2)}) + "\n"
    out.write(line); n += len(line)
' > "$WORK/log"
s3 -X PUT "$EP/bkt" || fail "create bucket"
before=$(blobs)
s3 -o /dev/null -T "$WORK/log" -H "Content-Type: application/json" "$EP/bkt/app.log" || fail "PUT log"
packed=$(( $(blobs) - before ))
s3 -o /dev/null -T "$WORK/log" -H "Content-Type: application/octet-stream" "$EP/bkt/app.bin" || fail "PUT bin"
plain=$(( $(blobs) - before - packed ))
echo "stored: $plain bytes plain, $packed compressed ($(( plain / packed ))x smaller)"
[ "$packed" -lt $(( plain / 3 )) ] || fail "the log was not compressed"

want=$(md5sum < "$WORK/log" | cut -c1-32)
same() { [ "$(s3 "$EP/bkt/$1" | md5sum | cut -c1-32)" = "$want" ] || fail "$2: $1 reads wrong"; }
ranges() { # key what
  for r in 0-99 1048570-1048585 1048576-1048576 3000000-9000000 41943000-; do
    local a=${r%-*} b=${r#*-} got exp
    got=$(s3 -H "Range: bytes=$r" "$EP/bkt/$1" | md5sum | cut -c1-32)
    if [ -n "$b" ]; then exp=$(tail -c +$((a + 1)) "$WORK/log" | head -c $((b - a + 1)) | md5sum | cut -c1-32)
    else exp=$(tail -c +$((a + 1)) "$WORK/log" | md5sum | cut -c1-32); fi
    [ "$got" = "$exp" ] || fail "$2: $1 range $r reads wrong"
  done
}
same app.log "full read"; ranges app.log "ranged read"
echo "ok: full and ranged reads"

id=$(s3 -X POST -H "Content-Type: text/plain" "$EP/bkt/mp.txt?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
[ -n "$id" ] || fail "create upload"
split -b 16M -d "$WORK/log" "$WORK/part"
parts=""; n=0
for p in "$WORK"/part*; do
  n=$((n + 1))
  etag=$(s3 -D - -o /dev/null -T "$p" "$EP/bkt/mp.txt?partNumber=$n&uploadId=$id" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
  parts="$parts<Part><PartNumber>$n</PartNumber><ETag>$etag</ETag></Part>"
done
s3 -o /dev/null -X POST --data "<CompleteMultipartUpload>$parts</CompleteMultipartUpload>" "$EP/bkt/mp.txt?uploadId=$id" || fail "complete upload"
same mp.txt "multipart"; ranges mp.txt "multipart ranged read"
s3 -o /dev/null -X PUT -H "x-amz-copy-source: /bkt/app.log" "$EP/bkt/copy.log" || fail "copy"
same copy.log "copy"
echo "ok: multipart and copy"

rm -rf "${DISKS[0]}"/blobs/*
same app.log "disk 0 wiped"; ranges app.log "disk 0 wiped, ranged"; same mp.txt "disk 0 wiped"
echo "ok: reads with disk 0 wiped"
