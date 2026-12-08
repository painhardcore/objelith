#!/usr/bin/env bash
# A three-node cluster with a one-second removal grace. A slow GET of a 48 MiB multipart object
# through node 2 reads it whole although node 1 deletes it a second in, and its shards go once
# the GET ends.
#   scripts/grace-test.sh
set -uo pipefail
export OBJELITH_REMOVE_GRACE_SECS=1
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
BASE=${PORT:-9870}
WORK=$(mktemp -d); PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=rootkey OBJELITH_SECRET_KEY=rootsecret123
LIST=(); for n in 1 2 3; do for d in 1 2; do LIST+=("http://127.0.0.1:$((BASE + n))$WORK/n$n/d$d"); done; done
ep() { echo "http://127.0.0.1:$((BASE + $1))"; }
fail() { echo "FAIL: $*"; tail -n 8 "$WORK"/n*.log; exit 1; }
s3() { curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user rootkey:rootsecret123 "$@"; }
shards() { fd -t f . "$WORK"/n*/d*/blobs | wc -l; }
for n in 1 2 3; do
  OBJELITH_LISTEN=127.0.0.1:$((BASE + n)) "$BIN" "${LIST[@]}" >> "$WORK/n$n.log" 2>&1 & PIDS[$n]=$!
done
for _ in $(seq 100); do s3 -o /dev/null -X PUT "$(ep 1)/bkt" 2> /dev/null && break; sleep 0.1; done

id=$(s3 -X POST "$(ep 1)/bkt/big?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
parts=""
for n in 1 2 3; do
  head -c $((16 << 20)) /dev/urandom > "$WORK/p$n"
  etag=$(s3 -D - -o /dev/null -T "$WORK/p$n" "$(ep 1)/bkt/big?partNumber=$n&uploadId=$id" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: //p')
  parts="$parts<Part><PartNumber>$n</PartNumber><ETag>$etag</ETag></Part>"
done
s3 -o /dev/null -X POST --data "<CompleteMultipartUpload>$parts</CompleteMultipartUpload>" "$(ep 1)/bkt/big?uploadId=$id" || fail "complete upload"

s3 --limit-rate 8M -o "$WORK/got" "$(ep 2)/bkt/big" 2> "$WORK/get.err" & GET=$!
sleep 1
s3 -o /dev/null -X DELETE "$(ep 1)/bkt/big" || fail "delete"
wait $GET || fail "the GET ended early: $(cat "$WORK/get.err")"
cat "$WORK"/p{1,2,3} | cmp -s - "$WORK/got" || fail "the GET read back wrong"
echo "ok: a GET through node 2 read the object whole after node 1 deleted it"
for _ in $(seq 50); do [ "$(shards)" = 0 ] && break; sleep 0.1; done
[ "$(shards)" = 0 ] || fail "$(shards) shard files left after the GET ended"
echo "ok: its shards went once the GET ended"
