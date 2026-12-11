#!/usr/bin/env bash
# Batch jobs end to end. Expiry: a dry run counts without deleting; age and tag filters pick
# nothing or one object; a current-version job adds delete markers and leaves other prefixes;
# an all-versions job with delete markers leaves nothing under the prefix. Rotation: SSE-S3
# objects, inline and in blobs, get their data keys wrapped with a KMS key and still read back,
# while an unencrypted one is skipped. A job paused before it starts survives a restart, then
# resumes and finishes; a finished job can't be cancelled, and can be removed.
#   scripts/batch-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9570}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=batchkey OBJELITH_SECRET_KEY=batchsecret1 OBJELITH_LISTEN=127.0.0.1:$PORT
export OBJELITH_KMS_SECRET=$(head -c 32 /dev/urandom | base64)
s3() { curl -sS --fail-with-body --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
start() {
  "$BIN" "$WORK/data" >> "$WORK/server.log" 2>&1 & SERVER=$!
  for _ in $(seq 50); do curl -s -o /dev/null "$EP" && return; sleep 0.1; done
  fail "server did not start"
}
field() { python3 -I -c "import json,sys; j=json.load(sys.stdin); print($1)" 2>/dev/null; }
job() { "$BIN" admin "$@" | sed -n 's/.*"id": *"\([^"]*\)".*/\1/p'; }
# Waits for job $1 to finish and prints "state matched done skipped failed".
finish() {
  for _ in $(seq 100); do
    out=$("$BIN" admin job "$1" | field 'j["state"], *(j["progress"][k] for k in ("matched","done","skipped","failed"))' | tr -d "(),'")
    case $out in done*|failed*) echo "$out"; return ;; esac
    sleep 0.1
  done
  fail "job $1 did not finish: $out"
}
versions() { s3 "$EP/$1?versions&prefix=$2" | grep -o "<Key>[^<]*</Key>" | wc -l; }
start

s3 -X PUT "$EP/logs" > /dev/null && s3 -X PUT "$EP/logs?versioning" -d '<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>' > /dev/null || fail "create logs"
echo a | s3 -T - -H "x-amz-tagging: t=1" "$EP/logs/old/a" > /dev/null
echo b | s3 -T - "$EP/logs/old/b" > /dev/null
echo b2 | s3 -T - "$EP/logs/old/b" > /dev/null
echo k | s3 -T - "$EP/logs/keep/k" > /dev/null

[ "$(finish "$(job expire logs prefix=old/ versions=all dry-run)")" = "done 3 3 0 0" ] || fail "dry run"
[ "$(versions logs old/)" = 3 ] || fail "a dry run deleted"
[ "$(finish "$(job expire logs prefix=old/ older-than-days=1)")" = "done 0 0 0 0" ] || fail "age filter"
[ "$(finish "$(job expire logs prefix=old/ tag.t=1 dry-run)")" = "done 1 1 0 0" ] || fail "tag filter"
echo "ok: a dry run counts 3 versions and deletes none; age and tag filters pick 0 and 1"

[ "$(finish "$(job expire logs prefix=old/)")" = "done 2 2 0 0" ] || fail "current expiry"
s3 "$EP/logs/old/a" > /dev/null 2>&1 && fail "old/a still current"
s3 "$EP/logs/keep/k" > /dev/null || fail "keep/k was expired"
[ "$(s3 "$EP/logs?versions&prefix=old/" | grep -o "<DeleteMarker>" | wc -l)" = 2 ] || fail "no delete markers"
[ "$(finish "$(job expire logs prefix=old/ versions=all delete-markers)")" = "done 5 5 0 0" ] || fail "purge"
[ "$(versions logs old/)" = 0 ] || fail "versions left under old/"
[ "$(versions logs keep/)" = 1 ] || fail "keep/ was touched"
echo "ok: expiring current versions adds 2 delete markers; purging leaves none of 5 versions under old/"

s3 -X PUT "$EP/sec" > /dev/null || fail "create sec"
head -c 300000 /dev/urandom > "$WORK/big"
s3 -T "$WORK/big" -H "x-amz-server-side-encryption: AES256" "$EP/sec/big" > /dev/null
echo small | s3 -T - -H "x-amz-server-side-encryption: AES256" "$EP/sec/small" > /dev/null
echo plain | s3 -T - "$EP/sec/plain" > /dev/null
[ "$(finish "$(job rotate sec to=kms:archive)")" = "done 3 2 1 0" ] || fail "rotation"
s3 -o "$WORK/big.out" "$EP/sec/big" && cmp -s "$WORK/big" "$WORK/big.out" || fail "big reads back differently"
[ "$(s3 "$EP/sec/small")" = small ] || fail "small reads back differently"
s3 -I "$EP/sec/big" | grep -qi "x-amz-server-side-encryption-aws-kms-key-id: .*archive" || fail "big not under the KMS key: $(s3 -I "$EP/sec/big")"
s3 -I "$EP/sec/plain" | grep -qi "x-amz-server-side-encryption" && fail "plain was encrypted"
echo "ok: rotation wraps 2 SSE-S3 data keys with KMS key archive, both read back, the unencrypted one skipped"

# Retried while the runner, which looks every 2 seconds, takes the job before the pause.
for _ in $(seq 5); do id=$(job expire logs prefix=keep/ dry-run) && "$BIN" admin job-pause "$id" > /dev/null 2>&1 && break; id=; done
[ -n "$id" ] || fail "pause"
kill -9 $SERVER; wait $SERVER 2>/dev/null; start
[ "$("$BIN" admin job "$id" | field 'j["state"]')" = paused ] || fail "the pause was lost in the restart"
"$BIN" admin job-resume "$id" > /dev/null || fail "resume"
[ "$(finish "$id")" = "done 1 1 0 0" ] || fail "resumed job"
"$BIN" admin job-cancel "$id" > /dev/null 2>&1 && fail "cancelled a finished job"
"$BIN" admin job-rm "$id" > /dev/null || fail "job-rm"
"$BIN" admin jobs | grep -q "$id" && fail "job-rm left $id"
echo "ok: a paused job survives a restart, resumes and finishes; finished jobs can't be cancelled, and are removed"
