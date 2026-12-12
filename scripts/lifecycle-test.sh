#!/usr/bin/env bash
# Lifecycle with default settings: a rule whose expiration date has passed removes the objects
# it matches within seconds of being set, not at the next hourly scan; others stay.
#   scripts/lifecycle-test.sh
set -uo pipefail
BIN=$(realpath "$(dirname "$0")/../target/release/objelith")
PORT=${PORT:-9560}; EP=http://127.0.0.1:$PORT
WORK=$(mktemp -d -p /var/tmp); SERVER=
trap 'kill -9 $SERVER 2>/dev/null; wait 2>/dev/null; rm -rf "$WORK"' EXIT
export OBJELITH_ACCESS_KEY=lckey OBJELITH_SECRET_KEY=lcsecret123 OBJELITH_LISTEN=127.0.0.1:$PORT
s3() { curl -sS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$OBJELITH_ACCESS_KEY:$OBJELITH_SECRET_KEY" "$@"; }
fail() { echo "FAIL: $*"; tail -5 "$WORK/server.log"; exit 1; }
count() { s3 "$EP/bkt?list-type=2&prefix=$1" | grep -o '<Key>' | wc -l; }

"$BIN" "$WORK/data" > "$WORK/server.log" 2>&1 & SERVER=$!
for _ in $(seq 50); do curl -s -o /dev/null "$EP" && break; sleep 0.1; done
s3 -f -o /dev/null -X PUT "$EP/bkt" || fail "create bucket"
for i in $(seq 20); do
  s3 -f -o /dev/null -X PUT -d "$i" "$EP/bkt/logs/$i" && s3 -f -o /dev/null -X PUT -d "$i" "$EP/bkt/keep/$i" || fail "PUT $i"
done
rule='<LifecycleConfiguration><Rule><ID>old</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Expiration><Date>2020-01-01T00:00:00Z</Date></Expiration></Rule></LifecycleConfiguration>'
start=$(date +%s%N)
s3 -f -o /dev/null -X PUT -H "Content-MD5: $(printf %s "$rule" | openssl md5 -binary | base64)" -d "$rule" "$EP/bkt?lifecycle" || fail "PUT lifecycle"
for _ in $(seq 50); do [ "$(count logs/)" = 0 ] && break; sleep 0.1; done
took=$(( ($(date +%s%N) - start) / 1000000 ))
[ "$(count logs/)" = 0 ] || fail "logs/ still holds $(count logs/) objects 5 s after the rule"
[ "$(count keep/)" = 20 ] || fail "keep/ holds $(count keep/) objects, want 20"
echo "ok: a rule whose date has passed removed its 20 objects in $took ms; the 20 others stay"
